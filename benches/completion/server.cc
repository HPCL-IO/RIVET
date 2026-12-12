#include "rivet.h"
#include <algorithm>
#include <arpa/inet.h>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <liburing.h>
#include <memory>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/epoll.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <unistd.h>
#include <unordered_map>
#include <vector>

using View = std::string_view;
constexpr size_t max_input = 4u << 20;
constexpr size_t max_clients = 256;
constexpr unsigned queue_entries = 1024;
constexpr uint64_t accept_id = 1, stop_id = 2, cancel_id = 3;
[[noreturn]] void fail(const char *op, int code = errno) {
    throw std::runtime_error(std::string(op) + ": " + std::strerror(code));
}

struct Client {
    int fd;
    std::array<char, 16 * 1024> chunk{};
    std::string input, output;
    size_t sent = 0;
    bool sending = false;
    bool receive_active = false, send_active = false, ended = false;
    std::string active_output;
    explicit Client(int socket) : fd(socket) {
        input.reserve(4096);
        output.reserve(4096);
    }
    ~Client() {
        close(fd);
    }
};
struct Counts {
    uint64_t rounds = 0, events = 0, reads = 0, writes = 0, commands = 0, max_batch = 0;
    uint64_t submitted = 0, max_submitted = 0, empty_checks = 0, grouped_network_submits = 0,
             max_network_submit = 0;
};
struct Server {
    int listener, signal;
    RivetDb *db;
    std::unordered_map<int, std::unique_ptr<Client>> clients;
    Counts n;
    using Clock = std::chrono::steady_clock;
    Clock::time_point last{}, deadline{};
    std::chrono::microseconds budget;
    explicit Server(int port, bool nonblock, int spin) : budget(spin) {
        sigset_t signals;
        sigemptyset(&signals);
        sigaddset(&signals, SIGTERM);
        sigaddset(&signals, SIGINT);
        if (sigprocmask(SIG_BLOCK, &signals, nullptr))
            fail("sigprocmask");
        signal = signalfd(-1, &signals, SFD_CLOEXEC | SFD_NONBLOCK);
        if (signal < 0)
            fail("signalfd");
        listener = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | (nonblock ? SOCK_NONBLOCK : 0), 0);
        if (listener < 0)
            fail("socket");
        const int one = 1;
        if (setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)))
            fail("reuseaddr");
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (bind(listener, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) ||
            listen(listener, 256))
            fail("listen");
        db = rivet_open(4096);
        if (!db)
            fail("rivet_open");
    }
    void arrived() {
        if (!budget.count())
            return;
        const auto now = Clock::now();
        if (now - last <= budget)
            deadline = now + budget;
        last = now;
    }
    bool polling() const {
        return budget.count() && Clock::now() < deadline;
    }
    ~Server() {
        clients.clear();
        rivet_close(db);
        close(listener);
        close(signal);
    }
    Client *accept_client(int fd) {
        if (clients.size() >= max_clients) {
            close(fd);
            return nullptr;
        }
        const int one = 1;
        if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one))) {
            close(fd);
            return nullptr;
        }
        auto ptr = std::make_unique<Client>(fd);
        auto it = clients.emplace(fd, std::move(ptr)).first;
        return it->second.get();
    }
};

int number(View in, size_t *off, size_t *v) {
    size_t i = *off, n = 0;
    for (; i < in.size() && in[i] != '\r'; ++i) {
        if (in[i] < '0' || in[i] > '9' || n > max_input / 10)
            return -1;
        n = n * 10 + (in[i] - '0');
        if (n > max_input)
            return -1;
    }
    if (i + 1 >= in.size())
        return 0;
    if (i == *off || in[i + 1] != '\n')
        return -1;
    *off = i + 2;
    *v = n;
    return 1;
}
bool eq(View a, View b) {
    if (a.size() != b.size())
        return false;
    for (size_t i = 0; i < a.size(); ++i) {
        char c = a[i];
        if (c >= 'a' && c <= 'z')
            c -= 32;
        if (c != b[i])
            return false;
    }
    return true;
}
RivetSlice slice(View v) {
    return {reinterpret_cast<const uint8_t *>(v.data()), v.size()};
}
void bulk(std::string &out, const char *s, size_t n) {
    out.push_back('$');
    out.append(std::to_string(n));
    out.append("\r\n");
    out.append(s, n);
    out.append("\r\n");
}
void visit(void *context, uint64_t, RivetSlice, RivetSlice value, uint8_t) {
    bulk(*static_cast<std::string *>(context), reinterpret_cast<const char *>(value.data),
         value.len);
}
int execute(Server &s, Client &c, View input, size_t *used) {
    if (input.empty())
        return 0;
    if (input[0] != '*') {
        auto end = input.find("\r\n");
        if (end == View::npos)
            return 0;
        if (!eq(input.substr(0, end), "PING"))
            return -1;
        c.output.append("+PONG\r\n");
        *used = end + 2;
        return 1;
    }
    size_t pos = 1, count = 0;
    int parsed = number(input, &pos, &count);
    if (parsed <= 0)
        return parsed;
    if (!count || count > 16)
        return -1;
    std::array<View, 3> args;
    for (size_t i = 0; i < count; ++i) {
        if (pos == input.size())
            return 0;
        if (input[pos++] != '$')
            return -1;
        size_t n = 0;
        parsed = number(input, &pos, &n);
        if (parsed <= 0)
            return parsed;
        if (input.size() - pos < n + 2)
            return 0;
        if (input.substr(pos + n, 2) != "\r\n")
            return -1;
        if (i < args.size())
            args[i] = input.substr(pos, n);
        pos += n + 2;
    }
    *used = pos;
    if (count == 3 && eq(args[0], "SET")) {
        c.output.append(rivet_put(s.db, slice(args[1]), slice(args[2])) ? "+OK\r\n"
                                                                        : "-ERR invalid key\r\n");
    } else if (count == 2 && eq(args[0], "GET")) {
        const int found = rivet_get(s.db, slice(args[1]), visit, &c.output);
        if (!found)
            c.output.append("$-1\r\n");
        if (found < 0)
            c.output.append("-ERR invalid key\r\n");
    } else if (count == 1 && eq(args[0], "PING"))
        c.output.append("+PONG\r\n");
    else if (count == 2 && eq(args[0], "ECHO"))
        bulk(c.output, args[1].data(), args[1].size());
    else
        c.output.append("-ERR unsupported command\r\n");
    ++s.n.commands;
    return 1;
}
bool received(Server &s, Client &c, const char *data, int n) {
    if (n <= 0 || c.input.size() + static_cast<size_t>(n) > max_input)
        return false;
    s.arrived();
    c.input.append(data, n);
    size_t consumed = 0;
    while (consumed < c.input.size()) {
        size_t used = 0;
        int status = execute(s, c, View(c.input).substr(consumed), &used);
        if (status < 0 || c.output.size() > max_input)
            return false;
        if (!status)
            break;
        consumed += used;
    }
    c.input.erase(0, consumed);
    c.sending = !c.output.empty();
    return true;
}
void sent(Client &c, size_t n) {
    c.sent += n;
    if (c.sent == c.output.size()) {
        c.output.clear();
        c.sent = 0;
        c.sending = false;
    }
}
void epoll_interest(int ep, int op, int fd, uint64_t id, uint32_t events) {
    epoll_event ev{};
    ev.events = events;
    ev.data.u64 = id;
    if (epoll_ctl(ep, op, fd, &ev) < 0)
        fail("epoll_ctl");
}
void epoll_loop(Server &s) {
    int ep = epoll_create1(EPOLL_CLOEXEC);
    if (ep < 0)
        fail("epoll_create1");
    epoll_interest(ep, EPOLL_CTL_ADD, s.listener, accept_id, EPOLLIN);
    epoll_interest(ep, EPOLL_CTL_ADD, s.signal, stop_id, EPOLLIN);
    std::array<epoll_event, 128> events;
    for (;;) {
        int n = epoll_wait(ep, events.data(), events.size(), s.polling() ? 0 : -1);
        if (!n) {
            ++s.n.empty_checks;
            continue;
        }
        if (n < 0) {
            if (errno == EINTR)
                continue;
            fail("epoll_wait");
        }
        s.n.rounds++;
        s.n.events += n;
        s.n.max_batch = std::max(s.n.max_batch, static_cast<uint64_t>(n));
        for (int i = 0; i < n; ++i) {
            uint64_t id = events[i].data.u64;
            if (id == stop_id) {
                close(ep);
                return;
            }
            if (id == accept_id) {
                for (;;) {
                    int fd = accept4(s.listener, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
                    if (fd < 0) {
                        if (errno == EAGAIN)
                            break;
                        if (errno == EINTR)
                            continue;
                        fail("accept4");
                    }
                    if (auto c = s.accept_client(fd))
                        epoll_interest(ep, EPOLL_CTL_ADD, fd, reinterpret_cast<uint64_t>(c),
                                       EPOLLIN);
                }
                continue;
            }
            Client &c = *reinterpret_cast<Client *>(id);
            bool writing = c.sending, keep = true;
            if (!writing) {
                ssize_t count = recv(c.fd, c.chunk.data(), c.chunk.size(), 0);
                ++s.n.reads;
                if (count < 0 && (errno == EINTR || errno == EAGAIN))
                    continue;
                keep = received(s, c, c.chunk.data(), static_cast<int>(count));
            }
            if (keep && c.sending) {
                ssize_t count =
                    send(c.fd, c.output.data() + c.sent, c.output.size() - c.sent, MSG_NOSIGNAL);
                ++s.n.writes;
                if (count > 0)
                    sent(c, count);
                else if (count == 0 || (errno != EAGAIN && errno != EINTR))
                    keep = false;
            }
            if (!keep) {
                const int fd = c.fd;
                s.clients.erase(fd);
                continue;
            }
            if (writing != c.sending)
                epoll_interest(ep, EPOLL_CTL_MOD, c.fd, id, c.sending ? EPOLLOUT : EPOLLIN);
        }
    }
}

struct Ring {
    io_uring queue{};
    unsigned outstanding = 0, pending = 0, pending_network = 0;
    Counts &counts;
    explicit Ring(Counts &state, unsigned flags = 0) : counts(state) {
        int rc = io_uring_queue_init(queue_entries, &queue, flags);
        if (rc < 0)
            fail("io_uring_queue_init", -rc);
    }
    ~Ring() {
        io_uring_queue_exit(&queue);
    }
    io_uring_sqe *entry(uint64_t id) {
        auto e = io_uring_get_sqe(&queue);
        if (!e)
            throw std::runtime_error("submission capacity exceeded");
        io_uring_sqe_set_data64(e, id);
        ++outstanding;
        ++pending;
        return e;
    }
    void accept(int fd) {
        io_uring_prep_accept(entry(accept_id), fd, nullptr, nullptr, SOCK_CLOEXEC);
    }
    void submit_io(Client &c) {
        ++pending_network;
        auto e = entry(reinterpret_cast<uint64_t>(&c));
        if (c.sending) {
            io_uring_prep_send(e, c.fd, c.output.data() + c.sent, c.output.size() - c.sent,
                               MSG_NOSIGNAL);
            ++counts.writes;
        } else {
            io_uring_prep_recv(e, c.fd, c.chunk.data(), c.chunk.size(), 0);
            ++counts.reads;
        }
    }
    io_uring_sqe *network_entry(uint64_t id) {
        ++pending_network;
        return entry(id);
    }
    void cancel(uint64_t id) {
        io_uring_prep_cancel64(entry(cancel_id), id, 0);
    }
    void wait(Server &server) {
        counts.max_submitted = std::max(counts.max_submitted, static_cast<uint64_t>(pending));
        counts.submitted += pending;
        counts.max_network_submit =
            std::max(counts.max_network_submit, static_cast<uint64_t>(pending_network));
        if (pending_network > 1)
            ++counts.grouped_network_submits;
        pending_network = 0;
        int rc = 0;
        if (server.polling()) {
            if (pending) {
                do {
                    rc = io_uring_submit(&queue);
                } while (rc == -EINTR);
                if (rc < 0)
                    fail("io_uring_submit", -rc);
            }
            pending = 0;
            unsigned checks = 0;
            while (!io_uring_cq_ready(&queue) && server.polling()) {
                if ((++checks & 15u) == 0) {
                    rc = io_uring_get_events(&queue);
                    if (rc < 0 && rc != -EINTR)
                        fail("io_uring_get_events", -rc);
                }
            }
            counts.empty_checks += checks;
            if (io_uring_cq_ready(&queue))
                return;
        }
        pending = 0;
        do {
            rc = io_uring_submit_and_wait(&queue, 1);
        } while (rc == -EINTR);
        if (rc < 0)
            fail("io_uring_submit_and_wait", -rc);
    }
};
void ring_loop(Server &s) {
    Ring ring(s.n);
    ring.accept(s.listener);
    io_uring_prep_poll_add(ring.entry(stop_id), s.signal, POLLIN);
    bool stopping = false;
    while (ring.outstanding) {
        ring.wait(s);
        io_uring_cqe *cqe;
        unsigned head, seen = 0;
        io_uring_for_each_cqe(&ring.queue, head, cqe) {
            const uint64_t id = io_uring_cqe_get_data64(cqe);
            const int rc = cqe->res;
            ++seen;
            --ring.outstanding;
            if (id == cancel_id)
                continue;
            if (id == stop_id) {
                stopping = true;
                shutdown(s.listener, SHUT_RDWR);
                ring.cancel(accept_id);
                for (auto &pair : s.clients) {
                    shutdown(pair.first, SHUT_RDWR);
                    ring.cancel(reinterpret_cast<uint64_t>(pair.second.get()));
                }
                continue;
            }
            if (stopping) {
                if (id == accept_id && rc >= 0)
                    close(rc);
                continue;
            }
            if (id == accept_id) {
                if (rc >= 0) {
                    if (auto c = s.accept_client(rc))
                        ring.submit_io(*c);
                } else if (rc != -EINTR && rc != -ECONNABORTED)
                    fail("async accept", -rc);
                ring.accept(s.listener);
                continue;
            }
            Client &c = *reinterpret_cast<Client *>(id);
            if (rc == -EAGAIN || rc == -EINTR) {
                ring.submit_io(c);
                continue;
            }
            bool keep = rc > 0;
            if (keep) {
                if (c.sending)
                    sent(c, static_cast<size_t>(rc));
                else
                    keep = received(s, c, c.chunk.data(), rc);
            }
            if (keep)
                ring.submit_io(c);
            else {
                const int fd = c.fd;
                s.clients.erase(fd);
            }
        }
        io_uring_cq_advance(&ring.queue, seen);
        ++s.n.rounds;
        s.n.events += seen;
        s.n.max_batch = std::max(s.n.max_batch, static_cast<uint64_t>(seen));
    }
}
struct Buffers {
    static constexpr unsigned count = 256, width = 16 * 1024, group = 19;
    io_uring &queue;
    std::vector<char> storage;
    io_uring_buf_ring *ring;
    explicit Buffers(io_uring &q) : queue(q), storage(count * width), ring(nullptr) {
        int error = 0;
        ring = io_uring_setup_buf_ring(&queue, count, group, 0, &error);
        if (!ring)
            fail("io_uring_setup_buf_ring", -error);
        for (unsigned i = 0; i < count; i++) {
            io_uring_buf_ring_add(ring, at(i), width, i, count - 1, i);
        }
        io_uring_buf_ring_advance(ring, count);
    }
    char *at(unsigned id) {
        return storage.data() + static_cast<size_t>(id) * width;
    }
    void recycle(unsigned id) {
        io_uring_buf_ring_add(ring, at(id), width, id, count - 1, 0);
        io_uring_buf_ring_advance(ring, 1);
    }
    ~Buffers() {
        io_uring_free_buf_ring(&queue, ring, count, group);
    }
};
constexpr uint64_t tx_tag = 4;
uint64_t rx_id(Client &c) {
    return reinterpret_cast<uint64_t>(&c);
}
uint64_t tx_id(Client &c) {
    return rx_id(c) | tx_tag;
}
void start_receive(Ring &r, Client &c) {
    auto e = r.network_entry(rx_id(c));
    io_uring_prep_recv_multishot(e, c.fd, nullptr, 0, 0);
    e->flags |= IOSQE_BUFFER_SELECT;
    e->buf_group = Buffers::group;
    c.receive_active = true;
    ++r.counts.reads;
}
void start_send(Ring &r, Client &c) {
    if (c.active_output.empty()) {
        c.active_output.swap(c.output);
        c.sent = 0;
    }
    if (c.active_output.empty())
        return;
    io_uring_prep_send(r.network_entry(tx_id(c)), c.fd, c.active_output.data() + c.sent,
                       c.active_output.size() - c.sent, MSG_NOSIGNAL);
    c.send_active = true;
    ++r.counts.writes;
}
void abort_client(Client &c) {
    c.ended = true;
    c.output.clear();
    shutdown(c.fd, SHUT_RDWR);
}
void multishot_loop(Server &s, bool defer) {
    Ring ring(s.n, defer ? (IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN |
                            IORING_SETUP_TASKRUN_FLAG)
                         : 0);
    Buffers buffers(ring.queue);
    ring.accept(s.listener);
    io_uring_prep_poll_add(ring.entry(stop_id), s.signal, POLLIN);
    bool stopping = false;
    while (ring.outstanding) {
        ring.wait(s);
        io_uring_cqe *cqe;
        unsigned head, seen = 0;
        io_uring_for_each_cqe(&ring.queue, head, cqe) {
            const auto id = io_uring_cqe_get_data64(cqe);
            const bool more = cqe->flags & IORING_CQE_F_MORE;
            const bool has_buffer = cqe->flags & IORING_CQE_F_BUFFER;
            const unsigned bid = cqe->flags >> IORING_CQE_BUFFER_SHIFT;
            const int rc = cqe->res;
            ++seen;
            if (!more)
                --ring.outstanding;
            if (id == cancel_id)
                continue;
            if (id == stop_id) {
                stopping = true;
                shutdown(s.listener, SHUT_RDWR);
                ring.cancel(accept_id);
                for (auto &p : s.clients) {
                    Client &c = *p.second;
                    shutdown(c.fd, SHUT_RDWR);
                    if (c.receive_active)
                        ring.cancel(rx_id(c));
                    if (c.send_active)
                        ring.cancel(tx_id(c));
                }
                continue;
            }
            if (stopping) {
                if (id == accept_id && rc >= 0)
                    close(rc);
                if (has_buffer)
                    buffers.recycle(bid);
                continue;
            }
            if (id == accept_id) {
                if (rc >= 0) {
                    if (auto c = s.accept_client(rc))
                        start_receive(ring, *c);
                } else if (rc != -EINTR && rc != -ECONNABORTED)
                    fail("async accept", -rc);
                ring.accept(s.listener);
                continue;
            }
            Client &c = *reinterpret_cast<Client *>(id & ~tx_tag);
            if (id & tx_tag) {
                c.send_active = false;
                if (rc > 0) {
                    c.sent += static_cast<size_t>(rc);
                    if (c.sent == c.active_output.size()) {
                        c.active_output.clear();
                        c.sent = 0;
                    }
                    start_send(ring, c);
                } else if (rc == -EINTR || rc == -EAGAIN)
                    start_send(ring, c);
                else
                    abort_client(c);
            } else {
                c.receive_active = more;
                if (rc > 0) {
                    if (!has_buffer || bid >= Buffers::count)
                        throw std::runtime_error("invalid selected receive buffer");
                    if (!c.ended && !received(s, c, buffers.at(bid), rc))
                        abort_client(c);
                    buffers.recycle(bid);
                    if (!c.send_active && !c.ended)
                        start_send(ring, c);
                } else {
                    if (has_buffer)
                        buffers.recycle(bid);
                    if (rc != -ENOBUFS && rc != -EINTR && rc != -EAGAIN)
                        c.ended = true;
                }
                if (!c.ended && !c.receive_active)
                    start_receive(ring, c);
            }
            if (c.ended && !c.receive_active && !c.send_active) {
                const int fd = c.fd;
                s.clients.erase(fd);
            }
        }
        io_uring_cq_advance(&ring.queue, seen);
        ++s.n.rounds;
        s.n.events += seen;
        s.n.max_batch = std::max(s.n.max_batch, static_cast<uint64_t>(seen));
    }
}
int main(int argc, char **argv) {
    try {
        if (argc != 4)
            return 1;
        View mode = argv[1];
        if (mode != "ring" && mode != "epoll" && mode != "multi" && mode != "defer")
            return 1;
        const bool ring = mode != "epoll";
        const int spin = std::stoi(argv[3]);
        if (spin < 0 || spin > 1000)
            return 1;
        Server s(std::stoi(argv[2]), !ring, spin);
        if (mode == "multi" || mode == "defer")
            multishot_loop(s, mode == "defer");
        else if (ring)
            ring_loop(s);
        else
            epoll_loop(s);
        const auto &c = s.n;
        std::printf("{\"rounds\":%lu,\"events\":%lu,\"max_batch\":%lu,\"reads\":%lu,\"writes\":%lu,"
                    "\"commands\":%lu,\"submitted\":%lu,\"max_submitted\":%lu,\"empty_checks\":%lu,"
                    "\"grouped_network_submits\":%lu,\"max_network_submit\":%lu}\n",
                    c.rounds, c.events, c.max_batch, c.reads, c.writes, c.commands, c.submitted,
                    c.max_submitted, c.empty_checks, c.grouped_network_submits,
                    c.max_network_submit);
    } catch (const std::exception &e) {
        std::fprintf(stderr, "%s\n", e.what());
        return 1;
    }
}
