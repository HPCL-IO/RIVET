#include "../p1-client/client_common.h"
#include <sys/epoll.h>

struct lane {
    int fd;
    struct sample *samples;
    uint32_t *latest, at, end, flight;
    unsigned char *request, *expected, *response;
    size_t expect, received;
    uint64_t started;
};
struct driver {
    struct lane *lanes;
    uint32_t clients, depth, keys_per_client, per_lane, warm;
    int ep;
    uint64_t *latencies;
};
static void issue(struct lane *lane, uint32_t depth) {
    uint32_t qty = lane->end - lane->at;
    if (qty > depth)
        qty = depth;
    lane->flight = qty;
    if (!qty)
        return;
    size_t bytes = 0;
    lane->expect = lane->received = 0;
    for (uint32_t i = 0; i < qty; ++i) {
        const struct sample *s = &lane->samples[lane->at + i];
        memcpy(lane->request + bytes, s->request.bytes, s->request.len);
        bytes += s->request.len;
        memcpy(lane->expected + lane->expect, s->expected.bytes, s->expected.len);
        lane->expect += s->expected.len;
    }
    lane->started = nanos();
    size_t sent = 0;
    while (sent < bytes) {
        ssize_t n = send(lane->fd, lane->request + sent, bytes - sent, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            fail("batch send");
        sent += (size_t)n;
    }
}
static uint32_t drive(struct driver *d, uint32_t begin, uint32_t end, uint32_t spin_us,
                      bool track) {
    if (begin == end)
        return 0;
    for (uint32_t i = 0; i < d->clients; ++i) {
        struct lane *lane = &d->lanes[i];
        lane->at = begin;
        lane->end = end;
        issue(lane, d->depth);
    }
    uint64_t spin_end = nanos() + (uint64_t)spin_us * 1000;
    struct epoll_event ready[64];
    uint32_t active = d->clients, batches = 0;
    while (active) {
        bool busy = spin_us && nanos() < spin_end;
        int count = epoll_wait(d->ep, ready, 64, busy ? 0 : 5000);
        if (count < 0 && errno == EINTR)
            continue;
        if (count < 0)
            fail("client epoll_wait");
        if (!count && !busy) {
            fprintf(stderr, "Timed out waiting for a pipeline reply\n");
            exit(3);
        }
        for (int i = 0; i < count; ++i) {
            struct lane *lane = &d->lanes[ready[i].data.u32];
            if (!lane->flight)
                continue;
            ssize_t n = recv(lane->fd, lane->response + lane->received,
                             lane->expect - lane->received, MSG_DONTWAIT);
            if (n < 0 && (errno == EINTR || errno == EAGAIN))
                continue;
            if (n <= 0)
                fail("batch recv");
            lane->received += (size_t)n;
            if (lane->received != lane->expect)
                continue;
            if (memcmp(lane->response, lane->expected, lane->expect)) {
                fprintf(stderr, "Mismatched pipeline response\n");
                exit(3);
            }
            if (track)
                d->latencies[batches] = nanos() - lane->started;
            ++batches;
            lane->at += lane->flight;
            issue(lane, d->depth);
            if (!lane->flight)
                --active;
            if (spin_us)
                spin_end = nanos() + (uint64_t)spin_us * 1000;
        }
    }
    return batches;
}
int main(int argc, char **argv) {
    if (argc != 10) {
        fprintf(
            stderr,
            "Usage: client PORT set|get REQUESTS WARMUP KEYS CLIENTS DEPTH SPIN_US SERVER_PID\n");
        return 1;
    }
    const uint16_t port = argument(argv[1], 65535);
    const bool set = strcmp(argv[2], "set") == 0;
    if (!set && strcmp(argv[2], "get"))
        return 1;
    uint32_t n = argument(argv[3], 1000000), warm = argument(argv[4], 100000),
             keys = argument(argv[5], 65536);
    uint32_t clients = argument(argv[6], 64), depth = argument(argv[7], 128),
             spin = argument(argv[8], 1000), pid = argument(argv[9], INT32_MAX);
    if (!n || !keys || !clients || !depth || keys % clients || n % clients || warm % clients)
        return 1;
    struct driver d = {.clients = clients,
                       .depth = depth,
                       .keys_per_client = keys / clients,
                       .per_lane = n / clients,
                       .warm = warm / clients};
    d.ep = epoll_create1(EPOLL_CLOEXEC);
    if (d.ep < 0)
        fail("client epoll_create1");
    d.lanes = calloc(clients, sizeof(*d.lanes));
    d.latencies = calloc(n, sizeof(*d.latencies));
    if (!d.lanes || !d.latencies)
        fail("allocate driver");
    for (uint32_t i = 0; i < clients; ++i) {
        struct lane *l = &d.lanes[i];
        l->fd = connect_to("127.0.0.1", port);
        struct epoll_event ev = {.events = EPOLLIN, .data.u32 = i};
        if (epoll_ctl(d.ep, EPOLL_CTL_ADD, l->fd, &ev))
            fail("client epoll_ctl");
        l->latest = calloc(d.keys_per_client, sizeof(*l->latest));
        l->samples = calloc(d.per_lane + d.warm, sizeof(*l->samples));
        l->request = malloc((size_t)depth * MAX_FRAME);
        l->expected = malloc((size_t)depth * MAX_FRAME);
        l->response = malloc((size_t)depth * MAX_FRAME);
        if (!l->latest || !l->samples || !l->request || !l->expected || !l->response)
            fail("allocate lane");
        for (uint32_t j = 0; j < d.keys_per_client; ++j) {
            uint32_t key = j * clients + i;
            l->latest[j] = key;
            struct sample seed = prepare(true, key, key);
            exchange(l->fd, &seed, spin);
        }
        uint32_t rnd = UINT32_C(0x2c71049d) ^ i;
        for (uint32_t t = 0; t < d.warm + d.per_lane; ++t) {
            uint32_t local = random_word(&rnd) % d.keys_per_client, key = local * clients + i;
            if (set)
                l->latest[local] = keys + t * clients + i;
            l->samples[t] = prepare(set, key, l->latest[local]);
        }
    }
    drive(&d, 0, d.warm, spin, false);
    struct cpu a = process_cpu(pid);
    struct rusage ra, rb;
    getrusage(RUSAGE_SELF, &ra);
    uint64_t start = nanos();
    uint32_t batches = drive(&d, d.warm, d.warm + d.per_lane, spin, true);
    double wall = (double)(nanos() - start) / 1e9;
    getrusage(RUSAGE_SELF, &rb);
    struct cpu b = process_cpu(pid);
    for (uint32_t i = 0; i < clients; ++i) {
        struct lane *l = &d.lanes[i];
        for (uint32_t j = 0; j < d.keys_per_client; ++j) {
            struct sample check = prepare(false, j * clients + i, l->latest[j]);
            exchange(l->fd, &check, spin);
        }
        close(l->fd);
        free(l->latest);
        free(l->samples);
        free(l->request);
        free(l->expected);
        free(l->response);
    }
    qsort(d.latencies, batches, sizeof(*d.latencies), compare_time);
    const double ticks = (double)sysconf(_SC_CLK_TCK);
    printf("{\"op\":\"%s\",\"commands\":%u,\"warmup\":%u,\"keys\":%u,\"validated_final_keys\":%u,"
           "\"clients\":%u,\"depth\":%u,"
           "\"batches\":%u,\"spin_us\":%u,\"rate\":%.2f,\"p99_batch_us\":%.3f,\"wall\":%.6f,"
           "\"client_user\":%.6f,\"client_sys\":%.6f,\"server_user\":%.6f,\"server_sys\":%.6f}\n",
           argv[2], n, warm, keys, keys, clients, depth, batches, spin, n / wall,
           d.latencies[((uint64_t)batches * 99 + 99) / 100 - 1] / 1000., wall,
           seconds(rb.ru_utime) - seconds(ra.ru_utime), seconds(rb.ru_stime) - seconds(ra.ru_stime),
           (b.user - a.user) / ticks, (b.system - a.system) / ticks);
    close(d.ep);
    free(d.lanes);
    free(d.latencies);
    return 0;
}
