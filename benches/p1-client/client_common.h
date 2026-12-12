#ifndef RIVET_DIAGNOSTIC_CLIENT_COMMON_H
#define RIVET_DIAGNOSTIC_CLIENT_COMMON_H
#define _POSIX_C_SOURCE 200809L
#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <netinet/tcp.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

enum { VALUE_SIZE = 64, MAX_FRAME = 160 };
struct frame {
    unsigned char bytes[MAX_FRAME];
    size_t len;
};
struct sample {
    struct frame request;
    struct frame expected;
};
struct cpu {
    uint64_t user, system;
};

static void fail(const char *message) {
    perror(message);
    exit(EXIT_FAILURE);
}

static uint32_t argument(const char *s, uint32_t maximum) {
    char *end = NULL;
    errno = 0;
    unsigned long value = strtoul(s, &end, 10);
    if (errno || end == s || *end || value > maximum) {
        fprintf(stderr, "Invalid integer: %s\n", s);
        exit(EXIT_FAILURE);
    }
    return (uint32_t)value;
}

static uint64_t nanos(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) fail("clock_gettime");
    return (uint64_t)t.tv_sec * 1000000000 + (uint64_t)t.tv_nsec;
}

static uint32_t random_word(uint32_t *state) {
    *state ^= *state << 13;
    *state ^= *state >> 17;
    *state ^= *state << 5;
    return *state;
}

static void value_for(uint32_t version, unsigned char *out) {
    uint32_t seed = version ^ UINT32_C(0x379c9417);
    for (size_t i = 0; i < VALUE_SIZE; ++i)
        out[i] = (unsigned char)random_word(&seed);
    out[0] = version >> 24;
    out[1] = version >> 16;
    out[2] = version >> 8;
    out[3] = version;
}

static struct frame text(const char *s) {
    struct frame result;
    result.len = strlen(s);
    memcpy(result.bytes, s, result.len);
    return result;
}

static struct frame bulk(uint32_t version) {
    struct frame result = text("$64\r\n");
    value_for(version, result.bytes + result.len);
    result.len += VALUE_SIZE;
    memcpy(result.bytes + result.len, "\r\n", 2);
    result.len += 2;
    return result;
}

static struct sample prepare(bool write, uint32_t key, uint32_t version) {
    struct sample cmd;
    struct frame *req = &cmd.request;
    req->len = (size_t)snprintf((char *)req->bytes, MAX_FRAME,
        write ? "*3\r\n$3\r\nSET\r\n$9\r\nk%08" PRIx32 "\r\n"
              : "*2\r\n$3\r\nGET\r\n$9\r\nk%08" PRIx32 "\r\n", key);
    struct frame value = bulk(version);
    if (write) {
        memcpy(req->bytes + req->len, value.bytes, value.len);
        req->len += value.len;
        cmd.expected = text("+OK\r\n");
    } else {
        cmd.expected = value;
    }
    return cmd;
}

static int connect_to(const char *host, uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) fail("socket");
    int on = 1;
    struct timeval timeout = {.tv_sec = 5};
    if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on)) ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) ||
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)))
        fail("setsockopt");
    struct sockaddr_in server = {.sin_family = AF_INET, .sin_port = htons(port)};
    if (inet_pton(AF_INET, host, &server.sin_addr) != 1) {
        fprintf(stderr, "An IPv4 address is required\n");
        exit(EXIT_FAILURE);
    }
    if (connect(fd, (const struct sockaddr *)&server, sizeof(server))) fail("connect");
    return fd;
}

static uint64_t exchange(int fd, const struct sample *sample, uint32_t spin_us) {
    const uint64_t started = nanos();
    const uint64_t spin_end = started + (uint64_t)spin_us * 1000;
    size_t sent = 0;
    while (sent < sample->request.len) {
        ssize_t n = send(fd, sample->request.bytes + sent, sample->request.len - sent, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) fail("send");
        sent += (size_t)n;
    }
    unsigned char response[MAX_FRAME];
    size_t received = 0;
    bool busy = spin_us != 0;
    while (received < sample->expected.len) {
        int flags = busy ? MSG_DONTWAIT : 0;
        ssize_t n = recv(fd, response + received, sample->expected.len - received, flags);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && busy && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            busy = nanos() < spin_end;
            continue;
        }
        if (n < 0) fail("recv");
        if (!n) {
            fprintf(stderr, "Server closed before the complete reply\n");
            exit(EXIT_FAILURE);
        }
        received += (size_t)n;
    }
    if (memcmp(response, sample->expected.bytes, received) != 0) {
        fprintf(stderr, "RESP reply did not match the expected binary value\n");
        exit(EXIT_FAILURE);
    }
    return nanos() - started;
}

static struct cpu process_cpu(uint32_t pid) {
    struct cpu c = {0};
    if (!pid) return c;
    char path[64], line[8192];
    snprintf(path, sizeof(path), "/proc/%" PRIu32 "/stat", pid);
    FILE *src = fopen(path, "r");
    if (!src || !fgets(line, sizeof(line), src)) fail("server process counters");
    fclose(src);
    char *end = strrchr(line, ')');
    if (!end) fail("server process counters");
    char *save = NULL;
    char *token = strtok_r(end + 1, " ", &save);
    for (int field = 3; token && field <= 15; ++field) {
        if (field == 14) c.user = strtoull(token, NULL, 10);
        if (field == 15) {
            c.system = strtoull(token, NULL, 10);
            return c;
        }
        token = strtok_r(NULL, " ", &save);
    }
    fail("server process counters");
    return c;
}

static double seconds(struct timeval t) {
    return (double)t.tv_sec + (double)t.tv_usec / 1e6;
}

static int compare_time(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

#endif
