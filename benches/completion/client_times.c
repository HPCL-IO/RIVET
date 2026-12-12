#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

struct event {
    uint64_t start;
    uint64_t end;
    uint64_t cpu;
    int32_t fd;
    int32_t result;
    uint8_t op;
    uint8_t pad[7];
};

_Static_assert(sizeof(struct event) == 40, "unexpected event layout");

static struct event *events;
static size_t used, capacity;
static int output = -1;

static ssize_t (*real_send)(int, const void *, size_t, int);
static ssize_t (*real_recv)(int, void *, size_t, int);
static ssize_t (*real_write)(int, const void *, size_t);
static ssize_t (*real_read)(int, void *, size_t);
static int (*real_wait)(int, struct epoll_event *, int, int);
static int (*real_pwait)(int, struct epoll_event *, int, int, const sigset_t *);

static uint64_t stamp(clockid_t clock) {
    struct timespec t;
    if (clock_gettime(clock, &t)) _exit(116);
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

__attribute__((constructor)) static void open_trace(void) {
    real_send = dlsym(RTLD_NEXT, "send");
    real_recv = dlsym(RTLD_NEXT, "recv");
    real_write = dlsym(RTLD_NEXT, "write");
    real_read = dlsym(RTLD_NEXT, "read");
    real_wait = dlsym(RTLD_NEXT, "epoll_wait");
    real_pwait = dlsym(RTLD_NEXT, "epoll_pwait");
    if (!real_send || !real_recv || !real_write || !real_read || !real_wait || !real_pwait) _exit(117);
    const char *file = getenv("RIVET_CLIENT_TRACE");
    const char *limit = getenv("RIVET_CLIENT_TRACE_EVENTS");
    if (!file || !limit) _exit(118);
    capacity = strtoul(limit, NULL, 10);
    if (!capacity || capacity > 16000000) _exit(119);
    output = open(file, O_CREAT | O_TRUNC | O_WRONLY | O_CLOEXEC, 0600);
    if (output < 0) _exit(120);
    events = mmap(NULL, sizeof(*events) * capacity, PROT_READ | PROT_WRITE,
                  MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE, -1, 0);
    if (events == MAP_FAILED) _exit(121);
}

__attribute__((destructor)) static void close_trace(void) {
    size_t remaining = used * sizeof(*events);
    const char *p = (const char *)events;
    while (remaining) {
        ssize_t n = syscall(SYS_write, output, p, remaining);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) _exit(122);
        p += n;
        remaining -= n;
    }
    if (close(output)) _exit(123);
}

static void record(uint8_t op, int fd, ssize_t result, uint64_t start, uint64_t cpu) {
    int saved = errno;
    if (used == capacity) _exit(124);
    uint64_t end = stamp(CLOCK_MONOTONIC);
    events[used++] = (struct event){start, end, cpu ? stamp(CLOCK_THREAD_CPUTIME_ID) - cpu : 0,
                                    fd, (int32_t)result, op, {0}};
    errno = saved;
}

ssize_t write(int fd, const void *data, size_t len) {
    if (fd < 3 || !events) return real_write(fd, data, len);
    uint64_t start = stamp(CLOCK_MONOTONIC);
    ssize_t n = real_write(fd, data, len);
    record(0, fd, n, start, 0);
    return n;
}

ssize_t send(int fd, const void *data, size_t len, int flags) {
    uint64_t start = stamp(CLOCK_MONOTONIC);
    ssize_t n = real_send(fd, data, len, flags);
    record(0, fd, n, start, 0);
    return n;
}

ssize_t read(int fd, void *data, size_t len) {
    if (fd < 3 || !events) return real_read(fd, data, len);
    uint64_t start = stamp(CLOCK_MONOTONIC);
    ssize_t n = real_read(fd, data, len);
    record(1, fd, n, start, 0);
    return n;
}

ssize_t recv(int fd, void *data, size_t len, int flags) {
    uint64_t start = stamp(CLOCK_MONOTONIC);
    ssize_t n = real_recv(fd, data, len, flags);
    record(1, fd, n, start, 0);
    return n;
}

int epoll_wait(int fd, struct epoll_event *ready, int max, int timeout) {
    uint64_t cpu = stamp(CLOCK_THREAD_CPUTIME_ID), start = stamp(CLOCK_MONOTONIC);
    int n = real_wait(fd, ready, max, timeout);
    record(2, fd, n, start, cpu);
    return n;
}

int epoll_pwait(int fd, struct epoll_event *ready, int max, int timeout, const sigset_t *mask) {
    uint64_t cpu = stamp(CLOCK_THREAD_CPUTIME_ID), start = stamp(CLOCK_MONOTONIC);
    int n = real_pwait(fd, ready, max, timeout, mask);
    record(2, fd, n, start, cpu);
    return n;
}
