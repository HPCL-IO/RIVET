#include "client_common.h"

int main(int argc, char **argv) {
    if (argc != 9) {
        fprintf(stderr, "Usage: %s IPV4 PORT set|get REQUESTS WARMUP KEYS SPIN_US SERVER_PID\n", argv[0]);
        return EXIT_FAILURE;
    }
    const bool write = strcmp(argv[3], "set") == 0;
    if (!write && strcmp(argv[3], "get") != 0) return EXIT_FAILURE;
    uint32_t port = argument(argv[2], 65535);
    uint32_t count = argument(argv[4], 2000000), warmup = argument(argv[5], 200000);
    uint32_t keys = argument(argv[6], 100000), spin_us = argument(argv[7], 1000);
    uint32_t server_pid = argument(argv[8], INT32_MAX);
    if (!count || !keys || !port) return EXIT_FAILURE;
    uint32_t *last = calloc(keys, sizeof(*last));
    struct sample *samples = calloc(count + warmup, sizeof(*samples));
    uint64_t *latency = calloc(count, sizeof(*latency));
    if (!last || !samples || !latency) fail("allocate workload");
    int fd = connect_to(argv[1], (uint16_t)port);
    for (uint32_t key = 0; key < keys; ++key) {
        last[key] = key;
        struct sample seed = prepare(true, key, last[key]);
        exchange(fd, &seed, spin_us);
    }
    uint32_t random = UINT32_C(0x2c71049d);
    for (uint32_t i = 0; i < count + warmup; ++i) {
        uint32_t key = random_word(&random) % keys;
        if (write) last[key] = keys + i;
        samples[i] = prepare(write, key, last[key]);
    }
    for (uint32_t i = 0; i < warmup; ++i) exchange(fd, &samples[i], spin_us);
    struct cpu cpu_before = process_cpu(server_pid);
    struct rusage before, after;
    if (getrusage(RUSAGE_SELF, &before)) fail("getrusage");
    uint64_t start = nanos();
    for (uint32_t i = 0; i < count; ++i)
        latency[i] = exchange(fd, &samples[warmup + i], spin_us);
    double wall = (double)(nanos() - start) / 1e9;
    if (getrusage(RUSAGE_SELF, &after)) fail("getrusage");
    struct cpu cpu_after = process_cpu(server_pid);
    for (uint32_t key = 0; key < keys; ++key) {
        struct sample check = prepare(false, key, last[key]);
        exchange(fd, &check, spin_us);
    }
    qsort(latency, count, sizeof(*latency), compare_time);
    double ticks = (double)sysconf(_SC_CLK_TCK);
    double user = seconds(after.ru_utime) - seconds(before.ru_utime);
    double system = seconds(after.ru_stime) - seconds(before.ru_stime);
    printf("{\"operation\":\"%s\",\"requests\":%u,\"warmup\":%u,\"keys\":%u,\"value_bytes\":%d,"
           "\"spin_us\":%u,\"wall_seconds\":%.7f,\"rps\":%.2f,\"p50_us\":%.3f,"
           "\"p99_us\":%.3f,\"client_user_seconds\":%.6f,\"client_sys_seconds\":%.6f,"
           "\"server_user_seconds\":%.6f,\"server_sys_seconds\":%.6f,"
           "\"client_voluntary_switches\":%ld,\"client_involuntary_switches\":%ld,"
           "\"validated_final_keys\":%u}\n",
           argv[3], count, warmup, keys, VALUE_SIZE, spin_us, wall, count / wall,
           latency[(count-1)/2] / 1000., latency[((uint64_t)count*99+99)/100-1] / 1000.,
           user, system, (cpu_after.user - cpu_before.user) / ticks,
           (cpu_after.system - cpu_before.system) / ticks,
           after.ru_nvcsw - before.ru_nvcsw, after.ru_nivcsw - before.ru_nivcsw, keys);
    close(fd);
    free(last);
    free(samples);
    free(latency);
    return EXIT_SUCCESS;
}
