#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <linux/filter.h>
#include <linux/if_packet.h>
#include <linux/if_ether.h>
#include <net/if.h>
#include <poll.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <unistd.h>

static void fail(const char *msg) {
    perror(msg);
    exit(1);
}

static uint16_t be16(const uint8_t *p) {
    return (uint16_t)((p[0] << 8) | p[1]);
}

struct event {
    uint64_t ns;
    uint32_t seq;
    uint16_t len;
    uint16_t client;
    uint8_t reply;
    uint8_t pad[7];
};

_Static_assert(sizeof(struct event) == 24, "unexpected event layout");

int main(int argc, char **argv) {
    if (argc != 3 || __BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__) return 2;
    int port = atoi(argv[1]);
    if (port < 1 || port > 65535) return 2;
    FILE *out = fopen(argv[2], "wb");
    if (!out) fail("fopen");
    setvbuf(out, NULL, _IOFBF, 262144);
    int fd = socket(AF_PACKET, SOCK_RAW, htons(ETH_P_ALL));
    if (fd < 0) fail("AF_PACKET");
    struct sock_filter code[] = {
        BPF_STMT(BPF_LD | BPF_B | BPF_ABS, SKF_AD_OFF + SKF_AD_PKTTYPE),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, PACKET_OUTGOING, 0, 11),
        BPF_STMT(BPF_LD | BPF_H | BPF_ABS, 12),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, ETH_P_IP, 0, 9),
        BPF_STMT(BPF_LD | BPF_B | BPF_ABS, 23),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, IPPROTO_TCP, 0, 7),
        BPF_STMT(BPF_LD | BPF_W | BPF_ABS, 26),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, INADDR_LOOPBACK, 0, 5),
        BPF_STMT(BPF_LDX | BPF_B | BPF_MSH, 14),
        BPF_STMT(BPF_LD | BPF_H | BPF_IND, 14),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, (uint32_t)port, 3, 0),
        BPF_STMT(BPF_LD | BPF_H | BPF_IND, 16),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, (uint32_t)port, 1, 0),
        BPF_STMT(BPF_RET | BPF_K, 0),
        BPF_STMT(BPF_RET | BPF_K, 128),
    };
    struct sock_fprog filter = {sizeof(code) / sizeof(code[0]), code};
    if (setsockopt(fd, SOL_SOCKET, SO_ATTACH_FILTER, &filter, sizeof(filter))) fail("filter");
    int version = TPACKET_V2;
    if (setsockopt(fd, SOL_PACKET, PACKET_VERSION, &version, sizeof(version))) fail("version");
    struct tpacket_req ring = {
        .tp_block_size = 65536, .tp_block_nr = 128, .tp_frame_size = 256, .tp_frame_nr = 32768
    };
    if (setsockopt(fd, SOL_PACKET, PACKET_RX_RING, &ring, sizeof(ring))) fail("ring");
    size_t bytes = (size_t)ring.tp_block_nr * ring.tp_block_size;
    uint8_t *memory = mmap(NULL, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (memory == MAP_FAILED) fail("mmap");
    struct sockaddr_ll addr = {
        .sll_family = AF_PACKET, .sll_protocol = htons(ETH_P_ALL), .sll_ifindex = (int)if_nametoindex("lo")
    };
    if (!addr.sll_ifindex || bind(fd, (void *)&addr, sizeof(addr))) fail("bind loopback");
    puts("READY");
    fflush(stdout);
    struct pollfd stop = {STDIN_FILENO, POLLIN | POLLHUP, 0};
    unsigned idx = 0;
    int done = 0;
    unsigned long records = 0;
    for (;;) {
        struct tpacket2_hdr *h = (void *)(memory + idx * ring.tp_frame_size);
        if (!(__atomic_load_n(&h->tp_status, __ATOMIC_ACQUIRE) & TP_STATUS_USER)) {
            if (done) break;
            if (poll(&stop, 1, 2) < 0) {
                if (errno == EINTR) continue;
                fail("poll");
            }
            done = stop.revents != 0;
            continue;
        }
        const uint8_t *ip = (uint8_t *)h + h->tp_net;
        unsigned ihl = 4 * (ip[0] & 15);
        const uint8_t *tcp = ip + ihl;
        if (h->tp_net + ihl + 20 > h->tp_mac + h->tp_snaplen || ihl < 20) {
            fputs("Invalid IPv4/TCP header\n", stderr);
            return 1;
        }
        unsigned headers = ihl + 4 * (tcp[12] >> 4);
        unsigned total = be16(ip + 2);
        if (total > headers) {
            int reply = be16(tcp) == port;
            uint32_t seq;
            memcpy(&seq, tcp + 4, sizeof(seq));
            struct event event = {
                (uint64_t)h->tp_sec * 1000000000 + h->tp_nsec, ntohl(seq), total - headers,
                be16(tcp + (reply ? 2 : 0)), reply, {0}
            };
            if (fwrite(&event, sizeof(event), 1, out) != 1) fail("write");
            records++;
        }
        __atomic_store_n(&h->tp_status, TP_STATUS_KERNEL, __ATOMIC_RELEASE);
        idx = (idx + 1) % ring.tp_frame_nr;
    }
    struct tpacket_stats stat;
    socklen_t size = sizeof(stat);
    if (getsockopt(fd, SOL_PACKET, PACKET_STATISTICS, &stat, &size)) fail("statistics");
    if (fclose(out)) fail("close output");
    printf("%u %u %lu\n", stat.tp_packets, stat.tp_drops, records);
    return stat.tp_drops ? 3 : 0;
}
