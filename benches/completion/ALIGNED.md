# Request and reply timing on the Ryzen host

Two Linux network configurations ran the same client and an instrumented build of the RC3 server. The server recorded TCP read completion, start of the reply write, and write completion on the same monotonic clock as the client. The trace buffer belongs to one connection and is saved on disconnect. Both configurations used guest CPUs 4 and 6, eight sockets, one thread at each end and a 300 µs bounded server polling window. Two rounds reversed the order of the traced and untraced controls and of SET and GET. Together the 48 intervals covered 6,815,744 commands and 1,081,344 independent key checks.

The server split 78.4% of the depth-64 SET batches into multiple application writes on the inherited WSL route. All 8,192 corresponding batches used one write each on the private loopback. A write here is the server's complete reply-buffer flush. TCP may merge or split these bytes again. In particular, the depth-64 GET client received more split batches than the server wrote.

| Route | Depth | Command | Untraced/s | Traced/s | Split server writes / batches | Split client transfers / batches | Long waits | Long waits / trace | After write / long waits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| Inherited | 1 | SET | 44,448 | 43,182 | 0/65,536 | 0/65,536 | 822 | 7.40% | 70.4% |
| Inherited | 1 | GET | 45,173 | 42,616 | 0/65,536 | 0/65,536 | 725 | 6.09% | 72.1% |
| Inherited | 16 | SET | 553,135 | 550,762 | 4,084/16,384 | 2,972/16,384 | 220 | 5.74% | 91.1% |
| Inherited | 16 | GET | 669,013 | 655,426 | 0/16,384 | 0/16,384 | 167 | 5.34% | 76.4% |
| Inherited | 64 | SET | 1,510,929 | 1,468,605 | 6,422/8,192 | 4,316/8,192 | 180 | 6.74% | 85.9% |
| Inherited | 64 | GET | 1,567,099 | 1,579,238 | 2,362/8,192 | 4,940/8,192 | 131 | 5.51% | 95.5% |
| Private | 1 | SET | 131,074 | 125,550 | 0/65,536 | 0/65,536 | 3 | 0.07% | 6.9% |
| Private | 1 | GET | 130,315 | 125,555 | 0/65,536 | 0/65,536 | 0 | 0.00% | — |
| Private | 16 | SET | 1,899,993 | 1,725,827 | 0/16,384 | 0/16,384 | 0 | 0.00% | — |
| Private | 16 | GET | 1,823,610 | 1,833,264 | 0/16,384 | 0/16,384 | 1 | 0.16% | 70.4% |
| Private | 64 | SET | 3,473,477 | 3,975,529 | 0/8,192 | 0/8,192 | 5 | 0.69% | 1.5% |
| Private | 64 | GET | 5,638,157 | 5,203,724 | 0/8,192 | 0/8,192 | 0 | 0.00% | — |

Long waits are client epoll calls lasting at least 100 µs that started with all eight batches outstanding. The analysis excludes the first and last 16 completed batches. For each socket the driver sums contiguous client sends and receives and verifies the exact byte totals. For the server it sums write sizes to the response size and keeps the final read and write boundaries of each batch. Earlier fragments fall before that final read. A client batch counts as split if either direction took multiple calls. Percentages pool elapsed time across both rounds. A dash marks an empty sample.

The analyzer checks that the server's recorded completion intervals are sequential. When the client has consumed N complete batches, the end of the server's (N+1)th complete write in time order establishes when at least one completed response remains unconsumed. The last column counts the part of each wait after that point. It includes transport and client scheduling delays. The trace cannot distinguish their individual contributions or identify which socket woke the client. The short traced runs characterize packet handling. The [separate full process comparisons](../RYZEN_LOOPBACK.md) use the actual release binaries.

## Reproduction

The diagnostic patch applies to the source of revision `4fde2a4`. Use a separate checkout for instrumentation. Apply the patch, follow the [Linux profile build](../../tools/pgo/README.md), then run the driver from the current source tree. The patch has SHA-256 `dc9457b5626dff2fa5c3a6cf354d9f5466571a43e1ef35508fb14b30202486c2` after decompression. Both runs used the same diagnostic executable with SHA-256 `a1ff4a5d6695fa49202a27374de098caccaf44401873d29f7f102d493a268467`. The untraced controls run that executable with recording disabled.

```sh
gzip -dc benches/results/server-timing-84fa2066.patch.gz | git -C "$DIAGNOSTIC_SOURCE" apply -
cc -std=c11 -O2 -fPIC -shared benches/completion/client_times.c -ldl -o /tmp/rivet-client-times.so
for net in inherited private; do
  python3 tools/with_linux_loopback.py --network "$net" --record "$net-context.json" -- \
    python3 benches/completion/align.py --rivet "$DIAGNOSTIC_SERVER" \
    --client-probe /tmp/rivet-client-times.so --benchmark "$BENCHMARK" \
    --server-cpu 4 --client-cpu 6 --rounds 2 --output "$net-trace.json"
done
```

[Alignment driver](align.py) · [Timing patch](../results/server-timing-84fa2066.patch.gz) · [Inherited trace statistics](../results/ryzen-7945hx/namespaces/trace-inherited.json) · [Private trace statistics](../results/ryzen-7945hx/namespaces/trace-private.json)
