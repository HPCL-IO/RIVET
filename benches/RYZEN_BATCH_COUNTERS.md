# Batching command counters and timing on two loopback paths

The 2fd22954 build merges the exact standalone timing and command counts within each locked batch. A four-pair comparison used the packaged RC3 control, eight stock client connections and one runtime worker with 300 µs bounded polling. The two builds alternated in AB, BA, BA and AB order on the same guest cores and inside the same network namespace. [WSL route and private loopback measurements](RYZEN_LOOPBACK.md)

| Network | Depth | Command | RC3/s | Batched/s | Change | Pairs faster | RC3/batched p99 (ms) |
|---|---:|---|---:|---:|---:|---:|---:|
| inherited | 16 | SET | 553,557 | 548,606 | -0.9% | 2/4 | 0.331 / 0.351 |
| inherited | 16 | GET | 664,711 | 667,782 | +0.5% | 3/4 | 0.295 / 0.283 |
| private | 16 | SET | 1,883,266 | 1,897,540 | +0.8% | 4/4 | 0.059 / 0.063 |
| private | 16 | GET | 1,888,576 | 1,892,163 | +0.2% | 2/4 | 0.059 / 0.059 |
| inherited | 64 | SET | 1,475,312 | 1,508,396 | +2.2% | 3/4 | 0.455 / 0.459 |
| inherited | 64 | GET | 1,585,332 | 1,570,235 | -1.0% | 2/4 | 0.443 / 0.479 |
| private | 64 | SET | 3,521,352 | 3,547,040 | +0.7% | 2/4 | 0.203 / 0.195 |
| private | 64 | GET | 5,747,494 | 5,562,091 | -3.2% | 1/4 | 0.091 / 0.091 |

[All samples, CPU consumption, RSS, clock interval and namespace setup](results/ryzen-7945hx/command-counters)
