# Inherited and private Linux loopback on Ryzen 9 7945HX

Both sides of each timed comparison ran in the same Linux network namespace. The inherited control retained the original WSL networking. The private case ran unshare with a new user and network namespace, checked the namespace ID, verified that it contained only its new loopback device, and brought that device up before launching either process. Both cases used a new user namespace with the same mapping of the calling user. The host network configuration was unchanged.

The stock client used one thread on guest CPU 6 and eight connections. Each server ran on CPU 4. RC3 used the packaged executable, one runtime worker, and 300 µs bounded polling. Both namespaces used identical executable hashes, client commands, memory limits, warmed key counts and peer settings. At each depth the two calibration rounds reversed the order of the six servers. The inherited environment ran first at P1 and P64, and the private environment ran first at P16. The order leaves host changes between namespace blocks as a possible source of variation.

The calibration used half the primary command count. Before measurement the stand reserved six full rounds in the private namespace if any RC3 throughput or RC3-to-fastest-peer ratio increased by more than 5% with isolation. The criterion applies separately to each of the six operation/depth combinations. [Decision and unrounded ratios](results/ryzen-7945hx/namespaces/net-decision.json)

| Depth | Command | Inherited RC3/s | Private RC3/s | RC3 change | Inherited fastest peer/s | Private fastest peer/s | RC3/peer ratio change |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | SET | 43,800 | 130,313 | +197.5% | DragonflyEpoll300 36,796 | DragonflyEpoll300 122,625 | -10.7% |
| 1 | GET | 43,548 | 131,065 | +201.0% | DragonflyEpoll300 38,047 | Dragonfly 121,453 | -5.7% |
| 16 | SET | 564,683 | 1,901,168 | +236.7% | Redis 484,904 | Redis100 1,443,077 | +13.1% |
| 16 | GET | 661,918 | 1,915,709 | +189.4% | Redis 518,555 | Redis 1,741,453 | -13.8% |
| 64 | SET | 1,511,463 | 3,606,960 | +138.6% | Redis100 1,269,410 | Redis100 2,488,101 | +21.8% |
| 64 | GET | 1,544,376 | 5,619,766 | +263.9% | Redis100 1,357,433 | Redis100 2,841,822 | +73.8% |

The calibration passed the preregistered threshold for an additional full-size run. The raw directory includes separate namespace setup records and both orders for every timed server.

Reproduce the calibration and its conditional full-size run with the stock executable layout accepted by the process comparator.

```sh
python3 tools/compare_loopback_profiles.py --runtime "$RUNTIME" --output "$OUT" --rc2 rivet-rc2 --rc3 rivet-rc3
```

## Six full rounds in the private network

Each server occupied each position once per depth; every ordered neighboring pair occurred exactly once. Each SET and GET used 200,000 requests at P1, 1 million at P16 and 500,000 at P64. Raw samples include CPU, RSS, p99, per-round order and exact executable identities.

| Depth | Server | Median SET/s | Median GET/s | Median SET/GET p99 (ms) |
|---:|---|---:|---:|---:|
| 1 | RC2 | 116,723 | 116,245 | 0.235 / 0.227 |
| 1 | RC3 | 132,626 | 132,891 | 0.055 / 0.055 |
| 1 | Redis | 113,286 | 111,393 | 0.143 / 0.143 |
| 1 | Valkey | 111,919 | 110,807 | 0.147 / 0.147 |
| 1 | Dragonfly | 122,100 | 122,890 | 0.211 / 0.203 |
| 1 | DragonflyEpoll300 | 122,368 | 122,437 | 0.211 / 0.211 |
| 16 | RC2 | 1,160,094 | 1,569,863 | 0.215 / 0.147 |
| 16 | RC3 | 1,919,393 | 1,913,891 | 0.063 / 0.063 |
| 16 | Redis | 1,456,684 | 1,759,027 | 0.171 / 0.143 |
| 16 | Valkey | 1,285,349 | 1,537,302 | 0.191 / 0.167 |
| 16 | Dragonfly | 786,164 | 824,402 | 0.231 / 0.231 |
| 16 | Redis100 | 1,454,583 | 1,737,684 | 0.171 / 0.151 |
| 64 | RC2 | 1,479,398 | 1,938,138 | 0.439 / 0.355 |
| 64 | RC3 | 3,597,352 | 5,747,494 | 0.195 / 0.103 |
| 64 | Redis | 2,500,222 | 2,849,393 | 0.287 / 0.287 |
| 64 | Valkey | 2,237,291 | 2,597,586 | 0.291 / 0.275 |
| 64 | Dragonfly | 1,135,160 | 1,106,271 | 0.563 / 0.727 |
| 64 | Redis100 | 2,531,824 | 2,924,264 | 0.291 / 0.271 |

Across the six private-network rounds, RC3 led the fastest peer by 8.4% for P1 SET and 8.1% for P1 GET. The corresponding P16 margins were 31.8% and 8.8%. P64 margins were 42.1% and 96.5%. Three of six medians met the 20% criterion. [Namespace setup and all rounds](results/ryzen-7945hx/namespaces)

## Route and TCP segment size

Both namespaces reported an MTU of 65,536 for the device named `lo`. An IPv4 route lookup for `127.0.0.1` in the inherited WSL namespace selected a gateway on `loopback0` in table 127. That interface had an MTU of 1,500. A connected client and server each reported an IP path MTU of 1,500 and a TCP maximum segment size of 1,448 before and after transferring 8,192 checked bytes in each direction. [Inherited route and TCP measurements](results/ryzen-7945hx/namespaces/route-inherited.json)

In the private namespace, the kernel selected a local route directly on `lo`. Both sockets reported an IP path MTU of 65,535 and a TCP maximum segment size of 54,784 after the same checked transfer. An IP path MTU and a TCP maximum segment size refer to different layers. Both observations used the same pair of applications and queried only the benchmark destination. [Private route and TCP measurements](results/ryzen-7945hx/namespaces/route-private.json)
