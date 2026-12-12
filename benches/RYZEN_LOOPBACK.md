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
