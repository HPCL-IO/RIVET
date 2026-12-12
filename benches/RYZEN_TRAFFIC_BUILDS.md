# RC3 compiler profiles, storage pages and reactor polling on Ryzen

The six-round rotation compared the packaged RC3 executable with five experimental configurations. Each server ran on guest CPU 4 with one runtime worker and a 300 µs maximum polling window. Eight connections shared one stock Redis Benchmark 8.10.5 thread on guest CPU 6. Both guest CPU numbers represent separate physical core IDs. Each round placed every participant in a different position. Across six rounds every ordered neighboring pair occurred once.

RC3 and the two alternative profile-guided builds used deee0a3e with the standard page directory and identical compiler flags. The additional training used seven sockets, one runtime worker and 271,038 verified responses with changing values and frame sizes. The combined profile merged this run with the RC3 profile. The single-thread profile used the additional training alone. Both experiments left the application source unchanged.

The direct-directory executable came from c3ae3ace with the optional throughput-pages build feature. The two PAUSE settings shared a single bd317b0f executable and differed only in RIVET_POLL_PAUSE. All other server settings matched the reference.

## Pipeline depth 1

Each command used 200,000 requests over 65,536 preloaded keys with 256-byte values. The range gives all six observed throughput samples. CPU time, RSS, p99 and individual round order are in the [raw results](results/ryzen-7945hx/traffic-rc3-p1.json).

| Build | SET/s [min–max] | GET/s [min–max] | SET/GET p99 (ms) | SET/GET change versus RC3 | Rounds above RC3 SET/GET |
|---|---:|---:|---:|---:|---:|
| RC3 | 44,204 [42,772–46,168] | 43,160 [42,626–43,526] | 0.271 / 0.279 | reference | — |
| Direct page directory | 42,974 [41,885–45,434] | 43,145 [42,689–45,517] | 0.275 / 0.275 | -2.8% / -0.0% | 3 / 4 |
| Combined PGO | 42,553 [42,337–44,248] | 43,337 [41,815–45,830] | 0.279 / 0.279 | -3.7% / +0.4% | 0 / 4 |
| Single-thread PGO | 43,281 [41,434–46,729] | 44,341 [42,427–46,062] | 0.275 / 0.275 | -2.1% / +2.7% | 3 / 5 |
| 4 idle PAUSE instructions | 42,883 [41,675–44,346] | 43,793 [42,699–44,228] | 0.275 / 0.271 | -3.0% / +1.5% | 1 / 5 |
| 16 idle PAUSE instructions | 42,805 [41,693–45,893] | 42,699 [41,999–44,004] | 0.279 / 0.283 | -3.2% / -1.1% | 3 / 2 |

## Pipeline depth 16

Each command used 1,000,000 requests over 1,024 preloaded keys with 64-byte values. The range gives all six observed throughput samples. CPU time, RSS, p99 and individual round order are in the [raw results](results/ryzen-7945hx/traffic-rc3-p16.json).

| Build | SET/s [min–max] | GET/s [min–max] | SET/GET p99 (ms) | SET/GET change versus RC3 | Rounds above RC3 SET/GET |
|---|---:|---:|---:|---:|---:|
| RC3 | 556,207 [517,063–566,893] | 667,335 [660,066–687,285] | 0.343 / 0.287 | reference | — |
| Direct page directory | 559,759 [535,906–581,734] | 674,532 [654,879–716,332] | 0.331 / 0.283 | +0.6% / +1.1% | 3 / 4 |
| Combined PGO | 547,570 [511,771–567,537] | 678,924 [660,502–722,543] | 0.335 / 0.279 | -1.6% / +1.7% | 3 / 6 |
| Single-thread PGO | 555,094 [518,403–575,705] | 667,373 [655,738–716,846] | 0.331 / 0.279 | -0.2% / +0.0% | 4 / 3 |
| 4 idle PAUSE instructions | 561,367 [547,046–576,701] | 663,133 [643,501–670,691] | 0.339 / 0.291 | +0.9% / -0.6% | 4 / 1 |
| 16 idle PAUSE instructions | 547,499 [531,915–574,382] | 654,023 [635,324–666,222] | 0.343 / 0.295 | -1.6% / -2.0% | 2 / 1 |

## Pipeline depth 64

Each command used 500,000 requests over 1,024 preloaded keys with 64-byte values. The range gives all six observed throughput samples. CPU time, RSS, p99 and individual round order are in the [raw results](results/ryzen-7945hx/traffic-rc3-p64.json).

| Build | SET/s [min–max] | GET/s [min–max] | SET/GET p99 (ms) | SET/GET change versus RC3 | Rounds above RC3 SET/GET |
|---|---:|---:|---:|---:|---:|
| RC3 | 1,499,431 [1,381,304–1,552,894] | 1,620,854 [1,543,235–1,655,656] | 0.467 / 0.451 | reference | — |
| Direct page directory | 1,488,387 [1,441,014–1,519,854] | 1,618,255 [1,572,428–1,666,773] | 0.467 / 0.443 | -0.7% / -0.2% | 3 / 2 |
| Combined PGO | 1,531,480 [1,445,179–1,538,560] | 1,615,568 [1,548,087–1,700,789] | 0.447 / 0.447 | +2.1% / -0.3% | 4 / 2 |
| Single-thread PGO | 1,492,650 [1,470,682–1,557,657] | 1,587,547 [1,470,682–1,655,735] | 0.463 / 0.475 | -0.5% / -2.1% | 3 / 2 |
| 4 idle PAUSE instructions | 1,519,802 [1,483,774–1,567,498] | 1,623,480 [1,582,380–1,650,191] | 0.439 / 0.467 | +1.4% / +0.2% | 5 / 3 |
| 16 idle PAUSE instructions | 1,497,100 [1,445,179–1,562,600] | 1,589,888 [1,358,709–1,613,006] | 0.459 / 0.459 | -0.2% / -1.9% | 3 / 1 |
