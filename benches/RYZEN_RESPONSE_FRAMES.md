# RESP frame handling in two network namespaces

Four independent server processes per build, per depth and per network setting measured the RC3 release and three experimental binaries. One stock Redis Benchmark 8.10.5 client thread on guest CPU 6 maintained eight connections to one server worker on CPU 4. Every server used 300 µs bounded polling, 8 GiB of address space and the same populated keyspace. The four-round schedule placed each build in every position and covered every ordered neighboring pair once.

The e539d862 build changes RESP frame recognition. Revision 2bcc8a11 adds a yield after a socket write. Revision 823d3133 builds on the same parsing changes and reads an immediately available continuation of an incomplete frame before sending responses accumulated for that connection. The shipping control uses deee0a3e. Each network setting includes its own contemporaneous RC3 control.

The inherited WSL route forwards the IPv4 localhost address through a virtual interface with an MTU of 1,500. The private namespace routes the same address directly over its own loopback device. Identical temporary user namespaces were used for both settings. [Network measurements](RYZEN_LOOPBACK.md)

## Pipeline depth 1

| Network | Server | SET/s [min–max] | GET/s [min–max] | SET/GET p99 (ms) | SET/GET versus RC3 | SET/GET versus parser |
|---|---|---:|---:|---:|---:|---:|
| inherited | RC3 | 43,736 [43,516–43,917] | 43,455 [42,481–45,025] | 0.271 / 0.271 | reference | — |
| inherited | RESP frame parsing | 42,882 [41,806–44,228] | 43,201 [41,468–43,328] | 0.279 / 0.283 | -2.0% / -0.6% | — |
| inherited | Yield after socket write | 43,986 [43,318–44,793] | 43,469 [42,562–44,131] | 0.271 / 0.283 | +0.6% / +0.0% | +2.6% / +0.6% |
| inherited | Read ready frame continuations | 43,808 [42,891–44,474] | 43,276 [43,029–46,404] | 0.271 / 0.279 | +0.2% / -0.4% | +2.2% / +0.2% |
| private | RC3 | 131,277 [129,702–131,839] | 131,278 [130,124–132,013] | 0.055 / 0.055 | reference | — |
| private | RESP frame parsing | 131,279 [129,955–132,626] | 130,895 [130,124–132,626] | 0.055 / 0.055 | +0.0% / -0.3% | — |
| private | Yield after socket write | 131,536 [130,976–131,666] | 131,970 [130,463–132,275] | 0.055 / 0.055 | +0.2% / +0.5% | +0.2% / +0.8% |
| private | Read ready frame continuations | 130,677 [129,702–131,406] | 131,451 [130,634–131,926] | 0.055 / 0.055 | -0.5% / +0.1% | -0.5% / +0.4% |

Full samples with per-process CPU, RSS and individual round order are available for the [inherited network](results/ryzen-7945hx/response-frames/frames-inherited-p1.json) and [private network](results/ryzen-7945hx/response-frames/frames-private-p1.json).

## Pipeline depth 16

| Network | Server | SET/s [min–max] | GET/s [min–max] | SET/GET p99 (ms) | SET/GET versus RC3 | SET/GET versus parser |
|---|---|---:|---:|---:|---:|---:|
| inherited | RC3 | 556,794 [542,594–559,910] | 669,183 [650,618–705,219] | 0.335 / 0.295 | reference | — |
| inherited | RESP frame parsing | 559,133 [554,017–564,334] | 667,170 [657,895–678,426] | 0.343 / 0.291 | +0.4% / -0.3% | — |
| inherited | Yield after socket write | 563,383 [547,046–564,653] | 665,394 [656,599–695,410] | 0.339 / 0.291 | +1.2% / -0.6% | +0.8% / -0.3% |
| inherited | Read ready frame continuations | 570,799 [564,653–592,417] | 668,473 [658,328–685,401] | 0.335 / 0.283 | +2.5% / -0.1% | +2.1% / +0.2% |
| private | RC3 | 1,897,533 [1,886,792–1,901,141] | 1,908,459 [1,855,288–1,934,236] | 0.063 / 0.059 | reference | — |
| private | RESP frame parsing | 1,906,580 [1,897,533–1,912,046] | 1,913,877 [1,908,397–1,915,709] | 0.063 / 0.059 | +0.5% / +0.3% | — |
| private | Yield after socket write | 1,899,337 [1,893,939–1,901,141] | 1,913,877 [1,901,141–1,919,386] | 0.059 / 0.055 | +0.1% / +0.3% | -0.4% / +0.0% |
| private | Read ready frame continuations | 1,906,580 [1,893,939–1,915,709] | 1,897,540 [1,890,359–1,923,077] | 0.063 / 0.063 | +0.5% / -0.6% | +0.0% / -0.9% |

Full samples with per-process CPU, RSS and individual round order are available for the [inherited network](results/ryzen-7945hx/response-frames/frames-inherited-p16.json) and [private network](results/ryzen-7945hx/response-frames/frames-private-p16.json).

## Pipeline depth 64

| Network | Server | SET/s [min–max] | GET/s [min–max] | SET/GET p99 (ms) | SET/GET versus RC3 | SET/GET versus parser |
|---|---|---:|---:|---:|---:|---:|
| inherited | RC3 | 1,522,171 [1,519,842–1,533,767] | 1,610,413 [1,572,428–1,712,346] | 0.455 / 0.447 | reference | — |
| inherited | RESP frame parsing | 1,515,471 [1,475,021–1,607,820] | 1,579,878 [1,519,845–1,613,006] | 0.447 / 0.451 | -0.4% / -1.9% | — |
| inherited | Yield after socket write | 1,520,470 [1,428,663–1,552,863] | 1,624,830 [1,533,767–1,689,297] | 0.447 / 0.439 | -0.1% / +0.9% | +0.3% / +2.8% |
| inherited | Read ready frame continuations | 1,574,870 [1,562,569–1,592,382] | 1,579,290 [1,475,021–1,639,449] | 0.439 / 0.463 | +3.5% / -1.9% | +3.9% / -0.0% |
| private | RC3 | 3,424,877 [3,355,919–3,731,582] | 5,650,260 [5,555,911–5,682,182] | 0.199 / 0.095 | reference | — |
| private | RESP frame parsing | 3,391,022 [3,205,333–3,521,352] | 5,587,124 [5,555,911–5,682,182] | 0.211 / 0.095 | -1.0% / -1.1% | — |
| private | Yield after socket write | 3,509,040 [3,424,877–3,546,326] | 5,682,182 [5,494,858–5,682,182] | 0.255 / 0.095 | +2.5% / +0.6% | +3.5% / +1.7% |
| private | Read ready frame continuations | 3,413,228 [3,378,594–3,496,727] | 5,587,124 [5,376,688–5,618,337] | 0.191 / 0.103 | -0.3% / -1.1% | +0.7% / +0.0% |

Full samples with per-process CPU, RSS and individual round order are available for the [inherited network](results/ryzen-7945hx/response-frames/frames-inherited-p64.json) and [private network](results/ryzen-7945hx/response-frames/frames-private-p64.json).
