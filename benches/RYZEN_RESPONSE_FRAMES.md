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
