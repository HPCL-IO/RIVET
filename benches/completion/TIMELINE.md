# Eight-connection TCP timeline

How often can a server with eight active stock clients make progress on a request? Two independent Linux traces measured the complete RIVET RC3 process and the [direct epoll storage probe](STOCK.md). Both used the same Redis Benchmark 8.10.5 executable, eight TCP connections, one CPU per side and the 300 µs server polling budget. Each observation mode paired instrumented and ordinary client runs over three rounds. The original driver rotated the two servers, which kept the order within each instrumented/control pair fixed for a given server. The current driver alternates both orders independently. The operations used the established keyspace and value sizes at P1, P16 and P64, with 32,768, 131,072 and 262,144 timed commands respectively per run. Across 144 samples, 20,447,232 timed commands completed and 3,244,032 keys passed independent readback. [All samples and timing histograms](../results/completion-wsl-socket-timing.json.gz)

## What the packets show

The first method captured outgoing IPv4 TCP packet headers on the private loopback interface. A filter selected the server port. A third core drained the packet ring every 2 ms. The ring reported zero drops across 1,081,416 recorded data segments. The analyzer checked TCP sequence continuity in each direction and exact request and response byte counts for every complete batch in the common eight-connection interval. It measured intervals between successive data segments across all sockets, including periods when the kernel sent acknowledgement-only packets. Each connection counted as outstanding from its first request bytes through its final response bytes.

The table gives the median of three samples per row. The last three columns divide the sum of wall time in global data gaps of at least 100 µs by the total common interval. For example, during 14.9% of the RC3 SET interval all eight connections had their replies on the wire and the next data segment took at least 100 µs to appear. Between one and seven outstanding requests account for the remaining long-gap time.

| P1 server | Command | End of request to first reply, median µs | End of reply to next request on same socket, median µs | All long gaps | Long gaps at 0 outstanding | Long gaps at 8 outstanding |
|---|---|---:|---:|---:|---:|---:|
| RC3 | SET | 45.7 | 49.0 | 26.8% | 14.9% | 7.4% |
| Direct epoll | SET | 10.1 | 71.6 | 30.3% | 14.0% | 11.8% |
| RC3 | GET | 32.4 | 58.1 | 18.6% | 7.9% | 6.6% |
| Direct epoll | GET | 7.2 | 69.5 | 9.8% | 5.6% | 1.5% |

The direct storage probe returned data sooner on the median P1 socket. The stock client took longer on that socket before its next request. Some long gaps in both variants occurred after the server had sent all eight replies. Others occurred while all eight connections still awaited replies on the wire. Neither condition identifies which process the guest or host scheduler had actually dispatched.

## When the stock client waits

The second method timed the stock client's actual `write`, `send`, `read`, `recv` and epoll wait calls. A preloaded Linux library recorded only timestamps, file descriptors and byte counts in memory. The benchmark retained its normal event loop and blocking semantics. The library measured thread CPU and elapsed time around each epoll wait. Their difference estimates the time outside the guest CPU inside that call and includes scheduling delays. The kernel may already have a response queued during an interval in which the application still has eight outstanding reads.

| P1 server | Command | Wall time outside CPU in epoll | In epoll calls lasting â‰¥100 µs | All long gaps between successful client data calls |
|---|---|---:|---:|---:|
| RC3 | SET | 56.1% | 55.5% | 75.0% |
| Direct epoll | SET | 55.7% | 55.3% | 77.6% |
| RC3 | GET | 57.9% | 57.2% | 78.5% |
| Direct epoll | GET | 51.2% | 51.0% | 77.4% |

Each method ran in a separate window. Packet and syscall percentages describe different intervals and cannot be subtracted. The local WSL2 guest's CPU availability varied considerably. Both assigned cores reached the 90% availability threshold immediately before and after 47 of 72 packet-run samples and 26 of 72 client-call samples. Individual uninstrumented controls and changes with instrumentation are included in the data. These measurements locate observable gaps and do not estimate the uninstrumented throughput advantage or the scheduler contribution on another machine.

## Reproduce on Linux

Run the stock client and both servers on loopback in a dedicated network namespace. Select separate physical cores for the server, client and packet observer. The packet helper requires access to Linux packet sockets. The client-call method runs unprivileged against the ordinary dynamically linked, single-threaded stock executable.

~~~sh
cc -std=c11 -O2 benches/completion/packet_times.c -o /tmp/rivet-packet-times
cc -std=c11 -O2 -fPIC -shared benches/completion/client_times.c -ldl -o /tmp/rivet-client-times.so

python3 benches/completion/timeline.py --rivet "$RIVET_SERVER" --probe "$EPOLL_PROBE" \
  --capture /tmp/rivet-packet-times --server-cpu 4 --client-cpu 6 --observer-cpu 8 \
  --rounds 3 --counts 32768 131072 262144 --output packet-times.json

python3 benches/completion/timeline.py --rivet "$RIVET_SERVER" --probe "$EPOLL_PROBE" \
  --client-probe /tmp/rivet-client-times.so --server-cpu 4 --client-cpu 6 --observer-cpu 8 \
  --rounds 3 --counts 32768 131072 262144 --output client-times.json
~~~

Use `--depths 1` to confine either run to P1. Adding `--trace-dir /path/to/new-directory` retains the individual binary event files alongside the aggregated distributions and their digests. The checked-in samples used RC3 SHA-256 `bd5f8f18a7006bc0029dce3494394c5d169df9ac3d3475dcc004d4949d0cebb1` and direct epoll SHA-256 `0f126b407a0e5628b22c24d357603da1f392a71a13a0455180618390ba29c639`. The archive contains the exact stock client and diagnostic binary digests.
