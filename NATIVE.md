# Standalone RVT/2 server

`rivet-native` serves the typed RIVET kernel over a single TCP listener. Build it with the dedicated Cargo feature and start it on the default loopback port.

```sh
cargo build --release --locked --no-default-features --features native-server --bin rivet-native
./target/release/rivet-native
```

Use the Rust `rivet_kv::rvt2::Client` or another RVT/2 client. Each batch targets one 16-bit database ID. An empty batch opens that database and returns its epoch. Pass the returned epoch and the expected revision of each guarded key to perform a conditional update. A conflict aborts the entire batch. Connections receive replies in request order. Multiple connections can make progress on different workers at the same time. The protocol specifies the binary layout, operations and error codes. [RVT/2 reference](RVT2.md)

The bundled CLI uses RVT/2 with `--rvt2`. For example, `rivet-cli --rvt2 PUT example value` prints `OK`, and `rivet-cli --rvt2 GET example` prints `value`. Select the listener with `--addr HOST:PORT` and the database with `--db N`. Use `EPOCH` to obtain a hexadecimal epoch, `REV key` to read a revision and `--epoch HEX --if-rev N` to guard a command. `DELETE key` prints 1 or 0. `ADD key delta` takes a signed integer. `DOT key x y ...` takes decimal vector elements. For binary payloads pipe bytes to `rivet-cli --rvt2 --stdin PUT key` or `--stdin DOT key`. Set `RIVET_PASSWORD` and optionally `RIVET_USER` to authenticate. When connecting to the full server's TLS listener use `--tls-ca ROOTS.pem`, optional `--tls-name HOST`, and an optional `--tls-cert CERT.pem --tls-key KEY.pem` client identity.

The standalone server holds its data in memory. Each database receives a fresh random epoch on creation. After a process restart its keys are empty and its previous epoch fails a guard. Deployments that need a journal or replication can use the full server's RVT/2 listener.

## Placement

Each database has one owner, selected by its database ID modulo the worker count. The owner executes batches serially and owns its databases for the lifetime of the process. Concurrent clients that need a single transaction boundary must use the same database. A single hot database therefore uses one execution worker.

On Linux the server reads the launching thread's allowed CPU and memory-node lists from procfs and intersects them with the kernel's per-node CPU lists in sysfs. It places one worker per distinct logical CPU, visiting eligible nodes in rotation. For a fixed production topology use `RIVET_NATIVE_NUMA=required` and set the desired worker count. The startup log records each owner's execution mode and actual affinity, or reports it as unbound. When the Linux launch thread has exactly one permitted CPU and there is one owner, that thread executes batches directly on its current-thread I/O runtime. This avoids passing requests and replies between two threads scheduled on the same CPU. The usual database, frame, connection and in-flight limits still apply. A running batch can delay other sockets on that thread until it finishes. A CPU quota of one on a wider affinity mask keeps the dedicated worker thread.

Workers allocate their database indexes and execute requests after setting affinity. When Linux exposes several eligible memory nodes, the receiver passes each frame to its owner, which copies it into a worker allocation before decoding the payload. This gives the operating system a first-touch placement opportunity for request data retained by the store. The process inherits the host's memory policy. The network receiver and socket buffers have separate placement. On a single eligible node the worker decodes the transferred frame directly.

In `auto` mode an unavailable topology or a denied affinity request permits unbound workers. The portable placement path keeps the same partition ownership and bounded queues. On systems without Linux affinity support select `auto` or `off`.

## Configuration

Set these environment variables before startup. Numeric settings take decimal integers.

| Variable | Default | Meaning |
| --- | --- | --- |
| `RIVET_NATIVE_BIND` | `127.0.0.1:6380` | TCP IP address and port. Port zero selects an ephemeral port and the ready message reports it. |
| `RIVET_PASSWORD_FILE`, `RIVET_PASSWORD` | Unset | The file takes precedence, accepts binary bytes and strips trailing CR and LF. The environment form accepts UTF-8. Credentials must contain 1–1,024 bytes. |
| `RIVET_NATIVE_NUMA` | `auto` | `auto` uses Linux placement when available, `required` requires a discovered topology and successful affinity for each worker, and `off` uses unpinned workers. |
| `RIVET_NATIVE_WORKERS` | Available parallelism, capped at 32 | 1–256 owners. With Linux placement the count must also fit the permitted CPUs. The default accounts for the process CPU quota. |
| `RIVET_MAX_CLIENTS` | 256 | 1–65,536 simultaneous connections. At capacity the listener closes new connections. |
| `RIVET_NATIVE_QUEUE` | 64 | 1–65,536 waiting requests per dedicated worker. The single-CPU inline owner executes admitted requests immediately. |
| `RIVET_NATIVE_INFLIGHT` | 32 | 1–65,536 admitted requests across all connections, including replies awaiting a socket write. |
| `RIVET_NATIVE_BUFFER_BYTES` | 67,108,864 | Shared admission budget for incoming frames, from 16 MiB through 1 GiB. |
| `RIVET_NATIVE_DATABASES` | 256 | Maximum number of opened databases, from 1 to 65,536. Any valid database ID can acquire a slot. |
| `RIVET_RING_CAPACITY` | 1,024 | Retained change events per database, from 1 through 1,048,576. |
| `RIVET_NATIVE_TIMEOUT_SECONDS` | 30 | 1–3,600 seconds per frame read or reply write, including waits on idle sockets. |

Configure credentials before binding to a non-loopback address. Authenticate each connection as `default`. A failed authentication on a protected connection revokes its prior authorization. The endpoint uses TCP with cleartext credentials. Use a private encrypted tunnel when the network requires transport encryption.

An exhausted worker queue or database quota returns `Capacity` with the request ID. When the server cannot admit the frame body, it sends a failure and closes the connection. The input budget covers admitted wire bytes. Allow additional memory for simultaneous responses, worker-local frame copies, the dataset, retained change events and allocator overhead. Set a process or container memory limit appropriate for the deployment.

## Shutdown and verification

Use SIGTERM or Ctrl-C on Unix, or Ctrl-Break or Ctrl-C on Windows. The listener closes, idle and incomplete reads stop, and workers finish requests already queued. Sessions have up to the shorter of the configured timeout and 30 seconds to send outstanding replies. A client that loses its connection before receiving its reply has an unknown result for that request.

The integration check launches disposable processes on loopback and verifies the wire protocol, real worker placement where available, fallback placement, conditional rollback, partition isolation, authentication, bounded admission and signal handling.

```sh
python tests/verify_native_topology.py --server target/release/rivet-native
```
