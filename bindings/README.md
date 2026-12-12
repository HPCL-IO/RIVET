# RVT/1 language bindings

The four clients use their language's standard library. Connect to the native port, call `snapshot` to get the current values and a cursor, and pass that cursor to `changes`. Each batch contains ordered changes and the cursor after the last returned change. A deletion carries a null value. A ring gap or epoch mismatch produces a `LAGGED` server error. Obtain a new snapshot to start again.

Keep the epoch as opaque bytes and the revision as a 64-bit integer. Persist the new cursor after processing its batch. A saved cursor works after a client reconnects to the same logical database and epoch. Use `cursor` to start observing at the current revision when you already have the data you need.

| Language | Source | Binary strings | Revision | Ring gap |
|---|---|---|---|---|
| Python 3.8+ | [rivet.py](python/rivet.py) | `bytes` | `int` | `Lagged` |
| Go 1.22+ | [Go package](go) | `[]byte` | `int64` | `ServerError.Lagged()` |
| Node.js 20+ | [ES module](node/rivet.mjs) | `Buffer` | `bigint` | `ServerError.lagged` |
| Java 17+ | [Client.java](java/io/hpcl/rivet/Client.java) | `byte[]` | `long` | `ServerError.lagged()` |

The general `call` API accepts a numeric opcode and binary arguments. Use 45 for AUTH and 47 for SELECT when needed. PING, GET, SET and DEL use 1 through 4. The server's [append-only table](../src/server/wire.rs) defines the remaining opcodes. Each client serializes command/reply round trips on its connection. Use these command connections for requests with one response, including the revision feed.

### Python

Add the `python` directory to your import path.

```python
from rivet import Client

with Client.connect("localhost", 6380) as client:
    cursor, values = client.snapshot()
    client.call(3, b"device", b"online")
    cursor, rows = client.changes(cursor)
```

### Go

Import the module at `github.com/HPCL-IO/RIVET/bindings/go`. Supply a `net.Conn` opened with the application's dial timeout and deadlines.

```go
client, err := rivet.Open(conn)
if err != nil { return err }
defer client.Close()
cursor, values, err := client.Snapshot()
if err != nil { return err }
next, changes, err := client.Changes(cursor, 256)
```

### Node.js

```js
import { Client } from "./node/rivet.mjs";

const client = await Client.connect(6380, "localhost");
try {
    const {cursor, values} = await client.snapshot();
    await client.call(3, "device", Buffer.from("online"));
    const {cursor: next, rows} = await client.changes(cursor, 256);
} finally {
    client.close();
}
```

### Java

Place `java/io/hpcl/rivet/Client.java` in the application's source tree.

```java
try (Client client = Client.connect("localhost", 6380, 5000)) {
    Client.Snapshot snapshot = client.snapshot();
    Client.Batch batch = client.changes(snapshot.cursor(), 256);
}
```

### TLS and verification

Use a verified TLS socket with `Client(socket)` in Python, `Open(conn)` in Go, `Client.open(socket)` in Node.js or `new Client(socket)` in Java. Complete server identity verification using the configured server name and CA. Supply a client identity on that socket when the server requires mTLS.

Run `python tests/verify_bindings.py --server path/to/rivet-server` from the repository with Python, Go, Node.js and a JDK available on PATH. It starts an isolated server and checks binary keys, cross-language writes, snapshots and revision gaps. The embedded [C API](../LIBRARY.md#embedded-c-library) runs in the calling process.


RVT/1 also accepts a named command frame. Use opcode zero and supply the command name as the first length-prefixed argument. Python, Node.js and Java accept a string command name in `call`. Go offers `CallNamed`. Existing one-byte opcodes keep their original meanings.
