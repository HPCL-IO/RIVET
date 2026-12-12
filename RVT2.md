# RVT/2

RVT/2 carries typed, atomic requests for one RIVET database at a time. A client can read a key and its revision, then condition a later batch on that revision and the database epoch. Multiple requests can be in flight on one ordered connection. Each batch has its own commit boundary.

## Connection and framing

The client sends four bytes, `52 56 54 02` in hexadecimal, once at the start of the byte stream. The server starts its first response with a frame length. Every subsequent request and response begins with its own length. A stream may fragment a frame or carry several frames in one read.

All multibyte scalars use big-endian byte order. Signed integers use two's complement. The operands inside a DOT blob are little-endian binary32 values. A **blob** consists of a `u32` byte length followed by exactly that many bytes. Keys, values, usernames, passwords and epochs can contain arbitrary bytes. The fixed-width fields have no alignment padding or terminators.

The first four bytes of every frame encode its **total size**, including those four bytes and all other headers. The connection preface is separate. The maximum total size is 16,777,216 bytes. Both directions allow at most 4,096 items and 128 epoch bytes per frame. Unassigned tags, flags with reserved bits set, invalid field lengths, and trailing bytes are framing errors. Receivers must stop parsing the connection on a framing error.

## Requests

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 4 | Total size |
| 4 | 8 | Caller-supplied request ID |
| 12 | 2 | Unsigned database number |
| 14 | 1 | Command kind, 1 for AUTH, 2 for BATCH, 3 for CLUSTER_BATCH |
| 15 | 1 | Flags, zero |

An AUTH body contains a username blob followed by a password blob. Use the username `default` for the default account. Authentication and database access depend on the endpoint configuration. Successful authentication returns zero outcomes and an empty epoch. Credentials travel in the bytes of the connection. The synchronous TCP client supports use through an encrypted tunnel.

BATCH and CLUSTER_BATCH share the same body. It contains the epoch length (`u16`), item count (`u16`), raw epoch bytes and the items in their execution order. Every item starts with an operation tag (`u8`) and a revision flag (`u8`). Flag 0 omits the guard. Flag 1 adds an expected revision (`u64`) immediately after the flag. The key blob follows the optional guard. The operation determines the remaining fields.

| Tag | Operation | Fields after the key | Result |
| ---: | --- | --- | --- |
| 1 | GET | None | Bytes or Missing |
| 2 | PUT | Value blob | Written |
| 3 | DELETE | None | Deleted or Missing |
| 4 | ADD | Signed `i64` delta | Integer |
| 5 | DOT | Vector blob | Float or Missing |

An AUTH frame uses `24 + username.len + password.len` bytes. A BATCH frame uses `20 + epoch.len` bytes before its items. Each item adds `6 + key.len` bytes, another 8 if a revision guard is present, and its operation fields. PUT and DOT add `4 + blob.len`. ADD adds 8.

For example, this complete connection prefix and request query the epoch of database 7 using request ID 1.

```text
52 56 54 02
00 00 00 14  00 00 00 00 00 00 00 01  00 07  02 00  00 00 00 00
```

## Atomic execution

An empty batch returns the database epoch and zero outcomes. The epoch is an opaque identifier for the database's revision history. An empty request epoch skips the epoch check. A nonempty request epoch must equal the current one, including on empty batches. An epoch mismatch returns a global Conflict. An item with an expected revision requires a nonempty request epoch. Supplying a guard without an epoch returns Invalid at that item.

Within a batch, a guard and each operation see the effects of preceding items on the same key. A missing key compares equal to revision zero. Live revisions are positive. A successful mutation advances the database revision. Deleting a live key returns the deletion revision. A subsequent read of the absent key returns Missing with revision zero. Any item failure rejects the entire batch. The kernel also checks the encoded response size before publishing writes.

PUT replaces the value and clears any prior expiry. ADD reads an existing canonical signed decimal integer or takes zero for an absent key. ADD stores the canonical decimal bytes and preserves an existing expiry. Invalid decimal data yields WrongType. A signed 64-bit arithmetic overflow yields Overflow.

DOT reads two nonempty, equal-length arrays of finite IEEE 754 binary32 values, one from the stored bytes and one from the request. A present key with invalid vector dimensions or nonfinite data yields Invalid. DOT on a missing key returns Missing. A successful DOT returns a finite binary64 result and the revision that was read.

## Coordinated batches

The full server in [local cluster mode](SERVER.md#local-worker-cluster) supports two scopes in database zero.

* **BATCH** runs on the connected shard. Its keys must share a slot accepted by that shard. Each mutation receives a local revision. The request uses the shard epoch.
* **CLUSTER_BATCH** runs through any participant. It accepts arbitrary keys on different shards and uses the cluster epoch. Each effective write in one decision returns the same new revision. Reads observe the latest preceding write, including writes to the same key. An earlier read still carries the previous revision. An empty request returns the cluster epoch. Use the epoch and key revisions from this scope when guarding coordinated writes. These also match the cluster change feed.

The server can execute a small resident GET batch directly on the connection task. This path accepts up to 64 reads with keys of at most 256 bytes across at most 16 local participants. It requires immediate access to every participant, no pending journal changes, no configured storage tier and no possible expiry in the target databases. Other requests use a worker. Both paths use the same permission checks, migration guards and revision validation.

The coordinator locks the local participants in a fixed order. It resolves only the requested keys, checks access on each participant and validates the kernel's write plan. A successful write includes a synchronized decision, shard journals and a single cluster feed batch. A conflicting guard, invalid operation or failed memory admission publishes none of the proposed writes. An interrupted commit may be completed by recovery. Check current revisions before retrying non-idempotent writes after a dropped connection or an Unavailable response. The latter can occur after the decision has reached disk. Every participant must be available, even for a coordinated read of one key.

A key undergoing migration returns Unavailable. Retry after migration. A nonzero database returns Invalid. Standalone servers and unclustered full servers return Unsupported for kind 3. Older servers may close the connection on an unrecognized kind. Use the Rust client's `cluster_batch(epoch, items)` for multiple keys or `rivet-cli --rvt2 --cluster` for a single operation.

## Responses

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 4 | Total size |
| 4 | 8 | Request ID, echoed verbatim |
| 12 | 1 | Kind, 0 for success and 1 for failure |
| 13 | 1 | Flags, zero |
| 14 | 2 | Epoch length |
| 16 | Variable | Raw epoch bytes |

A successful response continues with an outcome count (`u16`) and one outcome per item in request order. Each outcome starts with a revision (`u64`) and a value tag (`u8`).

| Tag | Value | Additional data | Outcome bytes |
| ---: | --- | --- | ---: |
| 0 | Missing | None | 9 |
| 1 | Bytes | Blob | 13 + blob length |
| 2 | Written | None | 9 |
| 3 | Deleted | None | 9 |
| 4 | Integer | Signed `i64` | 17 |
| 5 | Float | IEEE 754 binary64, finite | 17 |

The total success size is `18 + epoch.len + sum(outcome sizes)`. A failed response continues with an item index (`u32`) and a fault code (`u8`). Failure size is `21 + epoch.len`. Indexes start at zero. The value `0xffffffff` denotes a request-wide failure. The epoch can be empty for failures that occur before the database is accessed.

| Code | Fault | Code | Fault |
| ---: | --- | ---: | --- |
| 1 | Invalid | 7 | ReadOnly |
| 2 | TooLarge | 8 | Capacity |
| 3 | Conflict | 9 | Unavailable |
| 4 | WrongType | 10 | Auth |
| 5 | Overflow | 11 | Unsupported |
| 6 | Denied | | |

The server replies in request order. An ID correlates a reply with its request and can be reused after the response has arrived. A new connection starts a new stream. A disconnect before a response arrives leaves the execution status of that request unknown. Repeating the same ID does not deduplicate a write.

## Rust API

Enable the `rvt2` Cargo feature. `Client::connect` opens a blocking TCP connection and sends the preface. `Client::from_stream` accepts a configured blocking `TcpStream`, including socket timeouts. The response's `result` carries service failures. The outer `io::Result` reports local framing and transport errors.

```rust
use bytes::Bytes;
use rivet_kv::rvt2::{Client, Item, Operation};

fn increment(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut client = Client::connect(address)?;
    let read = client.get(0, "counter")?;
    let revision = read.result?[0].revision;
    let batch = vec![
        Item::new("counter", Operation::Add(1)).at(revision),
        Item::new("last-event", Operation::Put(Bytes::from_static(b"increment"))),
    ];
    let outcomes = client.batch(0, read.epoch, batch)?.result?;
    println!("{:?}", outcomes[0].value);
    Ok(())
}
```

`Client::request` accepts a caller-assigned ID. `Client::pipeline` validates all request sizes before sending and reads responses in order while the writer sends further frames. A service failure occupies its own position in the results. A transport or response-integrity error closes the client connection. The method returns all responses together, so callers can bound memory by choosing how many requests to include.

`encode_request` appends one frame to a vector. `frame_meta` reads the total size and database from a fixed request header before the body arrives. `decode` and `decode_response` accept a `BytesMut`, preserve a valid partial frame, and consume one complete frame at a time. Nonempty binary fields share the decoded frame's backing memory. `write_response` borrows large values for scatter/gather writes, supports short writes and scalar transports, and leaves flushing to the caller. After cancelling an in-progress write, close the stream because a frame prefix may already have been sent.
