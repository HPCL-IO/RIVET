# RIVET server 0.2.0

One Rust process serves Redis clients on port 6379 and native RVT/1 clients on port 6380. Both listeners share the same binary keyspace, transactions, TTLs, subscriptions and revision ring, so a value written through one protocol is immediately visible through the other. The embedded Rust API remains available for same-process access and optional Linux ring notifications. The HTTP adapter, `rivet-http`, is a separate executable with its own embedded table.

## Start

Unpack the Windows x64 or Linux x86-64 distribution. Run the server in one terminal and the client in another. Both ports default to loopback, and any stock Redis client can use the first port right away.

~~~sh
./rivet-server
./rivet-cli SET device:42 session-a
redis-cli -p 6379 GET device:42
~~~

On PowerShell use `.\rivet-server.exe` and `.\rivet-cli.exe`. Build from source with `cargo build --locked --release --features server,client --bins`. The Windows distribution links the C runtime statically, so it runs without extra redistributables. The Linux release also enables the embedded `uring` feature. Each download has a SHA-256 entry in the release checksums.

| Setting | Default | Meaning |
|---|---|---|
| RIVET_REDIS_BIND | 127.0.0.1:6379 | RESP2/3 socket address |
| RIVET_NATIVE_BIND | 127.0.0.1:6380 | RVT/1 socket address |
| RIVET_PASSWORD_FILE | unset | Path to a shared password file. Trailing line breaks are removed. Takes precedence over RIVET_PASSWORD. |
| RIVET_PASSWORD | unset | Shared default-user password, also supported by the native CLI |
| RIVET_ACL_FILE | unset | Existing Redis-style user rules file. It supplies the default and named accounts when configured. |
| RIVET_AUDIT_LOG | unset | Append-only JSON Lines file for administrator requests and permission denials on those operations. |
| RIVET_RING_CAPACITY | 4096 | Retained mutations per logical database |
| RIVET_MAX_CLIENTS | 4096 | Concurrent connections across both ports |
| RIVET_SNAPSHOT | unset | File for data, types and absolute TTLs. Its parent directory must exist and be writable. |
| RIVET_SNAPSHOT_SECONDS | 60 | Snapshot interval when configured |
| RIVET_TLS_CERT | unset | PEM server certificate followed by its intermediates |
| RIVET_TLS_KEY | unset | PEM private key matching the server certificate |
| RIVET_TLS_CLIENT_CA | unset | PEM trust anchors for mandatory client certificate authentication |

To serve other machines, bind the listeners to a private interface and set a password. Enable TLS for encrypted connections across the network.

### Users, permissions and auditing

Use `AUTH username password` or `HELLO 3 AUTH username password` to authenticate. The default user takes its password from `RIVET_PASSWORD_FILE` or `RIVET_PASSWORD` unless an ACL file supplies its rules. Public listeners require a protected or disabled default user at startup.

An ACL file begins each user declaration with `user <username>`. Put a SHA-256 password digest after `#`. For example, the following declaration grants the inventory account read access to matching keys and publish access to matching channels. Replace `<sha256>` with its 64 hexadecimal digits.

~~~text
user inventory on #<sha256> +get +mget +ping +publish ~stock:* &updates:*
~~~

Include a `default` account in the file. Apply live changes with `ACL SETUSER` and persist them with `ACL SAVE`. `ACL LOAD` validates the entire file before activating it. `ACL LIST` and `ACL GETUSER` show password digests. Use `ACL USERS`, `ACL WHOAMI`, `ACL GENPASS`, `ACL CAT`, `ACL DRYRUN` and `ACL DELUSER` to inspect and manage users.

Command rules accept categories such as `+@read`, explicit commands, and subcommands such as `+client|id`. Prefix a key pattern with `%R~` or `%W~` for read or write access. Each parenthesized selector can specify an independent combination of commands, keys and channels. Pattern subscriptions require an explicitly permitted pattern or `&*`. Whole-database scans and change feeds require access to the whole keyspace. Transactions recheck queued commands before execution. Scripts and function callbacks use the caller's permissions for each data command.

`ACL LOG` retains the 128 latest permission denials and authentication failures. `ACL LOG RESET` clears them. `RIVET_AUDIT_LOG` records admission decisions for administrator requests with a timestamp, user, client address, client ID and command name. The recorded fields omit arguments and credentials. A log write failure rejects the administrator request.

### TLS and client certificates

Set `RIVET_TLS_CERT` and `RIVET_TLS_KEY` together to enable TLS on both ports. Clients verify the server name against its certificate. To require every client to present a certificate, set `RIVET_TLS_CLIENT_CA` to its issuing CA bundle. The shared password still applies when configured.

~~~sh
RIVET_TLS_CERT=server-chain.pem RIVET_TLS_KEY=server-key.pem \
  RIVET_TLS_CLIENT_CA=client-ca.pem ./rivet-server
redis-cli --tls --cacert server-ca.pem --cert client-chain.pem --key client-key.pem -h localhost PING
./rivet-cli --addr localhost:6380 --tls-ca server-ca.pem \
  --tls-cert client-chain.pem --tls-key client-key.pem PING
~~~

For server authentication alone, omit the client CA on the server and the client certificate and key on the clients. The native CLI verifies the host from `--addr`. Use `--tls-name` to supply the certificate's DNS name when connecting by address. Rust clients can call `NativeClient::connect_tls` with a server name, a CA bundle path and an optional `tls::Identity`.

To rotate certificates or trust anchors, replace the PEM files at the configured paths. The server checks the files every second and applies the replacement to new handshakes on both ports. An unreadable file, malformed PEM or mismatched key leaves the previous configuration active and logs the error. Existing TLS sessions continue until they disconnect. For a CA rollover, install a bundle containing both issuing CAs, rotate the clients, then remove the old CA.

### Podman Quadlet

The release includes a Linux amd64 OCI image with the two static executables. For a rootless instance, run from a directory containing the OCI archive and the two files from `deploy/`:

~~~sh
podman load -i rivet-0.2.0-linux-amd64.oci.tar
mkdir -p ~/.config/containers/systemd
cp rivet.container rivet-data.volume ~/.config/containers/systemd/
systemctl --user daemon-reload
systemctl --user start rivet.service
podman exec systemd-rivet /usr/bin/rivet-cli PING
~~~

The container is hardened out of the box: it runs read-only as UID 65532 with all capabilities dropped and `NoNewPrivileges`. The named volume holds the snapshot and its lock, so data survives container restarts. The unit uses host networking and the default loopback listeners; set addresses and credentials per host to expose a port beyond it. The image was tested with Podman 5.7.0, including recovery of a key from the named volume after stop and start, and the Quadlet 5.4.2 generator produced both user systemd services from the supplied files. The unit format is described in the [Podman Quadlet manual](https://docs.podman.io/en/latest/markdown/podman-systemd.unit.5.html).

## Redis compatibility

RESP2 and RESP3 support binary bulk arguments, pipelined requests, typed replies, connection authentication, HELLO negotiation and 16 logical databases. Both protocol adapters execute the same operations. `COMMAND INFO <name>` reports the available commands.

| Area | Commands |
|---|---|
| Strings and keys | GET, SET, SETNX, SETEX, PSETEX, GETDEL, GETEX, GETSET, MGET, MSET, MSETNX, APPEND, STRLEN, INCR, DECR, INCRBY, DECRBY, DEL, UNLINK, EXISTS, TYPE |
| Expiration | EXPIRE, PEXPIRE, EXPIREAT, PEXPIREAT, EXPIRETIME, PEXPIRETIME, TTL, PTTL, PERSIST. SET supports NX, XX, GET, KEEPTTL, EX, PX, EXAT and PXAT. |
| Hashes and sets | HSET, HMSET, HSETNX, HGET, HMGET, HGETALL, HDEL, HKEYS, HVALS, HLEN, HEXISTS, HINCRBY, SADD, SREM, SMEMBERS, SISMEMBER, SCARD |
| Hash field expiration | HEXPIRE, HPEXPIRE, HEXPIREAT, HPEXPIREAT, HTTL, HPTTL, HEXPIRETIME, HPEXPIRETIME, HPERSIST, HGETEX, HSETEX, HGETDEL |
| JSON | JSON.GET, SET, MGET, MSET, MERGE, DEL, FORGET, CLEAR, TYPE, RESP, STRLEN, STRAPPEND, TOGGLE, NUMINCRBY, NUMMULTBY, NUMPOWBY, OBJKEYS, OBJLEN, ARRAPPEND, ARRINSERT, ARRINDEX, ARRLEN, ARRPOP, ARRTRIM, DEBUG. Each command takes the JSON. prefix. |
| String ranges and arithmetic | GETRANGE, SETRANGE, LCS, INCRBYFLOAT, HINCRBYFLOAT, HSTRLEN |
| Set operations | SMOVE, SMISMEMBER, SINTER, SUNION, SDIFF, SINTERSTORE, SUNIONSTORE, SDIFFSTORE, SINTERCARD |
| Key operations | RENAME, RENAMENX, COPY with DB and REPLACE |
| Bitmaps | SETBIT, GETBIT, BITCOUNT, BITPOS, BITOP, BITFIELD, BITFIELD_RO |
| HyperLogLog | PFADD, PFCOUNT, PFMERGE. Sparse and dense values can be transferred as Redis binary strings. |
| Geospatial | GEOADD, GEOPOS, GEOHASH, GEODIST, GEOSEARCH, GEOSEARCHSTORE, GEORADIUS, GEORADIUSBYMEMBER and their read-only variants |
| Lists | LPUSH, RPUSH, LPUSHX, RPUSHX, LPOP, RPOP, LRANGE, LLEN, LINDEX, LSET, LTRIM, LREM, LINSERT, LPOS, LMOVE, RPOPLPUSH, LMPOP, BLPOP, BRPOP, BLMOVE, BRPOPLPUSH, BLMPOP |
| Sorted sets | ZADD, ZINCRBY, ZSCORE, ZMSCORE, ZCARD, ZRANK, ZREVRANK, ZRANGE, ZREVRANGE, ZRANGEBYSCORE, ZREVRANGEBYSCORE, ZRANGEBYLEX, ZREVRANGEBYLEX, ZRANGESTORE, ZCOUNT, ZLEXCOUNT, ZREM, ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZREMRANGEBYLEX, ZPOPMIN, ZPOPMAX, BZPOPMIN, BZPOPMAX, ZMPOP, BZMPOP, ZUNION, ZINTER, ZDIFF, ZUNIONSTORE, ZINTERSTORE, ZDIFFSTORE, ZINTERCARD, ZSCAN, ZRANDMEMBER |
| Streams | XADD, XLEN, XRANGE, XREVRANGE, XDEL, XTRIM, XSETID, XREAD, XREADGROUP, XGROUP, XINFO, XACK, XPENDING, XCLAIM, XAUTOCLAIM, XACKDEL, XDELEX |
| Pub/Sub | PUBLISH, SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE, PUBSUB NUMSUB / NUMPAT / CHANNELS |
| Transactions and scripts | WATCH, UNWATCH, MULTI, EXEC, DISCARD, EVAL, EVALSHA, SCRIPT LOAD / EXISTS / FLUSH / KILL, EVAL_RO, EVALSHA_RO |
| Function libraries | FUNCTION LOAD / LIST / STATS / DELETE / FLUSH / DUMP / RESTORE / KILL, FCALL, FCALL_RO |
| Discovery and administration | SCAN, HSCAN, SSCAN, KEYS, DBSIZE, SELECT, FLUSHDB, FLUSHALL, SAVE, LASTSAVE, TIME, INFO, PING, ECHO, QUIT, HELLO, AUTH, CLIENT ID / SETNAME / GETNAME / SETINFO / KILL / PAUSE / UNPAUSE, COMMAND / COUNT / INFO |
| Diagnostics | CONFIG GET / SET / RESETSTAT / REWRITE, SLOWLOG LEN / GET / RESET, LATENCY LATEST / HISTORY / RESET, MONITOR |

Strings, hash fields, set members, Pub/Sub payloads and keys are binary-safe. SCAN-family commands accept MATCH and COUNT and complete in a single call. Lua 5.1 scripts can call the supported data operations and use KEYS and ARGV. Every execution runs with a 16 MiB heap and a 100 ms deadline, so a runaway script cannot stall the server. Script error semantics match Redis: writes performed before a runtime error are kept.

RIVET works as a standalone Redis for LiveKit: two LiveKit nodes sharing one RIVET register independently, and rooms created on one node can be listed and deleted through the other.

XREAD can wake multiple readers for the same stream entry. XREADGROUP assigns new entries to one consumer per group and tracks the delivery time and delivery count until acknowledgment. A consumer can claim work from another consumer after the configured idle time. MAXLEN and MINID trimming support exact thresholds or approximate removal in groups of 100 entries. Stream reads return key/entry pairs in RESP2 and a map in RESP3 and RVT/1. Snapshots preserve entries, group cursors, pending deliveries, and consumer timestamps.

GEO stores each location as a sorted-set score. Radius and box searches scan the set and can return distances, coordinates or scores. BITFIELD supports signed and unsigned fields, scaled offsets and WRAP, SAT and FAIL overflow handling. Bitmap writes and SETRANGE can grow a value to 16 MiB. LCS permits up to 16,777,216 cells in its comparison table.

Set `RIVET_CONFIG` to a dedicated configuration file to persist runtime settings. `CONFIG SET` updates `slowlog-log-slower-than` in microseconds, `slowlog-max-len` in entries, and `latency-monitor-threshold` in milliseconds. `CONFIG REWRITE` saves the settings for the next startup. `CLIENT KILL` accepts a client address or ID, ADDR and SKIPME filters. `CLIENT PAUSE` takes a timeout in milliseconds and an optional ALL or WRITE mode.

### Lua functions

`FUNCTION LOAD` accepts Lua source beginning with `#!lua name=<library>`. Register a callback with `redis.register_function`. It receives the keys and remaining arguments as two arrays. Functions can run in any of the 16 logical databases. Library names are case-sensitive and function names are case-insensitive.

~~~lua
#!lua name=inventory
redis.register_function{
  function_name='available',
  flags={'no-writes'},
  callback=function(keys, args)
    return redis.call('GET', keys[1])
  end
}
~~~

Call this function with `FCALL_RO available 1 inventory:42`. Both `FCALL` and `FCALL_RO` enforce the registered `no-writes` flag. `EVAL_RO` and `EVALSHA_RO` enforce the same restriction on scripts. An EVAL script that declares a shebang must include `flags=no-writes` for read-only execution.

Snapshots and the effect journal keep the registered library sources. Startup runs each registration again. Store durable application state in database keys. `FUNCTION LOAD REPLACE` and `FUNCTION RESTORE` validate their entire input before replacing any library. Two-way library exchange was tested with Redis 8.0.4 and 8.10.5. The catalog accepts 128 libraries and 8 MiB of source in total.

Inspect a running call with `FUNCTION STATS` on a second established connection. Use `SCRIPT KILL` for EVAL or `FUNCTION KILL` for FCALL before its first write. A call that has already issued a write returns `UNKILLABLE` to the control connection and keeps its original deadline. `redis.set_repl` controls effect propagation per call. The AOF flag includes the effect in the journal. A full snapshot captures the live database.

### Persistence and Pub/Sub

Set `RIVET_JOURNAL` to an append-only file for crash recovery. A new journal takes its initial state from the configured snapshot or starts empty. Once the journal exists, startup recovers from its last complete frame. Each frame records the resulting values, deletions and absolute expiry times of all keys touched by a command, including its transaction, script and any consumers it wakes. Background expirations also enter the journal. Startup discards an incomplete trailing frame and refuses a frame with a bad checksum.

| `RIVET_FSYNC` | Write acknowledgement |
|---|---|
| `always` | The server syncs the journal before replying. |
| `everysec` (default) | The server appends before replying and syncs pending writes about once a second. |
| `no` | The server appends before replying. The operating system schedules writeback. |

`WAITAOF 1 0 0` explicitly syncs previous local writes. The response reports the local and replica counts. Replica acknowledgements are zero on a standalone instance. A positive replica target waits for the timeout, with zero milliseconds meaning an indefinite wait. Inside a transaction the command returns the current acknowledgement counts immediately. Graceful shutdown syncs the journal in every mode. Select a fast local disk because journal writes and syncs run under the engine lock.

`INFO persistence` reports `rivet_journal_revision` and `rivet_journal_synced_revision`. Journal revisions are global across all logical databases and advance once per committed batch. Revision zero is the initial state. Journal history is retained until the operator archives it. Record the revision at a recovery point and use the offline command on a stopped instance or a consistent copy:

```sh
rivet-server --recover-journal data.rvlog 42 recovered.rvt
```

The command creates a new snapshot and refuses to replace an existing file. It preserves absolute TTLs from the recovery point. To run the recovered state, start the server with `RIVET_SNAPSHOT` pointing to that file and a fresh journal path.

#### Storage encryption

Set `RIVET_STORAGE_KEY_FILE` to a file containing exactly 32 cryptographically random bytes. Give the service account read access and retain a separate protected copy for recovery. With this setting, RIVET streams snapshots and journal frames through XChaCha20-Poly1305 using the RustCrypto STREAM construction. File headers, sizes and journal frame boundaries remain visible on disk. Values, keys and expiry times are encrypted. S3 backups preserve these encrypted bytes. An incorrect key or a mismatch between the configured key and file format prevents startup.

With the source stopped and `RIVET_STORAGE_KEY_FILE` set, use `rivet-server --encrypt-snapshot old.rvt new.rvt` to migrate an existing plaintext snapshot to a new file. For a plaintext journal, first export its chosen revision with the key variable unset. Start from the converted snapshot with a fresh journal path. Encrypted journal recovery uses the same key file and produces an encrypted snapshot.

#### Incremental S3 backup

Install `boto3` and `redis` for `tools/backup.py`. Set `RIVET_BACKUP_URL` to the source Redis connection URL and configure the AWS credential chain for the backup bucket. Use `--endpoint` for an S3-compatible service. The source server must have journaling enabled.

```sh
python tools/backup.py --repository s3://rivet-backups/production push
python tools/backup.py --repository s3://rivet-backups/production push --base <manifest-id>
python tools/backup.py --repository s3://rivet-backups/production restore <manifest-id> restored.rvlog
```

Each backup records a complete committed prefix through `RVBACKUP` while the server continues accepting writes. The tool uploads missing SHA-256-addressed 4 MiB blocks, then publishes the manifest and prints its ID and journal revision. A previous manifest from the same server process also avoids rereading complete blocks over the database connection. Restores validate the manifest and every block before publishing a new local file. Start the server with `RIVET_JOURNAL` pointing to the restored journal.

SAVE, BGSAVE and periodic saves capture shared roots for the key and deadline indexes of all databases. A background writer serializes that point in time, syncs the temporary file to disk and atomically replaces the previous snapshot. Clients can continue reading and writing during serialization and disk I/O. BGSAVE returns once the writer starts. SAVE waits for the new file to be published. One writer runs at a time. INFO PERSISTENCE reports its progress and last result. Graceful shutdown waits for the writer and saves the final state. An exclusive lock keeps two servers from sharing one snapshot file. On start, the server restores values, types and absolute TTLs. A shorter `RIVET_SNAPSHOT_SECONDS` keeps the snapshot closer to live state.

Pub/Sub follows Redis delivery semantics. Every subscriber has a bounded delivery queue, so publishers stay fast: a subscriber that cannot keep up is disconnected instead of slowing everyone else, and can reconnect.

## RVT/1 and Rust

Enable the lightweight `client` feature for the Rust TCP client. Writes sent through a Redis client are visible here and vice versa.

~~~rust
use rivet_kv::{client::NativeClient, protocol::{Op, Reply}};

fn main() -> std::io::Result<()> {
    let mut worker = NativeClient::connect("127.0.0.1:6380")?;
    let replies = worker.pipeline(&[
        (Op::Set, &[b"device:42", b"session-a"]),
        (Op::Get, &[b"device:42"]),
    ])?;
    assert_eq!(replies[1], Reply::Bulk("session-a".into()));
    Ok(())
}
~~~

Use a dedicated connection for Pub/Sub. Send SUBSCRIBE and receive one push acknowledgment per channel before reading deliveries. Use `set_timeout` to set socket deadlines. After an I/O or framing error, open a new connection.

RVT/1 opens with four bytes `52 56 54 01`. Each request contains a one-byte opcode, a big-endian u16 argument count and a big-endian u32 length followed by bytes for each argument. PING, GET and SET have opcodes 1, 2 and 3. The append-only [opcode table](src/server/wire.rs) specifies the rest. One frame carries up to 16 MiB and 4,096 arguments. Requests pipeline without per-request acknowledgment, and replies keep request order on a command connection. The first byte of a reply selects its format:

| Tag | Body |
|---|---|
| 0 | Null |
| 1, 2, 4 | Status text, error text or binary value, prefixed by u32 byte length |
| 3 | Signed big-endian i64 |
| 5, 7, 8 | Array, set or push, with a u32 element count and recursively encoded items |
| 6 | Map, with a u32 pair count followed by key/value replies |

For a consistent view and subsequent changes, call RVSNAPSHOT once. It returns `[epoch, revision, values]`. RVREV returns `[epoch, revision]` without copying the database. RVCHANGES accepts `epoch revision limit` and returns ordered `[revision, key, value]` rows. A null value marks deletion. Advance to the last revision consumed. On LAGGED, acquire a fresh snapshot. Epochs distinguish server restarts and logical databases. Cursors describe data values. Use PTTL or PEXPIRETIME when an application also needs the expiration deadline.

Python, Go, Node.js and Java clients provide snapshot and change-feed calls on the native port. Their APIs, binary types and connection examples are in [Language bindings](bindings/README.md).

### Element revisions

`RVELEMSNAPSHOT key` returns `[epoch, database_revision, type, elements]` in one read. Each element is `[name, last_changed_revision, value, field_expiry_ms]`. Hashes use field names. Sets and sorted sets use members, with a value of 1 or the score. Lists use zero-based decimal positions, so moving a value to another position can change both revisions. Streams use full entry IDs and preserve the ordered field/value pairs. Hash field deadline changes advance an element revision. Rewriting the same value and deadline keeps the existing revision.

`RVELEMREV key name` returns the last change revision of a live element, or null for a missing element. `RVELEMCHANGES key epoch revision limit` returns `[next_revision, batches]`. Each batch contains `[revision, type_after, changes]` and each change contains `[name, value, field_expiry_ms]`. A deletion has a null value and -2 expiry. Persistent values use -1. The limit counts whole revisions, from 1 through 4096. Advance to the returned cursor even when the batch list is empty. A LAGGED error requires a fresh element snapshot. Live element revisions remain available after history rolls over. A server restart starts a new epoch.

## Migrate from Redis

JSON documents support legacy paths beginning with a dot and JSONPath expressions beginning with a dollar sign. Use field selectors, quoted member names, array indexes, positive-step slices, unions, wildcards, recursive descent and filters. JSON.MSET validates all documents before applying its updates. DEBUG MEMORY estimates the space occupied by the selected JSON values. Element snapshots expose top-level object properties or array positions.

RedisJSON documents can be transferred live or through object dumps. The RDB reader accepts the RedisJSON version 3 textual representation and version 4 CBOR, including typed numeric arrays. The writer emits version 3 JSON module objects.

### Bloom filters

`BF.RESERVE` and `BF.INSERT` configure the false-positive rate, capacity and expansion factor. `BF.ADD`, `BF.MADD`, `BF.EXISTS`, `BF.MEXISTS`, `BF.CARD` and `BF.INFO` work on scalable or fixed filters. The server uses 64-bit Murmur double hashing and a persistent bit vector. Redis module version 4 object dumps and incremental `BF.SCANDUMP`/`BF.LOADCHUNK` transfers preserve the bits and per-filter counts. Native snapshots, the journal and live migration support these filters.

### Cuckoo filters

`CF.RESERVE` configures bucket size, relocation attempts and expansion. `CF.ADD`, `CF.ADDNX`, `CF.INSERT` and `CF.INSERTNX` store fingerprints. `CF.EXISTS`, `CF.MEXISTS` and `CF.COUNT` query membership and multiplicity. `CF.DEL` removes one occurrence. `CF.COMPACT` relocates occupied slots into earlier filters. `CF.INFO`, `CF.SCANDUMP` and `CF.LOADCHUNK` expose filter statistics and portable bucket contents. Native snapshots, Redis module version 4 RDB objects and live migration preserve the full filter.

### Top-k sketches

`TOPK.RESERVE` configures the heap size and HeavyKeeper matrix dimensions and decay. `TOPK.ADD` and `TOPK.INCRBY` return evicted items. `TOPK.QUERY`, `TOPK.COUNT`, `TOPK.LIST` and `TOPK.INFO` expose membership, frequency estimates and sketch settings. Redis module version 0 dumps and live migration preserve the heap and matrix. Collision decay uses a local random stream, so separately updated sketches can diverge.

### Count-min sketches

`CMS.INITBYDIM` and `CMS.INITBYPROB` create count-min sketches. `CMS.INCRBY` and `CMS.QUERY` update and read estimates. `CMS.MERGE` combines equal-sized sketches using signed weights and checks all cells before publishing the result. Redis Count-min module version 0 dumps and live migration preserve the full counter matrix.

### T-digests

`TDIGEST.CREATE`, `TDIGEST.ADD`, `TDIGEST.RESET` and `TDIGEST.MERGE` manage weighted centroids with configurable compression. `TDIGEST.QUANTILE`, `TDIGEST.CDF`, `TDIGEST.RANK`, `TDIGEST.REVRANK`, `TDIGEST.BYRANK`, `TDIGEST.BYREVRANK` and `TDIGEST.TRIMMED_MEAN` query the distribution. `TDIGEST.MIN`, `TDIGEST.MAX` and `TDIGEST.INFO` return extrema and compression statistics. Native snapshots preserve buffered samples. Redis module version 0 dumps and live migration transfer the compacted centroids and weights.

### Time series

Use `TS.ADD`, `TS.MADD`, `TS.INCRBY` and `TS.DECRBY` to record timestamped samples. `TS.CREATE` and `TS.ALTER` configure labels, retention, duplicate policy and thresholds for ignoring nearly equal consecutive samples. `TS.CREATERULE` aggregates completed time buckets into a destination series. `LATEST` includes the open bucket. `TS.QUERYINDEX`, `TS.MGET`, `TS.MRANGE` and `TS.MREVRANGE` select series through indexed label predicates. Multi-range queries support grouping and reducers. Element revisions use decimal millisecond timestamps.

The live index is an ordered persistent tree. Native snapshots and journals retain labels, rule links and pending samples. `TS.INFO` reports logical chunk partitions and serialized memory size. Redis object transfer supports raw chunks and Gorilla delta-of-delta and XOR compression in module encodings 8 and 9. Object dumps omit rule links according to Redis DUMP semantics. Whole-database RDB conversion and live migration require standalone time series; use the native snapshot to preserve linked series.

### Vector sets

`VADD` accepts little-endian FP32 blobs and component lists, optional Hadamard projection and FP32, int8 or binary quantization. `VSIM` supports element and vector queries, the HNSW exploration factor, exact search, attribute expressions, distance cutoffs, scores and attributes. The graph and lexicographic member index use persistent collections. `VCARD`, `VDIM`, `VINFO`, `VEMB`, `VLINKS`, `VGETATTR`, `VSETATTR`, `VISMEMBER`, `VRANDMEMBER`, `VRANGE` and `VREM` expose graph and member operations. Vector operations execute on the database owner. Native recovery, Redis vector module dumps and live migration preserve quantized bytes, projection weights, attributes and graph edges.

### RDB files and serialized values

Use the offline file converters to transfer a Redis dump or a RIVET snapshot. Both commands publish the destination atomically and require a new output path.

```sh
rivet-server --import-rdb dump.rdb imported.rvt
rivet-server --export-rdb imported.rvt exported.rdb
```

The reader accepts RDB versions 5 through 15 for strings, lists, sets, hashes and sorted sets, including integer and LZF string encodings, intset, zipmap, ziplist, listpack and both quicklist formats. It checks Redis CRC64 when present. The writer uses version 9 with ordinary collection encodings and binary floating-point scores. Both directions preserve binary values, database numbers and absolute key expiry times. Auxiliary information about the source and eviction history is ignored. An unsupported object or function library stops the conversion before publication.

`DUMP key` and `RESTORE key ttl payload [REPLACE] [ABSTTL]` use the same object encodings and a Redis-compatible version and checksum footer. A TTL of zero creates a persistent key. RESTORE validates the entire value before replacing an existing key. Encoded payloads must fit the protocol frame limit. The decoded-object budgets are 64 MiB for RESTORE and 256 MiB for files.

Use `tools/migrate.py` with Python and redis-py 8.2.0. It migrates strings, hashes, sets, lists, sorted sets and streams with their exact absolute expiration times, and works with Redis 7 or later. Choose a maintenance window, drain clients and stop writes for the duration of copying and verification. Synchronize host clocks.

The migration preserves absolute hash field expiration times when both endpoints support the Redis 7.4 field expiration commands. HSET clears the deadline of each field it overwrites. HSETEX with KEEPTTL and numeric increments retain the field deadline. The server expires fields on access and in the background. Removing the final field deletes the key.

The migration reconstructs each stream under a temporary key and checks its entries, group cursors, consumer membership, pending ownership, delivery counts and timestamps before renaming it into place. It preserves pending references to deleted entries. Consumer activity clocks start at the migration time. Migration rejects streams containing producer deduplication records or unowned pending messages during inventory.

1. Start a fresh RIVET with a writable snapshot path. Keep the Redis instance available.
2. Set `RIVET_SOURCE_URL` and `RIVET_TARGET_URL` to the Redis endpoint and the RIVET RESP endpoint. Use environment variables for credentials.
3. Run `python tools/migrate.py --db 0` for each required database. It inventories source types, refuses conflicting destination values, copies missing keys transactionally and re-reads both databases to compare types, bytes and absolute TTLs. Re-running the copy resumes from matching keys.
4. Send SAVE to RIVET, point the clients' Redis address, password and database at RIVET, and restart the drained clients. For LiveKit, check that both nodes register and that a room created on one can be listed and deleted via the other.
5. Before allowing writes, roll back by restoring the previous address. After new writes, drain again and reverse-copy to a **fresh** Redis database, verify, then point clients at that database.

## Reproduce the checks

~~~sh
cargo test --locked --all-features
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo build --locked --release --features server,client --bins
python -m pip install redis==8.2.0
python tests/verify_network.py --server target/release/rivet-server --cli target/release/rivet-cli --livekit /path/to/livekit-server
python tests/verify_migration.py --server target/release/rivet-server --reference-port 16379
python tests/verify_sorted.py --server target/release/rivet-server --reference-port 16379
python tests/verify_streams.py --server target/release/rivet-server --reference-port 16379
python tests/verify_field_expiry.py --server target/release/rivet-server --reference-port 16379
python tests/verify_functions.py --server target/release/rivet-server --disposable-redis-port 16379
python tests/verify_elements.py --server target/release/rivet-server --cli target/release/rivet-cli
python tests/verify_acl.py --server target/release/rivet-server --disposable-redis-port 16379
python tests/verify_json.py --server target/release/rivet-server --cli target/release/rivet-cli --reference-port 16379
~~~

The migration test requires a **disposable** Redis 7+ on loopback, with empty databases 13 and 14. The network test runs two LiveKit nodes, a RIVET instance and clients on temporary local ports, and verifies the room lifecycle through both nodes.

## Revision guards and rollback

`RVGET key` returns the table epoch, the last revision of the key and its value in a single read. An absent key has revision zero. `RVVALIDATE epoch key revision [key revision ...]` returns one integer per pair. A one means that the cached value or cached absence still agrees with the server. An epoch change invalidates every pair.

`SET key value IFREV revision` writes on a revision match within the current epoch. Across reconnections, use `RVCAS epoch count key revision [key revision ...] command [arg ...]`. All guards refer to the selected database and are evaluated atomically with the data command. A failed guard returns a `STALE` error. A zero revision tests current absence, including after a create-and-delete cycle.

`RVLEASE lease-key milliseconds` creates an expiring lease and returns its epoch and fencing revision. An occupied lease returns null. Use a separate lease key and supply its token to `RVCAS` on **every** protected write or release. To fill a cache, guard both the lease token and the current revision of the cache key.

`MULTI ROLLBACK` queues data commands. If any command fails, `EXEC` restores all touched databases, key expirations and change cursors before replying with the failing command number. Standard `MULTI` retains Redis runtime-error behavior. Run `python tests/verify_transactions.py --server path/to/rivet-server` to exercise both rollback and concurrent revision guards.

The functions test replaces all libraries on its disposable reference server. It compares read-only calls and library interchange, then checks cancellation, snapshot restore and journal recovery against local RIVET processes.

## Benchmarks

Start a disposable password-free RIVET, then run `cargo run --locked --release --features client --example wire_bench -- 127.0.0.1:6379 127.0.0.1:6380`. It writes 1,024 benchmark keys on database 0. One TCP client alternates five runs per interface with pre-encoded requests, 64-byte payloads and response validation. It reports the median throughput and the median of the five p99 batch round-trip times at pipeline depths 1 and 64.

Release measurements on Windows x64, Intel Core i9-10900KF, loopback TCP, with snapshots and authentication disabled:

| Operation | Pipeline depth | RESP2 ops/s | RVT/1 ops/s | RESP2 p99 per batch | RVT/1 p99 per batch |
|---|---:|---:|---:|---:|---:|
| SET | 1 | 36,803 | 37,343 | 68.1 ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¾Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â¦ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â¦ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµs | 77.8 ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¾Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â¦ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â¦ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµs |
| GET | 1 | 36,922 | 37,819 | 63.3 ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¾Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â¦ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â¦ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµs | 59.8 ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¾Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â¦ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â¦ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµs |
| SET | 64 | 882,609 | 995,367 | 124.9 ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¾Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â¦ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â¦ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµs | 119.8 ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¾Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â¦ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â¦ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµs |
| GET | 64 | 1,209,547 | 1,396,497 | 106.6 ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¾Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â¦ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â¦ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµs | 101.2 ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¾Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€šÃ‚Â¦ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â‚¬Å¾Ã‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â¦ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã¢â‚¬Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã¢â‚¬Â¦Ãƒâ€šÃ‚Â¡ÃƒÆ’Ã†â€™Ãƒâ€ Ã¢â‚¬â„¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã‚Â¡ÃƒÆ’Ã†â€™ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Âµs |

Both listeners used the same RIVET release engine. Redis 7.2.11 served as the independent reference for compatibility and bidirectional migration.
### Standalone server comparison

On December 12, 2026, the same Redis 8.10.5 benchmark client measured the following median requests per second over three runs per operation. The test used the WSL2 Linux container host, one pinned server CPU and a separate pinned client CPU, 8 connections, a pipeline of 16, 100,000 requests per run, 1,024 prewarmed keys and 64-byte values. Each server ran separately on container loopback. Other workloads shared the host. This experiment covers in-memory GET and SET with persistence disabled.

| Server | SET/s | GET/s |
|---|---:|---:|
| RIVET `9da1aa1` | 305,810 | 442,478 |
| Redis 8.10.5 | 763,359 | 980,392 |
| Valkey 9.0.1 | 495,050 | 680,272 |
| Dragonfly 1.34.1 | 343,643 | 354,610 |

The [raw results](benches/results/resp-9da1aa1.json) include the image IDs, the server arguments, throughput and latency percentiles for every run. RIVET used Cargo's release profile and the server and client features. Valkey used the source tag 9.0.1 with libc allocation and `OPT=-O2`. Dragonfly used one proactor thread and epoll.

Run `python tools/compare_servers.py --rivet-image <image> --valkey-image <image> --out results.json` on a Linux Podman host or Podman machine. Each image needs `taskset` and its server executable on PATH. The harness binds CPU 0 and CPU 1 by default. Use `--server-cpus` and `--client-cpus` to choose available cores.
### Sharded and replayable subscriptions

`SSUBSCRIBE`, `SUNSUBSCRIBE` and `SPUBLISH` share a separate channel namespace. `PUBSUB SHARDCHANNELS` and `PUBSUB SHARDNUMSUB` report shard subscriptions on this node.

For replayable messages, publish using `XADD news * message payload` and read with `XREAD BLOCK 5000 STREAMS news last-delivered-id`. Each subscriber persists its last processed ID and can resume after disconnect or server restart. Enable the journal and select the fsync policy required by the publisher. Entries remain available until explicitly deleted or trimmed.

`RVSNAPSHOT MATCH pattern` returns a filtered snapshot and an atomic starting cursor. Poll with `RVCHANGES epoch cursor scan-limit MATCH pattern`. The reply contains the next cursor and the matching changes. Advance to that cursor even for an empty batch. After `LAGGED`, take a fresh filtered snapshot.


### Memory limits and key activity

Configure `maxmemory` in bytes and `maxmemory-policy` with CONFIG SET. A zero budget is unlimited. The budget covers live key bytes, serialized value size and a fixed 32-byte entry charge in the 16 user databases. The ring, connection buffers, runtime and allocator overhead account for additional process memory. `MEMORY USAGE key` and `INFO memory` use the same accounting.

Supported policies are `noeviction`, `allkeys-lru`, `allkeys-lfu`, `allkeys-random`, `volatile-lru`, `volatile-lfu`, `volatile-random` and `volatile-ttl`. The server ranks all eligible keys when it needs space. A command's changed keys are protected. An allocation that cannot fit returns OOM and restores its writes and candidate evictions. LFU uses unsampled reference counts for the running process. Activity counters restart with the process.

Use `OBJECT FREQ key`, `OBJECT IDLETIME key`, `OBJECT ENCODING key`, `RVHOTKEYS count` and `RVBIGKEYS count` to inspect key activity and size. The last two return key/value pairs in descending rank.
### Change-data capture

`tools/cdc.py` sends a consistent filtered snapshot followed by committed key revisions. It writes its cursor to SQLite only after the destination acknowledges the batch. Every event has a stable ID. A delivery repeated after a failure has the same ID. Consumers apply a snapshot between its begin and end records as a replacement of the selected key range. A gap stops the worker. Use `--resnapshot` to accept a new snapshot after retention loss or an epoch change. Each checkpoint belongs to one source, filter and destination.

Set `RIVET_CDC_TARGET` to the destination and run `python tools/cdc.py webhook --source cache-west --checkpoint west.sqlite --pattern 'cache:*'`. Use `--host`, `--port` and `--db` to select the RIVET source. Set `RIVET_CDC_PASSWORD` and pass `--user` for authentication. TLS connections accept `--tls`, `--ca`, `--cert` and `--key`. Run the worker under a service supervisor for automatic restart.

| Destination | Destination confirmation | Python dependency |
|---|---|---|
| webhook | HTTP 2xx. The request carries an Idempotency-Key header. An optional bearer token comes from RIVET_CDC_BEARER. | Standard library |
| postgres | The insertion into rivet_changes commits. A primary key deduplicates retried event IDs. | psycopg[binary] |
| kafka | All in-sync replicas acknowledge an idempotent producer. Events from the same source use the same partition key. Set --topic and optionally RIVET_CDC_KAFKA_CONFIG for client authentication. | confluent-kafka |
| nats | JetStream acknowledges each message with its event ID in Nats-Msg-Id. Create a stream covering --topic before starting. | nats-py |

Changes contain binary-safe post-images or deletion records. Resume depends on the source ring capacity and polling rate. With an independent durable sink, previously delivered events survive source-ring rollover. Run `python tests/verify_cdc.py --server <binary> --sink <destination>` to exercise each sink on loopback.
