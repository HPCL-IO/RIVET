# RIVET server 0.4.0-rc.3

The full server accepts RESP2 and RESP3 on port 6379, plus RVT/1 and [RVT/2](RVT2.md) on port 6380. Both ports share the same keys, expirations and revision ring. RVT/1 uses the existing command set. RVT/2 supports atomic, typed batches with a separate protocol and error model. The [standalone server](NATIVE.md), embedded store and HTTP adapter each have their own tables.

## Start

Unpack the Windows x64 or Linux x86-64 distribution. Run the server in one terminal and the client in another. Both ports default to loopback, and any stock Redis client can use the first port right away.

~~~sh
./rivet-server
./rivet-cli SET device:42 session-a
redis-cli -p 6379 GET device:42
~~~

On PowerShell use `.\rivet-server.exe` and `.\rivet-cli.exe`. Build from source with `cargo build --locked --release --features server,client --bins`. The Windows distribution links the C runtime statically. The static Linux distribution enables both `uring` and `uring-network`. Each archive has a SHA-256 entry in the release checksums.

| Setting | Default | Meaning |
|---|---|---|
| RIVET_REDIS_BIND | 127.0.0.1:6379 | RESP2/3 socket address |
| RIVET_NATIVE_BIND | 127.0.0.1:6380 | RVT/1 and RVT/2 socket address |
| RIVET_RESP | on | Set to off to disable the RESP listener. The native listener keeps both versions. |
| RIVET_PASSWORD_FILE | unset | Path to a shared password file. Trailing line breaks are removed. Takes precedence over RIVET_PASSWORD. |
| RIVET_PASSWORD | unset | Shared default-user password, also supported by the native CLI |
| RIVET_ACL_FILE | unset | Existing Redis-style user rules file. It supplies the default and named accounts when configured. |
| RIVET_AUDIT_LOG | unset | Append-only JSON Lines file for administrator requests and permission denials on those operations. |
| RIVET_TENANTS_FILE | unset | JSON manifest for tenant namespaces, storage and quotas on the two shared listeners. |
| RIVET_RING_CAPACITY | 4096 | Retained mutations per logical database |
| RIVET_MAX_CLIENTS | 4096 | Concurrent connections across both ports |
| RIVET_SNAPSHOT | unset | File for data, types and absolute TTLs. Its parent directory must exist and be writable. |
| RIVET_SNAPSHOT_SECONDS | 60 | Initial automatic snapshot interval when a path is configured. `CONFIG SET save "60 10 300 1"` selects the time and minimum number of changes for each rule. An empty rule string disables automatic snapshots. |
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

### Tenant namespaces

The first `AUTH tenant/user password` or `HELLO 3 AUTH tenant/user password` on a new RESP or RVT/1 connection selects a tenant. Connections using unqualified names enter the primary namespace. Open a new connection to switch tenants. Each tenant has 16 logical databases and its own ACL, keyspace, revision feeds, Pub/Sub channels, functions, script cache, runtime settings, audit trail, snapshot and journal.

Set `RIVET_TENANTS_FILE` to a JSON file. Relative paths resolve from the manifest directory. Create the tenant ACL file before startup and define its `default` account and named users. The server creates each tenant's storage directory and checks that mutable files are distinct across namespaces.

~~~json
{
  "tenants": [
    {
      "name": "inventory",
      "directory": "data/inventory",
      "acl_file": "accounts/inventory.acl",
      "memory_bytes": 67108864,
      "ops_per_second": 5000,
      "max_connections": 80
    }
  ]
}
~~~

`max_connections` covers both protocols. The process-wide `RIVET_MAX_CLIENTS` also applies. `ops_per_second` sets the refill rate and one-second burst capacity of a bucket shared by the tenant's clients. Each client command consumes one token after initial authentication, as does each command issued through Lua. `QUIT` always works. A depleted bucket returns `BUSY`.

`memory_bytes` caps the accounted dataset, script source cache and persistent Lua library heaps. Tenant scripts receive a Lua allocation limit based on the remaining quota. The memory ceiling follows the server's object accounting. Network buffers, retained revision history, allocator overhead and snapshot I/O also consume process memory. `CONFIG SET maxmemory` can lower the effective limit within the tenant ceiling. Each namespace inherits the server's fsync policy, snapshot interval and optional storage encryption key. Primary/replica synchronization covers the primary namespace. Tenant endpoints support local snapshots, effect journals and backups.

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

Build and verify local binary distributions and the OCI archive with the steps in [RELEASING.md](RELEASING.md).

The release includes a Linux amd64 OCI image with the two static executables. For a rootless instance, run from a directory containing the OCI archive and the two files from `deploy/`:

~~~sh
podman load -i rivet-0.4.0-rc.3-linux-amd64.oci.tar
mkdir -p ~/.config/containers/systemd
cp rivet.container rivet-data.volume ~/.config/containers/systemd/
systemctl --user daemon-reload
systemctl --user start rivet.service
podman exec systemd-rivet /usr/bin/rivet-cli PING
~~~

The container is hardened out of the box: it runs read-only as UID 65532 with all capabilities dropped and `NoNewPrivileges`. The named volume holds the snapshot and its lock, so data survives container restarts. The unit uses host networking and the default loopback listeners; set addresses and credentials per host to expose a port beyond it. The image was tested with Podman 5.7.0, including recovery of a key from the named volume after stop and start, and the Quadlet 5.4.2 generator produced both user systemd services from the supplied files. The unit format is described in the [Podman Quadlet manual](https://docs.podman.io/en/latest/markdown/podman-systemd.unit.5.html).

## Redis compatibility

For existing clients, select the [standalone Redis profile](#runtime-compatibility-settings). The [test report](VERIFICATION.md) lists the Redis versions used for comparisons. Redis Cluster clients can follow MOVED and ASK with the configured primary manifest. The service manages local ownership with ADDSLOTS, ADDSLOTSRANGE, DELSLOTS, DELSLOTSRANGE, FLUSHSLOTS and SETSLOT. It rejects detaching live keys and returns CLUSTERDOWN on incomplete coverage. SAVECONFIG, SET-CONFIG-EPOCH and BUMPEPOCH persist local configuration. Dynamic Redis Cluster membership, gossip and the CLUSTER subcommands MEET, FORGET, REPLICATE, RESET and FAILOVER are outside this model. Standalone FAILOVER has a separate coordination protocol.

`INFO SERVER` distinguishes `server_name:rivet` and the actual `rivet_version` from `redis_version:8.0.0`, the target interface for Redis clients. The latter controls version-based command discovery, including redis-cli argument hints. The Redis source identifier is zero because the server runs Rivet code. Check command support and the [measured differences](VERIFICATION.md) before relying on a feature.

RESP2 and RESP3 support binary bulk arguments, pipelined requests, typed replies, connection authentication, HELLO negotiation and 16 logical databases. Both protocol adapters execute the same operations. `COMMAND INFO <name>` reports the available commands.

| Area | Commands |
|---|---|
| Strings and keys | GET, SET, SETNX, SETEX, PSETEX, GETDEL, GETEX, GETSET, MGET, MSET, MSETNX, APPEND, STRLEN, INCR, DECR, INCRBY, DECRBY, DEL, UNLINK, EXISTS, TOUCH, TYPE |
| Expiration | EXPIRE, PEXPIRE, EXPIREAT, PEXPIREAT, EXPIRETIME, PEXPIRETIME, TTL, PTTL, PERSIST. SET supports NX, XX, GET, KEEPTTL, EX, PX, EXAT and PXAT. |
| Hashes and sets | HSET, HMSET, HSETNX, HGET, HMGET, HGETALL, HDEL, HKEYS, HVALS, HLEN, HEXISTS, HINCRBY, SADD, SREM, SMEMBERS, SISMEMBER, SCARD |
| Hash field expiration | HEXPIRE, HPEXPIRE, HEXPIREAT, HPEXPIREAT, HTTL, HPTTL, HEXPIRETIME, HPEXPIRETIME, HPERSIST, HGETEX, HSETEX, HGETDEL |
| JSON | JSON.GET, SET, MGET, MSET, MERGE, DEL, FORGET, CLEAR, TYPE, RESP, STRLEN, STRAPPEND, TOGGLE, NUMINCRBY, NUMMULTBY, NUMPOWBY, OBJKEYS, OBJLEN, ARRAPPEND, ARRINSERT, ARRINDEX, ARRLEN, ARRPOP, ARRTRIM, DEBUG. Each command takes the JSON. prefix. |
| String ranges and arithmetic | GETRANGE, SUBSTR, SETRANGE, LCS, INCRBYFLOAT, HINCRBYFLOAT, HSTRLEN |
| Set operations | SMOVE, SMISMEMBER, SINTER, SUNION, SDIFF, SINTERSTORE, SUNIONSTORE, SDIFFSTORE, SINTERCARD |
| Key operations | RENAME, RENAMENX, MOVE, SWAPDB, COPY with DB and REPLACE |
| Bitmaps | SETBIT, GETBIT, BITCOUNT, BITPOS, BITOP, BITFIELD, BITFIELD_RO |
| HyperLogLog | PFADD, PFCOUNT, PFMERGE. Sparse and dense values can be transferred as Redis binary strings. |
| Geospatial | GEOADD, GEOPOS, GEOHASH, GEODIST, GEOSEARCH, GEOSEARCHSTORE, GEORADIUS, GEORADIUSBYMEMBER and their read-only variants |
| Lists | LPUSH, RPUSH, LPUSHX, RPUSHX, LPOP, RPOP, LRANGE, LLEN, LINDEX, LSET, LTRIM, LREM, LINSERT, LPOS, LMOVE, RPOPLPUSH, LMPOP, BLPOP, BRPOP, BLMOVE, BRPOPLPUSH, BLMPOP |
| Sorted sets | ZADD, ZINCRBY, ZSCORE, ZMSCORE, ZCARD, ZRANK, ZREVRANK, ZRANGE, ZREVRANGE, ZRANGEBYSCORE, ZREVRANGEBYSCORE, ZRANGEBYLEX, ZREVRANGEBYLEX, ZRANGESTORE, ZCOUNT, ZLEXCOUNT, ZREM, ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZREMRANGEBYLEX, ZPOPMIN, ZPOPMAX, BZPOPMIN, BZPOPMAX, ZMPOP, BZMPOP, ZUNION, ZINTER, ZDIFF, ZUNIONSTORE, ZINTERSTORE, ZDIFFSTORE, ZINTERCARD, ZSCAN, ZRANDMEMBER |
| Streams | XADD, XLEN, XRANGE, XREVRANGE, XDEL, XTRIM, XSETID, XREAD, XREADGROUP, XGROUP, XINFO, XACK, XPENDING, XCLAIM, XAUTOCLAIM, XACKDEL, XDELEX |
| Pub/Sub | PUBLISH, SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE, PUBSUB NUMSUB / NUMPAT / CHANNELS |
| Transactions and scripts | WATCH, UNWATCH, MULTI, EXEC, DISCARD, EVAL, EVALSHA, SCRIPT LOAD / EXISTS / FLUSH / KILL, EVAL_RO, EVALSHA_RO |
| Function libraries | FUNCTION LOAD / LIST / STATS / DELETE / FLUSH / DUMP / RESTORE / KILL, FCALL, FCALL_RO |
| Discovery and administration | SCAN, HSCAN, SSCAN, KEYS, DBSIZE, SELECT, FLUSHDB, FLUSHALL, SAVE, LASTSAVE, TIME, INFO, PING, ECHO, QUIT, HELLO, AUTH, CLIENT ID / SETNAME / GETNAME / SETINFO / KILL / PAUSE / UNPAUSE / UNBLOCK / REPLY / TRACKING / TRACKINGINFO, COMMAND / COUNT / INFO / LIST / DOCS / GETKEYS / GETKEYSANDFLAGS |
| Diagnostics | CONFIG GET / SET / RESETSTAT / REWRITE, SLOWLOG LEN / GET / RESET, LATENCY LATEST / HISTORY / RESET, MONITOR |

Strings, hash fields, set members, Pub/Sub payloads and keys are binary-safe. SCAN-family commands accept MATCH and COUNT and complete in a single call. Lua 5.1 scripts can call the supported data operations and use KEYS and ARGV. The Lua environment includes `bit`, `cjson` and `cmsgpack`. Invocations default to a 64 MiB heap and a 1,500 ms deadline. Configure `rivet-script-heap-bytes` and `rivet-script-timeout-ms` with CONFIG SET. Use 16777216 and 100 to restore the previous limits. Tenant quotas can further reduce the heap. Library loading retains a separate 16 MiB and 100 ms ceiling. The only OS function is an elapsed-time `os.clock()`. Dynamic chunks run as text in the same restricted environment. A runtime error preserves writes made before the error.

RIVET works as a standalone Redis for LiveKit: two LiveKit nodes sharing one RIVET register independently, and rooms created on one node can be listed and deleted through the other.

XREAD can wake multiple readers for the same stream entry. XREADGROUP assigns new entries to one consumer per group and tracks the delivery time and delivery count until acknowledgment. A consumer can claim work from another consumer after the configured idle time. MAXLEN and MINID trimming support exact thresholds or approximate removal of whole stream nodes. Use `stream-node-max-entries` to adjust the entry limit for new nodes. Stream reads return key/entry pairs in RESP2 and a map in RESP3 and RVT/1. Snapshots preserve entries, group cursors, pending deliveries, and consumer timestamps.

GEO stores each location as a sorted-set score. Radius and box searches scan the set and can return distances, coordinates or scores. BITFIELD supports signed and unsigned fields, scaled offsets and WRAP, SAT and FAIL overflow handling. Bitmap writes and SETRANGE can grow a value to 16 MiB. LCS permits up to 16,777,216 cells in its comparison table.

Set `RIVET_CONFIG` to a dedicated configuration file to persist runtime settings. `CONFIG SET` updates `slowlog-log-slower-than` in microseconds, `slowlog-max-len` in entries, and `latency-monitor-threshold` in milliseconds. `CONFIG REWRITE` saves the settings for the next startup. `CLIENT KILL` accepts a client address or ID, ADDR and SKIPME filters. `CLIENT PAUSE` takes a timeout in milliseconds and an optional ALL or WRITE mode. During a write pause, reads observe key and hash-field deadlines. Expiration statistics, revision events and physical deletion resume when the pause ends. `RANDOMKEY` can return a physically retained key if every key has expired during the pause.

### Runtime compatibility settings

Set `RIVET_REDIS_COMPAT=8.0` before starting `rivet-server` to select the standalone Redis 8.0 profile. Leave it unset for the default admission policy. The dedicated `rivet-native` executable has no RESP front end. The full service shares data across transports, so a change made by an authorized Redis client is visible to a native reader. `RIVET_RESP=off` disables the Redis listener on the full service.

| Setting | Default service | Standalone Redis profile |
|---|---|---|
| Request limits | 16 MiB frame | RESP bulk up to 512 MiB, query buffer up to 1 GiB |
| Memory admission | Check the resulting size before publishing a mutation | Check memory before dispatch, including each command in a pipeline |
| Script timeout at startup | 1,500 ms | 30,000 ms |
| Listener administration | Startup configuration | An administrator can change `port` and `maxclients` online |
| Hash field expiry | Eager cleanup on access | Redis field visibility and lazy count semantics |

Use `CONFIG SET proto-max-bulk-len` and `client-query-buffer-limit` to lower RESP limits. Native requests and requests awaiting authentication retain the 16 MiB frame limit. The expanded RESP path excludes clusters and shared tenant routing. Large bulk strings can exceed the capacities of other services, including native reads, replication or a transaction. Size the workload for every endpoint in use.

A listener change binds the replacement before the old socket is closed. An occupied address rejects the configuration change. Existing sessions stay connected after an ordinary port change. Port zero stops new connections, so keep an administrative session open until the listener has been restored. Lowering `maxclients` affects new admissions. `CONFIG REWRITE` saves supported settings to the configured file.

`client-output-buffer-limit` accepts normal, pubsub and replica classes, with slave as an alias. The hard limit closes the connection immediately. The soft limit tracks continuous time over the threshold and resets when output drains. PSYNC accounts for lag behind the byte backlog. Its effective hard limit is at least the backlog size. Transport safety limits still apply.

Linux GNU builds with the `jemalloc` feature report allocator counters through `INFO MEMORY`. `MEMORY MALLOC-STATS` reads the allocator report and `MEMORY PURGE` requests release of unused pages. Allocator statistics include retained revisions and network buffers. The dataset charge uses a separate accounting model.

With `RIVET_REDIS_COMPAT=8.0`, an unrestricted administrator on a single-namespace RESP listener can rotate `requirepass`, `masteruser`, `masterauth`, `tls-key-file-pass` and `tls-client-key-file-pass`. The incoming password belongs to the default ACL user. A configured ACL file retains ownership of its passwords. Replica login changes take effect on the next connection. A TLS key passphrase is checked against the configured key before the new setting takes effect. Encrypted PEM keys use the system `openssl pkey` command and receive the passphrase on standard input.

`CONFIG REWRITE` saves the default user's password digest and the reversible credentials needed for outgoing authentication and key decryption. Protect the configuration and its directory with the service account's permissions. Unix rejects a credential file readable by the group or by other users. The server omits credentials from `CONFIG GET` and redacts sensitive arguments in monitoring and slowlog output.

`client-query-buffer-limit` bounds buffered input. `maxmemory-clients` limits measured connection memory in bytes or as a percentage of `maxmemory`, with a 128 KiB minimum for an active limit. Zero disables the limit. The server closes the largest eligible clients first and honors `CLIENT NO-EVICT ON`. Replication connections are exempt. `repl-backlog-size` controls the Redis byte backlog and the budget for native change history. Shrinking it can require a full synchronization for readers outside the retained window.

In Redis compatibility mode, unencrypted servers with debugging enabled and a configured snapshot use a separate directory named after that snapshot with the suffix `.redis`. `CONFIG GET dir` returns the directory for Redis RDB tools. `DEBUG RELOAD NOSAVE` loads its `dump.rdb`; a regular reload first writes the current dataset there.

`CONFIG SET` accepts Redis compact encoding thresholds for lists, hashes, sets and sorted sets. `list-max-listpack-size` controls packing and `list-compress-depth` keeps the selected number of nodes uncompressed at each end. `DEBUG OBJECT` shows the policy saved on each quicklist. Existing objects can retain a different policy after a configuration change. `HSCAN NOVALUES` returns field names without values.

`UNLINK`, `FLUSHDB ASYNC` and `FLUSHALL ASYNC` detach data before asynchronous reclamation. `lazyfree-lazy-server-del` enables deferred release for server-side deletes. `INFO` reports pending and completed work. `CONFIG RESETSTAT` clears the completed count while queued work remains in progress. In the default profile RIVET checks the projected size of a write against the memory limit. A write that would still exceed the limit after eviction can fail earlier than on Redis.

The administrative SHUTDOWN command requires `RIVET_ENABLE_SHUTDOWN=1` on a single-namespace, unclustered server, command permission and unrestricted key access. The default is off. SHUTDOWN closes the connection, drains the listeners, writes a configured final snapshot and synchronizes the journal. SAVE requires a configured snapshot. NOSAVE skips the final snapshot and keeps journal synchronization. A successful request closes the connection without a reply. Verify the process exit code and logs for final storage errors. SHUTDOWN cannot be queued inside MULTI.

`RIVET_ENABLE_DEBUG=1` enables administrator diagnostics in a standalone instance. Leave it disabled in production. `DEBUG SLEEP` blocks execution for up to ten seconds. `DEBUG PAUSE-CRON`, `SET-ACTIVE-EXPIRE`, `RELOAD` and `LOADAOF` alter execution or stored state. `DEBUG OBJECT` masks addresses. `DIGEST-VALUE` uses the RIVET serialization of the value and is intended for within-server comparisons.

Dense HyperLogLog merges use SSSE3 on supported x86-64 processors. The scalar implementation remains available on all targets. With diagnostics enabled, use `PFSELFTEST`, `PFDEBUG ENCODING key`, `PFDEBUG TODENSE key`, `PFDEBUG GETREG key` and `PFDEBUG SIMD ON|OFF`. The SIMD switch affects the selected logical database.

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

Snapshots and the effect journal keep the registered library sources. Startup runs each registration again. Store durable application state in database keys. `FUNCTION LOAD REPLACE` and `FUNCTION RESTORE` validate their entire input before replacing any library. Two-way library exchange was tested with Redis 8.0.4 and 8.10.5. The catalog accepts up to 65,536 libraries and 8 MiB of source within a shared 64 MiB budget for source, registration indexes and active Lua VMs. Registration runs on load. Up to 32 small VMs are prewarmed on individual loads. Batch restore and recovery rebuild the catalog cold to make admission independent of load order. Other libraries keep only validated source and metadata until first use. That call reconstructs the private VM, verifies the registration and checks memory admission. A library keeps its local state on subsequent calls. A cold call may return OOM if the remaining budget cannot admit its VM. Tenant memory quotas can lower this limit. Large asynchronous library flushes release their VMs in a background worker.

Inspect a running call with `FUNCTION STATS` on a second established connection. Use `SCRIPT KILL` for EVAL or `FUNCTION KILL` for FCALL before its first write. A call that has already issued a write returns `UNKILLABLE` to the control connection and keeps its original deadline. `redis.set_repl` controls effect propagation per call. The AOF flag includes the effect in the journal. A full snapshot captures the live database.

### Persistence and Pub/Sub

A standalone primary with `RIVET_SNAPSHOT` and no fixed `RIVET_JOURNAL` can switch logging on with `CONFIG SET appendonly yes`. It writes the current state and subsequent effects to the snapshot path with `.appendonly.rvlog` appended. Restart with the same snapshot path to recover this log automatically. `CONFIG SET appendonly no` checkpoints the database before retiring the derived log. Use `appendfsync` for the runtime flush policy. RIVET uses a binary journal with its own recovery format. The native binary format supports recovery with RIVET's journal tools.

`BGREWRITEAOF` captures a standalone primary's current tables and expiry times. A background worker writes and flushes a compact, atomic baseline in RIVET journal format. With a configured snapshot, the path is the snapshot name plus `.rewrite.rvlog`. With only an explicit journal, the same suffix is appended to the journal name. A process with neither setting keeps its rewrite in a private temporary directory. Storage-key encryption applies to the baseline. A rewrite requested while a background snapshot is running starts after that snapshot finishes and captures the data at that point. `INFO persistence` reports `aof_rewrite_scheduled`, `aof_rewrite_in_progress`, `aof_last_bgrewrite_status` and the number of completed rewrites in `aof_rewrites`.

The active journal continues accepting writes during a rewrite and retains its complete history for point-in-time recovery and incremental backups. Its size can continue to grow. An authorized `DEBUG LOADAOF` on a standalone primary reloads the complete active journal, including writes committed after the background capture. With appendonly disabled it reloads the last published compact baseline. A corrupt source returns an error and preserves the live dataset.

A stock Redis follower can connect to a standalone RESP2 primary using `PSYNC` or legacy `SYNC`. The replication account needs access to all keys and channels. A full synchronization sends a Redis RDB containing the supported public dataset. A returning PSYNC follower supplies its replication ID and the next RESP byte offset. The primary sends `CONTINUE` for bytes it retains and starts a new full copy when the cursor falls outside the backlog. Catalog changes and effects Redis cannot represent invalidate the stream. The default diskless RDB limit is 16 MiB or 512 MiB with the standalone Redis profile. The file-backed RDB transfer requires unencrypted storage.

The Redis byte backlog uses `repl-backlog-size` with a 32 MiB ceiling, independently of revision-based native replication. If an individual RESP frame exceeds the retention budget or the reader falls behind, it reconnects to a fresh snapshot. The primary releases an unused byte backlog after one hour. `INFO replication` reports backlog boundaries and acknowledged offsets. A connected PSYNC reader's `ACK` counts toward `WAIT`. A Redis replica with append-only storage can additionally report `FACK` for `WAITAOF`. Legacy SYNC and snapshot-only downloads contribute no acknowledgements. See the [stock Redis replication checks](tests/verify_redis_psync.py) and [compound and blocking propagation checks](tests/verify_redis_sync.py).


With `RIVET_REDIS_COMPAT=8.0`, a standalone Rivet replica can follow a Redis primary via `REPLICAOF host port` or `RIVET_REPLICAOF`. Configure `RIVET_REPL_USER` and `RIVET_REPL_PASSWORD_FILE` for the upstream account. It needs `INFO`, `REPLCONF`, `PSYNC`, and `SYNC` for older primaries. TLS uses the same `RIVET_REPL_TLS_*` settings as native replication. Rivet tries native replication first. When the server reports that it does not recognize RVREPL, Rivet verifies the Redis server identity and primary role before negotiating the Redis stream. The default profile and a pending native failover use the native protocol exclusively.

Rivet validates a length-prefixed RDB and any supplied checksum in a separate dataset before replacing live data. This mode permits up to 512 MiB on the wire and a decoded dataset within 512 MiB or the configured lower `maxmemory`. Individual effect frames and buffered transactions are limited to 16 MiB, with up to 4,096 commands per transaction. Common string, list, hash, set, sorted-set, stream and expiration effects use a deterministic command allowlist. Cross-key SORT under an external ordering pattern, administrative operations and unrecognized module effects are outside this allowlist. An unsupported effect, including an unsupported member of a transaction, disconnects the stream at the last committed offset. `INFO replication` exposes the link status and Redis byte offset. Partial resynchronization preserves the database selection across reconnects. A process restart fetches a full copy. `WAIT` observes applied bytes and `WAITAOF` requires a synchronized local journal. `REPLICAOF NO ONE` promotes the last committed dataset. See the [Redis upstream integration test](tests/verify_redis_upstream.py).

Set `RIVET_JOURNAL` to an append-only file for crash recovery. A new journal takes its initial state from the configured snapshot or starts empty. Once the journal exists, startup recovers from its last complete frame. Each frame records the resulting values, deletions and absolute expiry times of all keys touched by a command, including its transaction, script and any consumers it wakes. Background expirations also enter the journal. Startup discards an incomplete trailing frame and refuses a frame with a bad checksum.

| `RIVET_FSYNC` | Write acknowledgement |
|---|---|
| `always` | The server syncs the journal before replying. |
| `everysec` (default) | The server appends before replying and syncs pending writes about once a second. |
| `no` | The server appends before replying. The operating system schedules writeback. |

`WAITAOF 1 0 0` explicitly syncs previous local writes. The response reports the local and replica counts. Replica acknowledgements are zero on a standalone instance. A positive replica target waits until the requested number of directly attached replicas have synced the calling connection's write revision to their own journals, or until the timeout expires. Zero milliseconds specifies an indefinite wait. Inside a transaction the command returns the current acknowledgement counts immediately. Graceful shutdown syncs the journal in every mode. Select a fast local disk because journal writes and syncs run under the engine lock.

`INFO persistence` reports `rivet_journal_revision` and `rivet_journal_synced_revision`. Journal revisions are global across all logical databases and advance once per committed batch. Revision zero is the initial state. Journal history is retained until the operator archives it. Record the revision at a recovery point and use the offline command on a stopped instance or a consistent copy:

```sh
rivet-server --recover-journal data.rvlog 42 recovered.rvt
```

The command creates a new snapshot and refuses to replace an existing file. It preserves absolute TTLs from the recovery point. To run the recovered state, start the server with `RIVET_SNAPSHOT` pointing to that file and a fresh journal path.

#### Asynchronous replication

Start a follower with `RIVET_REPLICAOF=primary-host:6379` or issue `REPLICAOF primary-host 6379` at runtime. Both endpoints run RIVET. A follower serves reads and rejects client writes. By default reads continue when its upstream link is down. Set `replica-serve-stale-data no` to reject data reads and PING during a disconnect. Management commands remain available, and a typed RVT/2 batch returns `Unavailable` until the link is up or the follower is promoted. The legacy setting name `slave-serve-stale-data` addresses the same switch. `REPLICAOF NO ONE` promotes its current state. `CONFIG REWRITE` saves the runtime role to `RIVET_CONFIG`, which takes precedence over the startup target on restart. An upstream link uses `RIVET_REPL_USER` and `RIVET_REPL_PASSWORD_FILE` or `RIVET_REPL_PASSWORD`. The local server password supplies the default upstream password. Set `RIVET_REPL_TLS_CA` to verify a TLS primary and `RIVET_REPL_TLS_NAME` to override the verified hostname. Mutual TLS uses `RIVET_REPL_TLS_CERT` and `RIVET_REPL_TLS_KEY`.

A separate connection transfers an initial cut of all databases, TTLs and function libraries. The primary continues serving writes while a worker streams the captured index roots. The follower decodes the copy off the live engine lock and switches to it after validation. A follower with a local journal records the replacement in one local journal frame. Each node can use its own storage key. A subsequent transfer applies a whole command, Lua invocation or transaction at one replication revision. Each sender retains up to 8,192 batches and 32 MiB of changes. A reconnect catches up from its last applied revision when the sender still retains it. A missing range, a new sender history or a follower process restart starts a full transfer. A follower can serve downstream followers over the same protocol.

The optional quorum endpoint uses an etcd Raft group to commit RIVET data changes. It serves clients through a separate RESP2 listener. Acknowledged writes survive a single voter failure in a three-member group. [Quorum operation and configuration](ha/README.md).

Regions can accept independent register, counter and set updates with native CRDT documents, then merge their states over RVT/1. [Regional synchronization](ha/REGIONS.md).

#### Coordinated failover

`FAILOVER [TO address port] [TIMEOUT milliseconds]` hands a standalone primary to a directly connected RIVET replica. The address must identify the advertised peer. Both nodes need a snapshot or journal path. The default timeout for reaching a common revision is 60 seconds. While waiting, the primary holds client writes. `FAILOVER ABORT` releases them if the source has not committed the handoff. `INFO replication` reports `master_failover_state`.

The replica first checkpoints or synchronizes its journal at the agreed revision. The primary records its new follower role before sending the promotion decision. The replica records its primary role before accepting writes. Keep the `.failover` file beside the configured snapshot, or beside the journal for a journal-only service. A lost decision can be retried after a reconnect or process restart. If the destination is unreachable after the source commits, the source stays read-only until the destination can recover. A data-loss-forcing promotion and a handoff to a Redis PSYNC reader are unsupported.

### Committed change journal

`RVREPL JOURNAL` starts a subscription at the current committed revision and returns `[history, revision]`. Pass both values to `RVREPL JOURNAL history revision` for the next transaction. Each reply contains `[next_history, next_revision, record]`. A null record means caught up. A record contains its original history, revision and a list of `[database, key, type, value, expiration_ms]` postimages. Deletions have a null type, value and expiration. Library metadata is private. A transaction affecting only metadata still advances the cursor. A subscriber stores the returned cursor after processing every effect in the record. The record identity stays stable if a delivery is retried against a promoted node.

A promoted replica starts a new history at its last applied revision. A subscriber can reconnect using the previous history and any retained cursor at or before that fork. The new primary rejects cursors from an unreplicated suffix with `LAGGED`, even after its own revision has passed the same number. The ring retains up to 8,192 transactions and 32 MiB. Up to 32 previous histories identify shared prefixes across successive promotions. A full copy starts a fresh local ring, and process startup assigns a fresh history. This endpoint requires the same full-keyspace replication ACL as `RVREPL PULL`. Database-local change cursors follow the replicated history described below.

Rust applications with the `server` feature can keep an in-process replica with `server::EmbeddedReplica`. Start it with a `ReplicaConfig` containing the upstream host and port, then call `wait_ready(timeout)`. `get(database, key)` and `read(database, op, args)` use the local copy. `state()` reports connectivity and the last applied upstream cursor. `wait_revision(&cursor, timeout)` waits for a particular primary write. After a disconnect, local reads continue at the last applied position. Use `follow(host, port)` to select a promoted node and resume from the current local cursor. The replica opens an outbound connection and does not participate in the server's replica acknowledgement counts.

`ROLE` and `INFO REPLICATION` report link state, offsets and direct replicas. `WAIT n milliseconds` waits for direct replicas to apply the requesting connection's previous writes. `WAITAOF local n milliseconds` additionally checks each replica's journal sync position. Both return the counts reached before timeout. To read a write from a replica, obtain `[history, revision]` with `RVREPLREV` on the primary, then issue `RVWAITREV history revision milliseconds` on the replica. A reply of 1 confirms that the revision is visible. A timeout returns 0. The originating history travels through cascades.

Standard Redis Sentinel discovers replicas from INFO and promotes and reparents them through SLAVEOF, the REPLICAOF alias. Run `tests/verify_sentinel.py --rivet-image <image>` to exercise automatic failover with three independent Sentinels and three RIVET nodes. Delivery acknowledgements describe replication progress. A write can still be lost when a different replica wins an asynchronous failover.

#### Storage encryption

Set `RIVET_STORAGE_KEY_FILE` to a file containing exactly 32 cryptographically random bytes. Give the service account read access and retain a separate protected copy for recovery. With this setting, RIVET streams snapshots and journal frames through XChaCha20-Poly1305 using the RustCrypto STREAM construction. File headers, sizes and journal frame boundaries remain visible on disk. Values, keys and expiry times are encrypted. S3 backups preserve these encrypted bytes. An incorrect key or a mismatch between the configured key and file format prevents startup.

With the source stopped and `RIVET_STORAGE_KEY_FILE` set, use `rivet-server --encrypt-snapshot old.rvt new.rvt` to migrate an existing plaintext snapshot to a new file. For a plaintext journal, first export its chosen revision with the key variable unset. Start from the converted snapshot with a fresh journal path. Encrypted journal recovery uses the same key file and produces an encrypted snapshot.

#### Incremental S3 backup

Use `rivet-backup`, which ships beside the server. Set `RIVET_BACKUP_URL` to the source Redis connection URL and configure the AWS credential chain for the backup bucket. Use `--endpoint` for an S3-compatible service. The source server must have journaling enabled.

```sh
rivet-backup --repository s3://rivet-backups/production push
rivet-backup --repository s3://rivet-backups/production push --base <manifest-id>
rivet-backup --repository s3://rivet-backups/production restore <manifest-id> restored.rvlog
```

Each backup records a complete committed prefix through `RVBACKUP` while the server continues accepting writes. The tool uploads missing SHA-256-addressed 4 MiB blocks, then publishes the manifest and prints its ID and journal revision. A previous manifest from the same server process also avoids rereading complete blocks over the database connection. Restores validate the manifest and every block before publishing a new local file. Start the server with `RIVET_JOURNAL` pointing to the restored journal.

SAVE, BGSAVE and periodic saves capture shared roots for the key and deadline indexes of all databases. A background writer serializes that point in time, syncs the temporary file to disk and atomically replaces the previous snapshot. Clients can continue reading and writing during serialization and disk I/O. BGSAVE returns once the writer starts. SAVE waits for the new file to be published. One writer runs at a time. INFO PERSISTENCE reports its progress and last result. Graceful shutdown waits for the writer and saves the final state. An exclusive lock keeps two servers from sharing one snapshot file. On start, the server restores values, types and absolute TTLs. A shorter `RIVET_SNAPSHOT_SECONDS` keeps the snapshot closer to live state.

Pub/Sub follows Redis delivery semantics. Every subscriber has a bounded delivery queue, so publishers stay fast: a subscriber that cannot keep up is disconnected instead of slowing everyone else, and can reconnect.

## RESP wire format

RESP commands use binary-safe arrays of bulk strings or Redis inline quoting. A multibulk request accepts at most 1,048,576 items including the command, within the 16 MiB frame limit. Inline commands accept at most 4,096 arguments. Inline arguments support empty quoted strings and double-quoted byte escapes. Native Rust extensions may return RESP3 attributes, binary errors, chunked strings and streamed aggregates with `Reply::Attributed`, `BlobError`, `Chunked` and `Streamed`. RESP2 and RVT/1 receive their corresponding fixed-length values. The frame size limit also applies to streamed replies.

## RVT/2 on the full server

The native port accepts a versioned preface after the optional TLS handshake. Use `rivet-cli --rvt2` for a single operation. The [wire reference and Rust client](RVT2.md) cover multiple operations per batch, pipelining, failure indexes, epochs and revisions. The same CLI trust and client certificate options work with both native versions.

Each batch selects one database from 0 through 15. A single engine lock covers validation and publication. Operations in the batch see earlier writes. A failed operation cancels the planned writes. The planner checks the entire encoded result size before publication. The server uses database savepoints when eviction must be considered. A journal commit covers the batch. Watchers, invalidations, replication, key notifications and persistence see the resulting changes through the shared store. Readers can observe a committed value through any protocol.

The native session has its own authentication state and no command queue, watches or subscriptions. A [native access file](ACCESS.md) controls typed actions independently of Redis command permissions. Without a native access file the server compiles the following defaults from account rules.

| RVT/2 operation | Default permission mapping | Behavior |
|---|---|---|
| GET | GET | Read binary bytes and revision |
| DOT | GET | Return the dot product of stored and supplied binary32 vectors |
| PUT | SET | Replace the key and clear its TTL |
| ADD | INCRBY | Change an integer and retain the TTL |
| DELETE | DEL | Remove the key if present |

A revision guard also requires read permission on its key. Switching databases requires SELECT. On a multi-tenant listener, authenticate with `tenant/user` as the first request. Each item consumes one unit of the tenant's operation budget. A connection stays bound to its tenant. Replicas reject writes. In local cluster mode use database zero. Kind 2 accepts keys in a single local slot and returns `Unavailable` if forwarding is needed. [Kind 3](RVT2.md#coordinated-batches) accepts keys from multiple shards through any participant. Use `rivet-cli --rvt2 --cluster EPOCH` to read its epoch.

Set `RIVET_RESP=off` before starting the process to omit port 6379. Legacy RVT/1 commands, including administrative commands, remain available under their usual ACLs. Live socket handoff requires both listeners and does not transfer RVT/2 sessions. Drain RVT/2 connections before attempting a live upgrade. Command counters and MONITOR describe the command dispatcher. Use [protocol measurements](benches/RVT2.md) to measure native batches directly.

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

For a consistent view and subsequent changes, call RVSNAPSHOT once. It returns `[epoch, revision, values]`. RVREV returns `[epoch, revision]` without copying the database. RVCHANGES accepts `epoch revision limit` and returns ordered `[revision, key, value]` rows. A null value marks deletion. Advance to the last revision consumed. On LAGGED, acquire a fresh snapshot. Epochs distinguish logical databases and changes of primary. A replica serves the source database's retained operations, including intermediate values written inside a committed transaction. After promotion a prior epoch serves its remaining common rows. At the fork, the server returns `HISTORY next-epoch revision`. Retry with that epoch and the same revision. The Python, Go, Node and Java cursor helpers follow this response automatically. A cursor from a divergent suffix, a retention gap or an interval excluded from replication returns `LAGGED`. A process restart starts a new epoch. Cursors describe data values. Use PTTL or PEXPIRETIME when an application also needs the expiration deadline.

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

The reader accepts RDB versions 5 through 15. It reads strings, lists, sets, hashes and sorted sets in ordinary and compact formats including intset, zipmap, ziplist, listpack and both quicklists. It verifies Redis CRC64 when present. Basic objects use a version 9 footer. An exported file uses the lowest version required by its contents. Database selection, binary values and absolute expirations survive the round trip.

Streams use object types 15, 19 and 21 according to their metadata. Imports also accept types 26 and 27 with default producer settings, no producer records and no unowned pending entries. Conversion preserves entries, consumer groups, pending ownership including references to deleted entries, delivery counts and consumer clocks. Hash field expiry imports types 22 through 25 and exports type 24 with absolute field deadlines. Lua libraries are validated, installed and emitted as Redis FUNCTION2 records. Unsupported encodings stop conversion before the destination file is published.

`DUMP key` and `RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME seconds | FREQ frequency]` use the same object encodings and a Redis-compatible version and checksum footer. A TTL of zero creates a persistent key. RESTORE validates the entire value before replacing an existing key. IDLETIME sets the restored key's idle time and FREQ accepts an access count between 0 and 255. Encoded payloads must fit the protocol frame limit. The decoded-object budgets are 64 MiB for RESTORE and 256 MiB for files.

### Transfer keys from a running server

Set `RIVET_MIGRATE_TARGETS` on the source to a comma-separated list of numeric destination endpoints, for example `127.0.0.1:6389,[::1]:6389`. The list defaults to empty. The standalone primary accepts `MIGRATE host port key database timeout [COPY] [REPLACE] [AUTH password | AUTH2 user password] [KEYS key ...]` over its command listeners. Use an empty string for the positional key with KEYS. The destination transport is plain RESP over TCP. Use a trusted private link or a secured local tunnel for remote transfers.

The source user needs the MIGRATE command and read permission on every key. Moving a key also requires write permission. The destination user needs SELECT and RESTORE. COPY retains the source keys, REPLACE permits replacement at the destination, and missing source keys are skipped. A request may include up to 1,024 keys and 64 MiB of serialized keys and values. An individual RESTORE must fit the destination's frame limit. The source serializes commands during the transfer. The connection deadline is capped at 30 seconds.

The server sends each value with its absolute expiration and waits for every RESTORE acknowledgement before removing any source key. A destination error or lost acknowledgement preserves all the source keys. Earlier acknowledged keys may already exist at the destination. Inspect both endpoints before retrying with REPLACE. Unauthenticated connections can be reused for ten seconds. INFO STATS reports their number in `migrate_cached_sockets`. Transfers with AUTH or AUTH2 use a fresh connection.

Use `rivet-migrate`, which ships beside the server. It migrates strings, hashes, sets, lists, sorted sets and streams with their exact absolute expiration times, and works with Redis 7 or later. Choose a maintenance window, drain clients and stop writes for the duration of copying and verification. Synchronize host clocks.

The migration preserves absolute hash field expiration times when both endpoints support the Redis 7.4 field expiration commands. HSET clears the deadline of each field it overwrites. HSETEX with KEEPTTL and numeric increments retain the field deadline. The server expires fields on access and in the background. Removing the final field deletes the key.

The migration reconstructs each stream under a temporary key and checks its entries, group cursors, consumer membership, pending ownership, delivery counts and timestamps before renaming it into place. It preserves pending references to deleted entries. Consumer activity clocks start at the migration time. Migration rejects streams containing producer deduplication records or unowned pending messages during inventory.

1. Start a fresh RIVET with a writable snapshot path. Keep the Redis instance available.
2. Set `RIVET_SOURCE_URL` and `RIVET_TARGET_URL` to the Redis endpoint and the RIVET RESP endpoint. Use environment variables for credentials.
3. Run `rivet-migrate --db 0` for each required database. It inventories source types, refuses conflicting destination values, copies missing keys transactionally and re-reads both databases to compare types, bytes and absolute TTLs. Re-running the copy resumes from matching keys.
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
python tests/verify_list_revisions.py --server target/release/rivet-server
python tests/verify_lazyfree.py --server target/release/rivet-server
python tests/verify_pause_expiry.py --server target/release/rivet-server
python tests/verify_swapdb.py --server target/release/rivet-server
python tests/verify_compact_hash_set.py --server target/release/rivet-server --reference /path/to/redis-server
python tests/verify_redis_sync.py --server target/release/rivet-server --redis-server /path/to/redis-server
python tests/verify_acl.py --server target/release/rivet-server --disposable-redis-port 16379
python tests/verify_tenants.py --server target/release/rivet-server
python tests/verify_json.py --server target/release/rivet-server --cli target/release/rivet-cli --reference-port 16379
~~~

The migration test requires a **disposable** Redis 7+ on loopback, with empty databases 13 and 14. The network test runs two LiveKit nodes, a RIVET instance and clients on temporary local ports, and verifies the room lifecycle through both nodes.

## Revision guards and rollback

`RVGET key` returns the table epoch, the last revision of the key and its value in a single read. An absent key has revision zero. `RVVALIDATE epoch key revision [key revision ...]` returns one integer per pair. A one means that the cached value or cached absence still agrees with the server. An epoch change invalidates every pair.

`SET key value IFREV revision` writes on a revision match within the current epoch. Across reconnections, use `RVCAS epoch count key revision [key revision ...] command [arg ...]`. All guards refer to the selected database and are evaluated atomically with the data command. A failed guard returns a `STALE` error. A zero revision tests current absence, including after a create-and-delete cycle.

`RVLEASE lease-key milliseconds` creates an expiring lease and returns its epoch and fencing revision. An occupied lease returns null. Use a separate lease key and supply its token to `RVCAS` on **every** protected write or release. To fill a cache, guard both the lease token and the current revision of the cache key.

`MULTI ROLLBACK` queues data commands. If any command fails, `EXEC` restores all touched databases, key expirations and change cursors before replying with the failing command number. Standard `MULTI` retains Redis runtime-error behavior. Run `python tests/verify_transactions.py --server path/to/rivet-server` to exercise both rollback and concurrent revision guards.

The functions test replaces all libraries on its disposable reference server. It compares read-only calls and library interchange, then checks cancellation, snapshot restore and journal recovery against local RIVET processes.

## Linux network backend

On Linux, build with `cargo build --release --features uring-network,client` and set `RIVET_NETWORK_BACKEND=io_uring` to run both TCP listeners on kernel completion rings. Each listener owns an I/O thread. The RESP, RVT/1 and RVT/2 session handlers, TLS settings and connection quotas are shared with the default Tokio backend. The OS must permit creation of an io_uring instance.

When the process is pinned to a single CPU or has `TOKIO_WORKER_THREADS=1`, the standalone binary runs its I/O and connection tasks on the current thread. A dedicated deployment can set `RIVET_NETWORK_POLL_US` from 0 to 1000. Two reads within that interval start a burst. During a burst the single-threaded reactor checks for more work for up to the configured interval after each read. It sleeps between bursts. The default of 0 uses ordinary OS wakeups. Sustained load can consume the entire dedicated CPU with polling enabled. The setting applies to current-thread runtimes. See [measured load and latency](benches/RESP_RYZEN.md).

## Connection administration

`CLIENT INFO` and `CLIENT LIST` report the local and peer addresses, socket descriptor when available, current database, command, queue lengths, input allocation, reply capacity and peak, and an estimate of connection memory. A worker lends an input buffer to connections with complete requests. A fragmented request retains a private buffer. The server grows it as bytes arrive and preserves unread data when reclaiming excess space. The `hz` setting controls the background maintenance frequency for each namespace (1 through 500 Hz, default 10).

`RESET` switches a RESP connection to RESP2 and database zero, restores the default authentication state, and clears pending transactions, watches, subscriptions, client tracking, monitor mode and reply suppression. The connection keeps its library name and version. `CLIENT KILL` accepts ID, peer address, local address, username, connection type and minimum age filters.

`SLOWLOG GET` and `MONITOR` preserve the spelling of incoming Redis commands. Monitoring includes commands issued from Lua and marks their source with `lua`. Authentication values in `AUTH`, `HELLO AUTH`, `MIGRATE AUTH` / `AUTH2` and sensitive `CONFIG SET` fields are redacted in emitted records. `LATENCY HISTORY`, `LATEST`, `GRAPH`, `DOCTOR` and `RESET` expose command and active-expiration measurements above the configured threshold.

With DEBUG enabled, `DEBUG DIGEST` hashes the public databases and `DEBUG DIGEST-VALUE key ...` returns individual object digests. A stock Redis comparison covers strings, lists, sets, sorted sets, hashes and streams, including key and hash-field expiration markers. Run `python tests/verify_debug_digest.py --server /path/to/rivet-server` with `redis-server` on the path.

Seven Redis 8.0.4 administration suites matched 124 of 152 reference passes at the RC2 development cut. The previous cut matched 65. Three suites completed with every reference pass. The remaining runs encountered runtime configuration differences, a Lua execution deadline and the incremental allocation of incomplete bulk requests. [Per-suite results and source archive digest](tests/results/redis-admin-0.4.0-rc2.json)

## Client caching and keyspace notifications

`CLIENT TRACKING ON` remembers keys read on a connection, including misses. RESP3 clients receive invalidate pushes after committed writes. `BCAST PREFIX`, `NOLOOP`, `OPTIN`, `OPTOUT`, `CLIENT CACHING`, `GETREDIR` and `TRACKINGINFO` control delivery. A RESP2 recipient subscribes to `__redis__:invalidate` and the reader enables `REDIRECT` with that connection's ID. Invalidation keys share a namespace across the numbered databases of one tenant. When the tracking table reaches its distinct-key budget, a flush invalidation releases the remembered reads. `RVVALIDATE` can check individual cached revisions on reconnection.

`CONFIG SET notify-keyspace-events KEA` enables keyspace and keyevent Pub/Sub channels. Select `K` for per-key channels, `E` for per-event channels and the event classes needed by the subscriber. The server publishes after the journal accepts a batch. Rolled-back writes produce no notifications. Expiration and eviction produce events from the same mutation path used by client commands.

## Benchmarks

### Dedicated and default Linux workers

RC4 ran with `TOKIO_WORKER_THREADS=1` and `RIVET_NETWORK_POLL_US=300` on both Ryzen hosts. The stock client used eight connections on a separate core. At depth 16 the 7945HX served 563,406 SET/s and 679,900 GET/s. The Max+ 395 served 1,705,180 SET/s and 1,719,722 GET/s. The loopback routes and guest kernels differed between hosts. The median p99 on the first host was 0.343 ms for SET and 0.287 ms for GET. On the second host it was 0.095 ms for both. With pipelining the client measures time to the first readable response. [Ryzen 9 data](benches/RYZEN_RC4.md) · [Ryzen AI data](benches/RYZEN_395.md) · [Network controls](benches/RYZEN_LOOPBACK.md)

RC3 used the same dedicated settings on the 7945HX. A separate two-round comparison at depth 16 measured 507,644 SET/s and 570,353 GET/s with default settings. The dedicated profile consumed a full CPU under sustained load. Across six quiet intervals it used 0.03 CPU seconds during 18.02 seconds of wall time. [Dedicated and default measurements](benches/RYZEN_RC3.md) · [Storage, compiler and network trials](benches/RESP_RYZEN.md)

### Windows wire protocols

A single pinned TCP client compared the RC1 and RC2 Windows x64 executables on an Intel Core i9-10900KF. Each server used one Tokio worker on logical CPU 0. The client ran on CPU 2, rotated RESP2 and RVT/1, and verified every reply. The 1,024 keys were warm and the values were 64 bytes. Each server ran twice, in release order RC1, RC2, RC2, RC1. The table gives the median of the two per-process medians, each based on five passes. Latency covers a complete batch round trip. [Windows measurements and binary hashes](benches/results/windows-wire-2d200d0.json)

| Operation | Depth | Protocol | RC1 ops/s | RC2 ops/s | RC1 p99, µs | RC2 p99, µs |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| SET | 1 | RESP2 | 18,196 | 19,604 | 125.5 | 119.8 |
| SET | 1 | RVT/1 | 17,758 | 19,730 | 126.2 | 101.7 |
| GET | 1 | RESP2 | 19,330 | 21,864 | 135.4 | 97.8 |
| GET | 1 | RVT/1 | 20,952 | 20,616 | 87.0 | 92.0 |
| SET | 64 | RESP2 | 236,960 | 318,096 | 855.3 | 1061.8 |
| SET | 64 | RVT/1 | 291,160 | 350,738 | 505.6 | 892.1 |
| GET | 64 | RESP2 | 397,578 | 411,670 | 318.8 | 394.4 |
| GET | 64 | RVT/1 | 437,432 | 404,622 | 339.6 | 545.0 |

Build the client once with `cargo build --locked --release --features client --example wire_bench`. Run the comparison with the same client for both servers. The driver starts each server in a fresh temporary directory on ephemeral loopback ports.

```powershell
python tools/compare_windows_wire.py --baseline C:/rc1/rivet-server.exe --candidate C:/rc2/rivet-server.exe --client target/release/examples/wire_bench.exe --out windows-wire.json
```

### Standalone server comparison

The primary Linux comparison used the same Redis 8.10.5 benchmark client against all five servers on container loopback under WSL2. The server ran on logical CPU 0 and the client on CPU 2, on separate physical cores. Each of five rotating rounds issued one million requests per operation across eight connections at pipeline depth 16, with 1,024 warm keys and 64-byte values. Throughput and p99 are medians of the five per-run values. At this pipeline depth the benchmark client measures the time until a batch first becomes readable.

| Server | SET/s | GET/s | SET p99, ms | GET p99, ms |
| --- | ---: | ---: | ---: | ---: |
| RIVET 0.3.0-rc.2 | 474,834 | 776,398 | 0.607 | 0.463 |
| RIVET 0.3.0-rc.1 | 204,834 | 278,784 | 1.343 | 1.031 |
| Redis 8.10.5 | 921,659 | 919,963 | 0.295 | 0.319 |
| Valkey 9.0.1 | 698,812 | 795,545 | 0.359 | 0.391 |
| Dragonfly 1.34.1 | 394,477 | 427,168 | 0.735 | 0.695 |

Valkey 9.0.1 used libc allocation and `OPT=-O2`. Dragonfly used one proactor thread and epoll. The detailed comparison includes depth-one latency, results for deeper pipelines, throughput ranges, binary hashes and run order. [Workloads and results](benches/RESP_PERFORMANCE.md) · [Reproduction commands](benches/PROFILING.md#throughput-and-latency)

### Sharded and replayable subscriptions

`SSUBSCRIBE`, `SUNSUBSCRIBE` and `SPUBLISH` share a separate channel namespace. `PUBSUB SHARDCHANNELS` and `PUBSUB SHARDNUMSUB` report shard subscriptions on this node.

In the local worker cluster, shard channels use the same hash tags and slot owners as keys. The previous owner serves the channel until a slot transfer commits. Connections subscribed to a moved channel close at the ownership change. A subscriber reconnects to the current owner and subscribes again. Use a retained stream when messages must survive the reconnect.

For replayable messages, publish using `XADD news * message payload` and read with `XREAD BLOCK 5000 STREAMS news last-delivered-id`. Each subscriber persists its last processed ID and can resume after disconnect or server restart. Enable the journal and select the fsync policy required by the publisher. Entries remain available until explicitly deleted or trimmed.

`RVSNAPSHOT MATCH pattern` returns a filtered snapshot and an atomic starting cursor. Poll with `RVCHANGES epoch cursor scan-limit MATCH pattern`. The reply contains the next cursor and the matching changes. Advance to that cursor even for an empty batch. After `LAGGED`, take a fresh filtered snapshot. A connector checkpoint is tied to its logical `--source`, database, filter and sink. For automatic reconnection, pass a native `--alternate host:port` for each failover candidate. The connector selects a writable primary and preserves event IDs across the transition.


### Memory limits and key activity

Configure `maxmemory` in bytes and `maxmemory-policy` with CONFIG SET. A zero budget is unlimited. The budget covers live key bytes, serialized value size and a fixed 32-byte entry charge in the 16 user databases. The ring, connection buffers, runtime and allocator overhead account for additional process memory. `MEMORY USAGE key` follows the dataset accounting. INFO reports the eviction budget's usage in `used_memory_dataset`. The `used_memory` estimate also includes the engine and the allocated database structures in `used_memory_overhead`. Linux glibc builds expose a separate process-level allocator sample as `allocator_allocated` on non-tenant endpoints.

Supported policies are `noeviction`, `allkeys-lru`, `allkeys-lfu`, `allkeys-random`, `volatile-lru`, `volatile-lfu`, `volatile-random` and `volatile-ttl`. The server ranks all eligible keys when it needs space. A command's changed keys are protected. An allocation that cannot fit returns OOM and restores its writes and candidate evictions. LFU uses unsampled reference counts for the running process. Activity counters restart with the process.

`UNLINK` and `FLUSHDB ASYNC` / `FLUSHALL ASYNC` detach keys immediately. A bounded background worker releases large indexed collections and flushed batches. `CONFIG SET lazyfree-lazy-server-del yes` also enables this for internal deletions and replacements. `INFO MEMORY` reports queued objects in `lazyfree_pending_objects` and completed background releases in `lazyfreed_objects`. Top-level synchronous flushes wait for their background releases to finish before replying. A synchronous flush inside a transaction releases keys on the executing thread. Flushes still visit keys to preserve revisions, indexes and notifications. Retained history and active snapshots retain their own references. When the worker queue is full the caller releases the retired objects synchronously.

Use `OBJECT FREQ key`, `OBJECT IDLETIME key`, `OBJECT ENCODING key`, `RVHOTKEYS count` and `RVBIGKEYS count` to inspect key activity and size. The last two return key/value pairs in descending rank.
### Change-data capture

`rivet-cdc` sends a consistent filtered snapshot followed by committed key revisions. It writes its cursor to SQLite only after the destination acknowledges the batch. Every event has a stable ID. A delivery repeated after a failure has the same ID. Consumers apply a snapshot between its begin and end records as a replacement of the selected key range. A gap stops the worker. Use `--resnapshot` to accept a new snapshot after retention loss or an epoch change. Each checkpoint belongs to one source, filter and destination.

Set `RIVET_CDC_TARGET` to the destination and run `rivet-cdc webhook --source cache-west --checkpoint west.sqlite --pattern 'cache:*'`. Use `--host`, `--port` and `--db` to select the RIVET source. Set `RIVET_CDC_PASSWORD` and pass `--user` for authentication. TLS connections accept `--tls`, `--ca`, `--cert` and `--key`. Run the worker under a service supervisor for automatic restart.

| Destination | Destination confirmation |
|---|---|
| webhook | HTTP 2xx. Redirects count as failures. The request carries an Idempotency-Key header. An optional bearer token comes from RIVET_CDC_BEARER. |
| postgres | The insertion into rivet_changes commits. A primary key deduplicates retried event IDs. RIVET_CDC_TARGET accepts libpq connection strings and URIs, the PG* variables and all sslmode values. |
| kafka | All in-sync replicas acknowledge each record. Events from the same source use the same partition key. A retry after a lost acknowledgement can repeat a record, so consumers deduplicate by event ID. Set --topic and optionally RIVET_CDC_KAFKA_CONFIG with librdkafka-style keys for TLS, SASL PLAIN or SCRAM, compression and partitioner. |
| nats | JetStream acknowledges each message with its event ID in Nats-Msg-Id. Create a stream covering --topic before starting. |

Changes contain binary-safe post-images or deletion records. Resume depends on the source ring capacity and polling rate. With an independent durable sink, previously delivered events survive source-ring rollover. Run `python tests/verify_cdc.py --server <binary> --sink <destination>` to exercise each sink on loopback.

## WebAssembly functions

`RVWASM LOAD name READ|WRITE [REPLACE] binary` registers a Wasm32 core module in the tenant's function catalog. `RVWASM LIST` lists names and `RVWASM DELETE name` removes a function. `RVWCALL name numkeys key ... arg ...` invokes a fresh instance. `RVWCALL_RO` requires a function registered with READ. Each module exports one `memory` and a function `run() -> i64`. The return value becomes an integer reply unless the guest supplies a byte reply.

The four optional imports use the module name `rivet`. All parameters are i32. Indices start at zero and byte offsets address the exported memory.

| Import | Result | Operation |
|---|---|---|
| `read(kind, index, ptr, capacity)` | i32 | Kind 0 selects an argument, 1 selects a declared key name, and 2 reads a declared string key. Returns the full length or -1 for a missing item. Copies up to capacity bytes. Capacity zero queries the length. |
| `set(key_index, ptr, len)` | void | Stages a string value and clears its TTL. |
| `remove(key_index)` | void | Stages deletion of a declared key. |
| `respond(ptr, len)` | void | Copies bytes for the response. The last response wins. |

Reads see earlier staged writes to the same key. The host checks the active user's GET, SET and DEL permissions and the tenant's request rate. Successful calls apply their effects together. Traps, permission failures and budget exhaustion discard staged writes. Catalog records and the resulting data changes participate in native snapshots and effect journaling. Redis RDB export reports an error when a native WebAssembly catalog is present.

Guest execution uses Wasmi with deterministic operations, a fresh bounded stack, up to 1,000,000 fuel units and a 100 ms wall-clock budget checked between fuel slices. Module validation and instantiation are bounded by size and structure. The guest has up to 16 MiB of linear memory, one table with up to 4,096 entries, 4,096 host calls and 4 MiB of total host byte transfers. Tenant memory ceilings can reduce those limits. Names are case-sensitive ASCII identifiers up to 128 bytes consisting of letters, digits and underscores. Each engine accepts 128 modules, up to 256 KiB per binary and 4 MiB of combined source and mode bytes. The host accepts imports from the table above, exposes no WASI capabilities and rejects module start functions.

Build and call the example using a Rust installation with the `wasm32-unknown-unknown` target.

```sh
rustc --edition=2024 --target wasm32-unknown-unknown --crate-type cdylib -C opt-level=s -C panic=abort -C strip=symbols examples/wasm/uppercase.rs -o uppercase.wasm
redis-cli -x RVWASM LOAD uppercase WRITE < uppercase.wasm
redis-cli RVWCALL uppercase 1 title 'example'
```

## Functions on change events

`RVTRIGGER ADD name pattern wasm_function [target]` starts a consumer of future key-change events in the selected database. The owner is the registering ACL user. `RVTRIGGER LIST` lists consumers. `RVTRIGGER STATUS name` returns the queue depth, delivered count, skipped count, attempt count and latest error. `RVTRIGGER DROP name` removes the definition and its queue. Each namespace has its own consumers.

The handler receives the event key at key index 0 and the optional target at index 1. Its four byte arguments are the operation (`set` or `delete`), decimal revision, epoch and trigger name. The epoch and revision identify a source event. Reading a declared key returns its value at delivery time. The worker checks the owner's current privileges for the invocation, source key and guest operations.

Committed change-ring events enter the consumer queue in revision order. A rolled-back transaction produces no events. A successful callback commits its data effects and removes the event in the same native journal frame. A restart resumes the persisted queue. Trigger-generated effects skip further trigger invocation. Following replicas store queue records and run handlers after promotion. Journal fsync policy determines the durability of acknowledged frames.

Failed callbacks discard their data effects, keep the head event and retry with backoff. Three failed attempts pause that consumer. After fixing the module or restoring the owner's permissions, `RVTRIGGER RETRY name` resumes delivery. The worker services ready consumers in round-robin order. Each server supports 32 consumers with up to 256 pending events and 48 KiB of queued key and event metadata per consumer. A tenant reserves 64 KiB per definition. `skipped` counts matched events beyond the queue limit and revisions overwritten in the source ring before the consumer could inspect their keys. Size the ring for the largest expected transaction and monitor this counter when continuous delivery is required.

The freestanding Rust example in `examples/wasm/count_events.rs` maintains an eight-byte little-endian counter. Register its binary as a WRITE function named `count`, then run `RVTRIGGER ADD orders order:* count orders_processed`.

## SSD payload tier

Set `RIVET_TIER_DIRECTORY` to a directory on a local SSD. Each namespace places large immutable string values, list elements and Rust extension payloads in anonymous temporary files on that volume. Keys, indexes, TTLs, smaller values and other collection types stay in memory. The default admission threshold is 262144 bytes. Set `RIVET_TIER_MIN_BYTES` to change it, with a minimum of 4096.

Clients use the same commands, revisions and expiry semantics. A cold read verifies the file record and puts the payload in a per-namespace least-recently-used memory cache. `RIVET_TIER_HOT_BYTES` sets its byte ceiling, with a default of 16777216. Zero disables this cache. Operating-system file caching also applies. Tenant quotas and Redis maxmemory continue to count the full logical value size.

Records share append-only segments of up to 64 MiB. A larger individual record gets its own segment. The OS releases a segment after its last reference closes, including references held by change history or a snapshot. Process termination releases all tier files. Snapshots, journal records, RDB files and replication encode ordinary values and rebuild their tier placement on load. Configure the usual snapshot or journal for durable data.

With `RIVET_STORAGE_KEY_FILE`, each disk record uses the storage key, a fresh nonce and authenticated XChaCha20-Poly1305 encryption. A failed disk write leaves the value in heap memory. An unreadable or corrupted record returns an error. `INFO STATS` exposes records, logical bytes, allocated segment bytes, hot bytes, physical file reads, cache hits and errors under the `rivet_tier_` prefix. Physical file reads count application file operations that can be served by the OS page cache.

## Unix process upgrades

`rivet-upgrade serve --control /run/rivet/upgrade.sock --binary /opt/rivet/rivet-server` starts a local supervisor. Give its user a private runtime directory and set the usual RIVET environment variables before starting it. Both server executables must implement the inherited-descriptor protocol. The supervisor keeps private copies of the executables for rollback. Its local management socket permits access by the owning user.

Run `rivet-upgrade replace --control /run/rivet/upgrade.sock --binary /opt/rivet-next/rivet-server` to stage the candidate. A managed server pauses established RESP and RVT sessions at completed command boundaries. Pending accepted input and Pub/Sub deliveries stay with their original connections. New arrivals queue in the listening socket backlog. The server synchronizes the journal, checkpoints each namespace and releases its storage locks. The replacement restores all transferable sessions and subscriptions before processing its first client command. Authentication, selected database, client ID, name, protocol version, TTLs, registered functions, trigger queues, ACLs, active configuration and cached Lua scripts survive the switch. Change feeds start a new epoch.

Original connections keep their TCP or TLS sessions, including mutual TLS. A retired process forwards bytes between its established sockets and the new server through private Unix sockets. Only the current server runs database commands. Each retired process exits after its last forwarded connection closes. Repeated upgrades can leave several forwarding generations while a client holds the same connection. `rivet-upgrade status --control /run/rivet/upgrade.sock` reports the serving PID and the number of forwarding processes.

Open transactions, WATCH state, blocked commands, client tracking, MONITOR, cluster-worker sessions and active replication transfers require completion or disconnect before handoff. If these sessions remain after `--drain-ms` (1 through 60000, default 1000), the server unpauses its clients and the supervisor reports a busy result. Following replicas require promotion or detachment before a process handoff. The checkpoint and restore add latency to in-flight requests. Size client timeouts and the TCP backlog for the dataset and connection rate.

A candidate failing before readiness leaves the old connection endpoints available for the previous executable, which resumes from the same checkpoint. Live-session transfers require both executables to support handoff protocol version 2. The management directory is private. The storage key protects native snapshots and cached scripts. Session metadata travels over private Unix sockets. Native journaling and snapshots determine durability across machine or supervisor crashes. The io_uring backend uses readiness-based accepts on inherited listeners and kernel completion rings for TCP reads and writes.

## Windows Service Control Manager

On Windows, run `deploy/windows/Install-RivetService.ps1 -Binary C:\Rivet\rivet-server.exe` from an administrative PowerShell. The installer registers an automatic LocalService service named Rivet and grants that account access to `%ProgramData%\Rivet` for its native journal and snapshot. Use `-Name`, `-DataDirectory` and `-Environment @{ RIVET_PASSWORD_FILE = 'C:\Rivet\secret' }` for separate instances and deployment-specific settings. Give LocalService read access to the executable, configured certificates and referenced credential files. Both listeners default to loopback.

The executable enters SCM dispatch with `--windows-service [name]`. It reports Running after recovery and binding both listeners. Stop and system shutdown run the server's graceful shutdown path and report progress during persistence. `Restart-Service Rivet` restarts the instance. `deploy/windows/Remove-RivetService.ps1 -Name Rivet` removes its SCM registration and leaves the data directory available for recovery.

## Rust extension commands and types

Applications enabling the `server` feature can build an `Extensions` registry and pass it in `server::Config::extensions`. Register a namespaced type, positive format version and payload validator with `register_type`. Register a namespaced command, read/write mode, fixed number of leading key arguments and Rust callback with `register_command`. The remaining arguments are binary-safe values. Command lookup is case-insensitive. The examples use lowercase type identifiers.

The callback receives a `Context` with access to its declared keys. `get` returns the stored format version and bytes, so a callback can read older versions. `put` validates the payload, stages the current format version and clears the TTL. `delete` stages removal. A returned error or an unwinding panic discards staged effects. Successful commands join ordinary journal frames, replication, memory tracking and transaction rollback. The callbacks are trusted Rust code linked by the application and run with its process privileges.

Clients call registered command names directly over RESP or named RVT/1 frames. `COMMAND INFO` reports each command's key positions. Grant individual commands with ACL rules such as `+rvext_ro|sample.count %R~ledger:*` or `+rvext|sample.add ~ledger:*`. The explicit form `RVEXT name numkeys keys... args...` or `RVEXT_RO` also works inside `RVCAS`. Native snapshots and the effect journal retain custom type names, versions and payloads even when opened by a server without the linked extension. `TYPE` returns the registered name. Redis RDB export reports unsupported custom types.

`cargo run --features server --example extension-server` starts the counter example with `SAMPLE.ADD key increment`, `SAMPLE.COUNT key` and `SAMPLE.TRANSFER from to amount`.

## Local worker cluster

Set `RIVET_CLUSTER_CONFIG` to the path of a JSON manifest to run several independently locked primary engines in one process. Each worker serves RESP and RVT/1. A stock Redis Cluster client can connect to any advertised RESP address. Use a shared TLS configuration and ACL file when exposing the listeners. Node order and advertised addresses identify the persisted topology.

```json
{
  "directory": "cluster-data",
  "nodes": [
    {"redis": "127.0.0.1:7100", "native": "127.0.0.1:8100"},
    {"redis": "127.0.0.1:7101", "native": "127.0.0.1:8101"},
    {"redis": "127.0.0.1:7102", "native": "127.0.0.1:8102"}
  ]
}
```

Deploy independent data workers and volumes on multiple hosts using the [network shard frontend](ha/SHARDING.md).

The 16,384 slots initially divide evenly among workers. Hash tags select a slot. An optional `announce` address overrides the RESP endpoint advertised by each node. `CLUSTER SLOTS`, `SHARDS`, `NODES` and `KEYSLOT` support discovery. On an incorrect node a single-key command returns `MOVED`. `CLUSTER SETSLOT` supports `MIGRATING`, `IMPORTING`, `STABLE` and `NODE`. An importing worker accepts `ASKING` for the next command. `RVCLUSTER MOVE slot destination-id` transfers the remaining data, expiration deadlines and slot ownership in one coordinated operation.

Single-shard key operations take only their worker's engine lock. Cross-shard data transactions, Lua, Functions and SORT acquire the worker locks in manifest order. The coordinator creates a working database from shared values, records a decision on disk, synchronizes the participating journals and then publishes the result. A participant receipt in the same journal transaction makes recovery idempotent. The coordinator and its workers share one failure domain. Cross-shard coordination requires database zero and matching ACL rules across workers. Its working index scales with the total key count. Blocking operations require keys on the same shard.

`RVCLUSTER SNAPSHOT` returns a coherent epoch, revision and key/value map. `RVCLUSTER CHANGES epoch revision count` resumes after that revision and returns ordered batches. A cross-shard transaction contributes a single batch. Slot transfers preserve the logical values. Each worker retains up to 8,192 batches or 32 MiB of history. The epoch, retained postimages and last revision recover from each shard's journal or native snapshot. A cross-shard decision records its batch once on the first affected worker, even if a process stops between participant commits. Cluster feed batches are synced before a successful write response. An expired window returns `LAGGED`, requiring a new snapshot. `RVCLUSTER CURSOR` returns the current epoch and revision.

`RVCLUSTER GET key` reads the cluster epoch, the last global revision of the live key and its typed value from any shard. An absent key returns revision zero and null. Supply that epoch and the guarded key/revision pairs to `RVCAS` on any worker. The guard check and the nested data operation share one cut across all participants. Both keys written by a cross-shard change carry the same revision. Slot reassignment and restart preserve key revisions. When upgrading a cluster that predates durable key versions, existing keys without retained history start at the upgrade cut. Redis RDB exports omit local cluster receipts and cursor metadata.

## Kubernetes operator

Install the cluster-scoped CRD once with `kubectl apply -f deploy/kubernetes/crd.yaml`. Build the Rust operator image from the repository root with `docker build -t rivet-operator -f deploy/kubernetes/Dockerfile .` and make the image accessible to your worker nodes. Set the deployment image in `deploy/kubernetes/operator.yaml` and apply that manifest in each managed namespace. The controller's service account can reconcile services, StatefulSets and RivetCluster status in its own namespace. The database pods do not receive Kubernetes API credentials.

Create a namespace-local Secret with a `password` key, then apply a RivetCluster using `deploy/kubernetes/example.yaml` with your server image and Secret name. The example creates `orders-primary` and `orders-replica` services on ports 6379 and 6380. The replica count includes the primary. Each pod receives an independent persistent volume and uses the native effect journal with fsync on each commit. The operator reconciles drift, scales followers and reports its observed generation and ready replica count. The default storage class must provision ReadWriteOnce volumes or the manifest must identify an appropriate class.

The StatefulSet reconciles image changes with rolling replacement. A primary replacement recovers its volume before accepting traffic. Deleting a RivetCluster removes its managed workloads and services and retains their PVCs. Set `spec.tls.secretName` to a Secret containing `tls.crt`, `tls.key` and `ca.crt` to encrypt listeners and replication. Include the primary service DNS name in the certificate. Set `spec.tls.requireClientCertificate` to require mutual TLS and issue a certificate suitable for both server and client authentication.

## Compact sorted sets

A hash packs field/value pairs into one listpack until it exceeds `hash-max-listpack-entries` (default 512) or a field or value exceeds `hash-max-listpack-value` bytes (default 64). A compact hash with field expirations uses `listpackex` and stores each absolute deadline with its field and value. Both settings also accept the Redis `hash-max-ziplist-*` aliases.

A set of canonical signed integers uses an ordered intset with 16-, 32- or 64-bit entries, up to `set-max-intset-entries` (default 512). Mixed sets can use a listpack up to `set-max-listpack-entries` (default 128) and `set-max-listpack-value` bytes per member (default 64). Larger collections use hash tables. All five limits support runtime configuration and `CONFIG REWRITE`. Lowering a limit takes effect when the affected collection is created, extended or loaded. A native restore or replica selects its own representation from the logical contents.

A small sorted set stores its members and scores in a single Redis listpack. Additions promote to an ordered index with a member lookup table when the new cardinality exceeds `zset-max-listpack-entries` (default 128) or a new member exceeds `zset-max-listpack-value` bytes (default 64). Setting the entry limit to zero selects the indexed representation for new sets. `CONFIG GET` and `CONFIG SET` also accept the Redis `zset-max-ziplist-entries` and `zset-max-ziplist-value` aliases. `CONFIG REWRITE` saves the canonical settings.

`OBJECT ENCODING` reports `listpack` for packed data and the Redis compatibility name `skiplist` for the indexed representation. The indexed implementation combines a persistent rank-ordered vector with a member-to-score hash table. Removing members preserves the existing representation. Snapshots and replication transfer the ordered member/score sequence. The receiving server selects its representation using local thresholds.

## Document search

Use `FT.CREATE` to index selected hash keys or JSON documents by prefix. A schema accepts `TEXT`, `TAG`, `NUMERIC` and `VECTOR FLAT` fields. JSON fields use JSONPath and can declare an alias with `AS`. Text indexes support weighting, English stemming, `NOSTEM` and custom stopwords. Tag fields support explicit separators and case sensitivity. Vectors accept FLOAT32 or FLOAT64, with squared L2, cosine or inner-product distance.

```text
FT.CREATE products ON HASH PREFIX 1 item: SCHEMA title TEXT category TAG price NUMERIC SORTABLE
HSET item:2 title "Touring bicycle" category road price 780
FT.SEARCH products "@title:bicycle @category:{road} @price:[100 900]" SORTBY price ASC RETURN 2 title price DIALECT 2
```

`FT.SEARCH` supports conjunctions, alternatives, negation, phrases, token prefixes, field selectors, numeric intervals, exact tags and filtered K-nearest-neighbor queries. `PARAMS` supplies numeric bounds, tags and binary query vectors. `SORTBY`, `LIMIT`, `NOCONTENT`, `WITHSCORES`, `RETURN`, `INKEYS` and `FILTER` control the results. FLAT computes exact distances across candidates that satisfy the query. Text ranking uses BM25. Search results and tag values respect the requesting user's document key patterns.

`FT.INFO` describes an index, `FT._LIST` lists indexes in the selected database, and `FT.TAGVALS` lists a field's visible tags. `FT.ALTER index SCHEMA ADD ...` rebuilds the schema against existing documents. `FT.DROPINDEX index` removes the definition. Add `DD` to delete matching indexed documents as well. Document changes, key and field expiry, and transactional rollback update index membership. Each local worker owns its indexes and queries its local documents.

Native snapshots, the journal and replication preserve each logical database's index definitions. Recovery rebuilds postings from the documents. `FLUSHDB` removes that database's indexes and `FLUSHALL` removes them from every database. Redis RDB import reads RediSearch auxiliary encodings 24 and 27. Export writes encoding 24 for database-zero indexes. The live migration tool copies schema definitions with their documents and verifies them on the destination. A destination with a conflicting definition or extra indexes fails preflight. Use `--skip-search-indexes` for a keys-only migration with restricted credentials.

## Native observability

Set `RIVET_METRICS_BIND=127.0.0.1:9108` to expose Prometheus text metrics at `/metrics`. Both TCP listeners and all local worker shards contribute. The counters record requests, errors and elapsed seconds by command and protocol. Elapsed time includes blocking waits. The listener has no authentication and defaults to disabled. Use a private monitoring address.

Set `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` to the full OTLP/HTTP trace URL or `OTEL_EXPORTER_OTLP_ENDPOINT` to the collector base URL. Both HTTP and HTTPS are supported. The exporter sends JSON batches with a server span per sampled request and service name `rivet-server`. `RIVET_TRACE_EVERY=N` samples every Nth request. Its default is 1. Spans contain command and protocol names. The bounded export queue drops spans when the collector falls behind and exposes delivery failures and drops through `rivet_trace_spans_dropped_total`.
