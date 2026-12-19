# Network shards

Each shard runs a Redis Cluster frontend, a private RIVET worker and a persistent SQLite volume. Clients discover the advertised frontend addresses. A three-member etcd group orders commits and slot ownership changes. The durable object set lives on the data shards. An etcd mailbox holds each decision until its assigned shard confirms a local disk commit. The shared change journal retains 4,096 batches.

## Deploy

Build the server with the `server` feature and the frontend with `cargo build --release -p rivet-ha --bin rivet-shards`. The frontend is a single binary and needs no Python runtime. All machines use an identical JSON membership file, an independent volume for each member and the same etcd group name. The member order determines the initial assignment of 16,384 slots. Names and addresses must be unique and stable.

```json
[
  {"name":"east","host":"east.example.net","port":7001},
  {"name":"west","host":"west.example.net","port":7002},
  {"name":"north","host":"north.example.net","port":7003}
]
```

On each host start one dedicated local worker. Supply the worker password through the server's `RIVET_PASSWORD` environment variable and store the same value in the frontend's worker password file.

```sh
RIVET_QUORUM_WORKER=1 RIVET_NATIVE_BIND=127.0.0.1:6380 RIVET_REDIS_BIND=127.0.0.1:6379 rivet-server
```

The following frontend runs on east. On each other host change the member name, listener port and volume path. Give the SQLite directory durable local storage, including its WAL. The advertised names must resolve from clients and peer frontends. With a private TLS authority, supply `--peer-ca` to verify peer frontend certificates.

```sh
rivet-shards --members members.json --node east --host 0.0.0.0 --port 7001 \
  --volume /var/lib/rivet/east.sqlite --group orders \
  --worker-password-file /run/secrets/worker-password \
  --password-file /run/secrets/data-password --admin-password-file /run/secrets/shard-admin \
  --tls-cert /run/secrets/server.crt --tls-key /run/secrets/server.key \
  --etcd https://etcd-a.example.net:2379 --etcd https://etcd-b.example.net:2379 \
  --etcd https://etcd-c.example.net:2379 --etcd-ca /run/secrets/etcd-ca.crt \
  --etcd-cert /run/secrets/etcd-client.crt --etcd-key /run/secrets/etcd-client.key
```

An etcd token file is supported with `--etcd-token-file`. The prefix is `/rivet/shards/<group>/`. To encrypt stored keys and values, give every frontend the same random 32-byte `--storage-key-file` when creating the group. The file holds the raw key bytes. Each object uses an HMAC key identifier and an authenticated AES-256-GCM payload. Encryption covers the global journal, pending deliveries and staged transfers. Slot numbers, topology, object sizes and revision metadata remain visible. Preserve the key with the volumes.

## Routing and delivery

RESP2 cluster clients discover the cluster with `CLUSTER SLOTS`, `SHARDS` or `NODES`. Hash tags select slots. Ordinary commands route to one slot and return `MOVED` on the wrong frontend or `CROSSSLOT` when their keys span slots. Any frontend can coordinate transactions and scripts across owners. The data protocol uses database zero and a shared data password. Peer frontends authenticate with their shared administrator password when fetching private worker images.

`RVCLUSTER GET key` returns the cluster epoch, the last committed revision of the key and its typed value. An absent key returns revision zero and null. Submit `RVCAS epoch count key revision [key revision ...] command [argument ...]` to check all guards and run the command at one cut. A failed guard returns `STALE`. Durable keys keep their revisions through restarts and ownership transfers. On first opening a volume created before per-key revisions were available, existing keys take the cluster's current revision as their initial token.

Use a RESP connection to any member for `MULTI`, `MULTI ROLLBACK`, `EVAL` or `EVAL_RO` involving several owners. The frontend reads the declared keys at one consensus cut and executes the commands in an isolated worker database. Lua may access only its own declared keys. Keyspace scans, external lookup patterns and blocking operations are unavailable there. A runtime error in `MULTI ROLLBACK` discards the entire transaction. A successful write publishes one ordered change batch and the deliveries for all affected owners in a single etcd transaction. An owner disconnected after preparation applies its delivery from durable consensus storage before serving reads again. A stock Redis Cluster client's local slot checks can reject cross-slot requests before sending them. Use a direct RESP connection to a frontend for these extensions.

A write plans its result against the owner's state, then conditionally commits against a linearizable etcd cut. A confirmed write survives frontend and worker termination. A disconnected shard refuses reads and writes until it can verify the current cut. Other connected owners continue serving their slots. Each shard reloads its own volume and drains its addressed decisions on startup. A different volume ID or an older acknowledged volume generation fails closed. Back up the etcd group and the corresponding data volumes together. Recovery of a lost volume requires its backup. Run one frontend for each designated volume.

Transactions support up to 64 changed keys. A proposed batch must fit the 1 MiB native image budget and the encoded 1,450,000-byte etcd request budget. The gateway reports an error before committing oversized requests. `RVCLUSTER CURSOR` returns the group epoch and global revision. `RVCLUSTER CHANGES epoch revision count` returns complete ordered revision batches containing typed postimages or a null deletion. A page scans up to 4,096 batches and is bounded at 16 MiB. History survives data process restarts. A cursor outside the retained interval receives `LAGGED`. `RVCLUSTER SNAPSHOT` collects all owners at a single verified consensus cut and returns the epoch, revision and values. Under sustained writes it may return `TRYAGAIN`. Large consumers can call `RVCLUSTER SNAPSHOTCUT` for the epoch, revision, cut token and time, then page each advertised shard with `RVCLUSTER SNAPSHOTPART token time cursor`, starting with `0`. Each reply contains the next opaque cursor or null and key/value pairs. A changed cut requires restarting collection. Expiry deadlines are indexed on the owning volume. The owner commits expired keys to the global change stream.

## Move a slot

Find the destination ID with `CLUSTER MYID`. Authenticate as `admin` and run `RVCLUSTER MOVE slot destination-id` on the source. Other slots can advance while the transfer is active. The selected slot returns `TRYAGAIN` until publication. The donor uploads only that slot. The receiver verifies the count and digest, commits the images to its own volume, then publishes the new owner. The donor removes its old copy after publication. These steps resume after disconnection or process termination. A timed-out caller may repeat the command. Physical movement preserves the global change cursor. `CLUSTER COUNTKEYSINSLOT` and `GETKEYSINSLOT` inspect the local shard.

Run `python tests/verify_host_shards.py --server /path/to/rivet-server` for the isolated three-member etcd and three-shard fixture. The driver needs Python with the `redis` package and Podman or Docker. It starts `rivet-shards` from the server's directory or from the directory named by `RIVET_BIN_DIR`. Add `--encrypted` to verify encrypted volumes, transfers and journal records.
