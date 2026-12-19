# Quorum-backed RIVET nodes

The quorum endpoint executes Redis data commands on a private RIVET worker. An etcd v3 group stores the authoritative object images and transaction history. A three-member group can lose one member and still accept writes. Run one or more RIVET workers, each paired with one endpoint. Clients can connect to any endpoint in the same group.

Each endpoint uses a linearizable etcd read to obtain the current revision, brings its worker up to that position and prepares a command against a temporary database savepoint. One etcd transaction compares the previous head and commits the new revision, changed keys and transaction record. A concurrent commit makes the endpoint retry against the new state. The client receives its response after the quorum commit. Stored images include absolute expiration times. A fresh worker rebuilds from a single etcd MVCC revision and then applies the committed suffix.

## Start a node

Configure a three-member etcd v3 group with TLS and persistent storage for each voter. Give the endpoint a dedicated identity with permission to read and write the prefix `/rivet/quorum/orders/`. Use a distinct group name for each deployment. The endpoint uses the official etcd v3 JSON gateway. [etcd API](https://etcd.io/docs/v3.6/learning/api/) and [JSON gateway](https://etcd.io/docs/v3.6/dev-guide/api_grpc_gateway/).

Start a private `rivet-server` process with these environment settings. The worker starts with empty volatile storage. Both commands use the same worker password file.

| Environment setting | Example |
| --- | --- |
| `RIVET_QUORUM_WORKER` | `1` |
| `RIVET_REDIS_BIND` | `127.0.0.1:16379` |
| `RIVET_NATIVE_BIND` | `127.0.0.1:16380` |
| `RIVET_PASSWORD_FILE` | `/run/secrets/worker` |

Build the endpoint with `cargo build --release -p rivet-ha --bin rivet-quorum` and install `target/release/rivet-quorum` next to `rivet-server`. It is a single native executable with a built-in TLS stack and no runtime dependencies. Start it with the same flags on Linux and Windows.

```sh
rivet-quorum --group orders --worker-port 16380 \
  --worker-password-file /run/secrets/worker \
  --etcd https://etcd-a:2379 --etcd https://etcd-b:2379 --etcd https://etcd-c:2379 \
  --etcd-ca /etc/rivet/etcd-ca.pem --etcd-cert /etc/rivet/etcd-client.pem \
  --etcd-key /run/secrets/etcd-client.key --etcd-token-file /run/secrets/etcd-token \
  --host 0.0.0.0 --port 6379 --password-file /run/secrets/quorum-client \
  --tls-cert /etc/rivet/quorum.pem --tls-key /run/secrets/quorum.key
```

A listener on an address other than loopback requires `--password-file`. `--tls-cert` and `--tls-key` enable TLS for clients. `--etcd` accepts plain `http` or `https` endpoints and can be repeated; the endpoint fails over between them and refuses endpoints that report different cluster IDs. `--etcd-ca` replaces the system roots for etcd certificates, `--etcd-cert` and `--etcd-key` present a client certificate, and `--etcd-token-file` sends its content as the etcd `Authorization` token. With etcd authentication enabled, the JSON gateway rejects client certificates that carry a common name, so pair a token with a certificate whose subject has no CN. `--etcd-timeout` bounds each etcd request in seconds and defaults to 2.

Only the quorum endpoint serves application traffic. Each endpoint in a group owns a separate private worker. The RESP2 endpoint serves data commands for strings, lists, hashes, sets, sorted sets, streams and supported modules. `SELECT` chooses one of 16 databases. `MULTI` and `EXEC` commit a transaction in one database. `MULTI ROLLBACK` discards its changes on a command error. The mode excludes subscriptions, scripts, namespaces, administration, blocking waits and process-local revision cursors. `RVQUORUMREV` returns the stable group identity and latest committed revision. Client authentication uses one dedicated password.

Workers in a group must use compatible RIVET object encodings. Transactions support up to 64 changed keys, 1,024 requests and 1 MiB of input. The etcd JSON transaction has a 1,450,000-byte budget including key and event copies, base64 encoding and metadata. Oversized writes fail before proposal. The group keeps the latest 4,096 transaction records and a current image for each key. A worker behind this window starts from a fresh materialization. etcd manages MVCC compaction and storage quotas separately.

Reads and writes require an available etcd majority. A transport failure can leave a client uncertain whether its request committed. Retrying an increment after a disconnect creates a new operation. Use conditional writes or an application transaction identifier when retrying a non-idempotent request.

## Verify a partition

```sh
cargo build -p rivet-ha
python tests/verify_quorum.py --server target/debug/rivet-server
```

The driver needs Podman and the Python `redis` package. It starts `rivet-quorum` from the directory of `--server`, or from `RIVET_BIN_DIR` when that is set, and runs on Linux and Windows. The fixture starts three isolated etcd processes and removes the elected leader's peer network while preserving its client network. It checks that the majority can commit, restores communication and kills the elected leader. It also tests concurrent increments, rollback, module postimages and recovery of an empty worker.
