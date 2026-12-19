# Server gateways

Run a RIVET server with its RVT/1 listener enabled. Build the HTTP and gRPC gateway and start it.

```sh
cargo build --release -p rivet-gateway
target/release/rivet-gateway --host 127.0.0.1 --port 8080 --grpc 127.0.0.1:50051
```

The `rivet-gateway` binary embeds the console page and the gRPC schema from [rivet.proto](rivet.proto). It needs no other runtime files.

Open `http://127.0.0.1:8080/` for the key explorer. The console reads the key revision and uses it as a condition when saving an edit. The `/docs` page describes the HTTP API. Machine-readable OpenAPI is available at `/openapi.json`. HTTP Basic credentials and gRPC `authorization` metadata are passed to the upstream server for each operation. Use `--cert` and `--key` to serve HTTPS, secure WebSockets and gRPC with TLS.

| Endpoint | Operation |
| --- | --- |
| `POST /v1/databases/{db}/execute` | One stateless command with base64 arguments |
| `POST /v1/databases/{db}/transactions` | Multiple commands on one session, with rollback enabled by default |
| `GET /v1/databases/{db}/snapshot?pattern=...` | A consistent snapshot and its continuation cursor |
| `WS /v1/databases/{db}/watch?pattern=...` | Initial snapshot and changes, or resume with `epoch` and `revision` |
| `GET /metrics` | Prometheus counters and gauges from the upstream `INFO` reply |
| `rivet.v1.Store` | gRPC Execute, Transact and streaming Watch |

The HTTP reply encodes binary values as `{"bytes":"<base64>"}`, maps as key/value pairs, sets as a list under `set`, and integers outside the JavaScript safe range as `{"integer":"<decimal>"}`. Snapshot and event cursors always carry a decimal revision string. A retained-history gap returns an error so a consumer can choose when to take a new snapshot. The gRPC schema is in [rivet.proto](rivet.proto).

| Environment variable | Purpose |
| --- | --- |
| `RIVET_GATEWAY_UPSTREAM_HOST`, `RIVET_GATEWAY_UPSTREAM_PORT` | RVT/1 upstream, default `127.0.0.1:6380` |
| `RIVET_GATEWAY_TIMEOUT` | Upstream socket timeout, default 10 seconds |
| `RIVET_GATEWAY_UPSTREAM_TLS=1`, `RIVET_GATEWAY_UPSTREAM_CA` | Validate the upstream server certificate and hostname |
| `RIVET_GATEWAY_UPSTREAM_CERT`, `RIVET_GATEWAY_UPSTREAM_KEY` | Optional client certificate and key |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Destination for HTTP request, command and transaction spans over OTLP/HTTP |
| `OTEL_SERVICE_NAME` | Trace service name, default `rivet-gateway` |

### Memcached

```sh
cargo build --release -p rivet-memcached
target/release/rivet-memcached --host 127.0.0.1 --port 11211 --database 15
```

Reserve the selected database for the cache. `flush_all` clears the entire selected database. Delayed flush deadlines are stored alongside the data and applied on the next cache request after the deadline. Items use the upstream TTL, rollback transactions, eviction policy and durability settings. Concurrent writers on different gateway processes use upstream WATCH and EXEC to arbitrate changes. Classic text and binary clients can share item values, flags and CAS tokens.

The listener serves TCP and accepts TLS with `--cert` and `--key` (PEM certificate chain and private key). Clients share the gateway's configured upstream identity. Bind the listener to a trusted application interface. Use `RIVET_MEMCACHED_USER` and `RIVET_MEMCACHED_PASSWORD_FILE` for the upstream account. The same upstream host, port, TLS and timeout variables as the HTTP gateway apply. The listener defaults to loopback, a 1 MiB item limit and 256 simultaneous connections. Connections beyond `--max-connections` are closed on accept, and idle clients are disconnected after 90 seconds.

Supported commands include get/gets, gat/gats, set/add/replace/cas, append/prepend, delete/touch, incr/decr, stats, version, flush_all and quit. Binary requests preserve their opaque token and support quiet batching, keyed reads and NOOP. The stats endpoint reports counters from the listener process. The compatibility checks exercise the [text protocol](https://docs.memcached.org/protocols/basic/) and [binary protocol](https://docs.memcached.org/protocols/binary/).

The meta text interface supports `mg`, `ms`, `md`, `ma`, `mn` and `me`. It shares the classic and binary item store, including authentication, expiration, CAS and client flags. Meta requests support conditional reads, supplied CAS tokens, stale marking, recache-winner arbitration, binary keys, opaque tokens and quiet pipelines. The `me` debug response reports the encoded item size and uses slab class zero for RIVET storage. [Meta text protocol](https://docs.memcached.org/protocols/meta/)
