#![cfg(all(feature = "server", feature = "client"))]

use bytes::Bytes;
use rivet_kv::{
    client::NativeClient,
    protocol::{Op, Reply},
    server::{EmbeddedReplica, ReplicaConfig, ReplicationCursor},
};
use std::{
    net::TcpListener,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn local_reads_remain_available_after_disconnect() {
    let ports = (0..2)
        .map(|_| TcpListener::bind(("127.0.0.1", 0)).unwrap())
        .collect::<Vec<_>>();
    let redis = ports[0].local_addr().unwrap();
    let native = ports[1].local_addr().unwrap();
    drop(ports);
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_rivet-server"))
            .env("RIVET_REDIS_BIND", redis.to_string())
            .env("RIVET_NATIVE_BIND", native.to_string())
            .env_remove("RIVET_PASSWORD")
            .env_remove("RIVET_PASSWORD_FILE")
            .env_remove("RIVET_ACL_FILE")
            .env_remove("RIVET_TENANTS_FILE")
            .env_remove("RIVET_REPLICAOF")
            .env_remove("RIVET_SNAPSHOT")
            .env_remove("RIVET_JOURNAL")
            .env_remove("RIVET_CONFIG")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut primary = loop {
        match NativeClient::connect(native) {
            Ok(c) => break c,
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(10)),
            Err(e) => panic!("server did not start: {e}"),
        }
    };
    primary.call(Op::Set, &[b"k", b"initial"]).unwrap();
    let replica = EmbeddedReplica::start(ReplicaConfig {
        primary: Some(("127.0.0.1".into(), redis.port())),
        ..Default::default()
    })
    .unwrap();
    let timeout = Duration::from_secs(10);
    assert!(replica.wait_ready(timeout).unwrap());
    assert!(replica.follow("invalid host", 0).is_err());
    replica.follow("127.0.0.1", redis.port()).unwrap();
    assert_eq!(
        replica.get(0, "k").unwrap(),
        Some(Bytes::from_static(b"initial"))
    );
    primary.call(Op::Set, &[b"k", b"updated"]).unwrap();
    let Reply::Array(cursor) = primary.call(Op::Rvreplrev, &[]).unwrap() else {
        panic!("invalid revision response")
    };
    let [Reply::Bulk(history), Reply::Int(n)] = cursor.as_slice() else {
        panic!("missing revision")
    };
    let cursor = ReplicationCursor {
        history: history.clone(),
        revision: *n as u64,
    };
    assert!(replica.wait_revision(&cursor, timeout).unwrap());
    assert_eq!(replica.state().cursor, Some(cursor));
    assert!(matches!(
        primary.call(Op::Wait, &[b"1", b"15"]).unwrap(),
        Reply::Int(0)
    ));
    server.0.kill().unwrap();
    server.0.wait().unwrap();
    let end = Instant::now() + timeout;
    while replica.state().connected && Instant::now() < end {
        thread::sleep(Duration::from_millis(10))
    }
    assert!(!replica.state().connected);
    assert_eq!(
        replica.get(0, "k").unwrap(),
        Some(Bytes::from_static(b"updated"))
    );
    assert!(
        replica
            .read(0, Op::Set, &["k".into(), "wrong".into()])
            .is_err()
    );
    assert!(replica.get(16, "private").is_err());
}
