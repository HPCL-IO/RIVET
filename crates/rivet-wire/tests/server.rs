use rivet_wire::{
    args, resp,
    rvt1::{Client, Endpoint, Error, Value},
};
use std::{
    net::TcpListener,
    process::{Child, Command, Stdio},
    time::Duration,
};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn exchanges_commands_with_a_server() {
    let Ok(binary) = std::env::var("RIVET_SERVER") else {
        return;
    };
    let (redis, native) = (free_port(), free_port());
    let _server = Server(
        Command::new(binary)
            .env("RIVET_REDIS_BIND", format!("127.0.0.1:{redis}"))
            .env("RIVET_NATIVE_BIND", format!("127.0.0.1:{native}"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let endpoint = Endpoint::new("127.0.0.1", native);
    let mut client = None;
    for _ in 0..200 {
        if let Ok(mut c) = Client::connect(&endpoint).await
            && c.call("PING", &[]).await.is_ok()
        {
            client = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut client = client.expect("server did not start");
    let start = client.cursor().await.unwrap();
    assert_eq!(
        client.call("SET", &args![b"k", "v"]).await.unwrap(),
        Value::Status("OK".into())
    );
    assert_eq!(
        client.call("GET", &args![b"k"]).await.unwrap(),
        Value::Bulk("v".into())
    );
    assert!(matches!(
        client.call("INCR", &args![b"k"]).await,
        Err(Error::Server(_))
    ));
    let (cursor, rows) = client.changes(&start, 16, None).await.unwrap();
    assert_eq!(cursor.revision, start.revision + 1);
    assert_eq!(rows.len(), 1);
    let (snap, values) = client.snapshot().await.unwrap();
    assert_eq!(snap, cursor);
    assert!(values.pairs().is_some_and(|p| p.len() == 1));
    let mut redis = resp::Client::connect(&Endpoint::new("127.0.0.1", redis))
        .await
        .unwrap();
    assert_eq!(
        redis.call(&["GET", "k"]).await.unwrap(),
        Value::Bulk("v".into())
    );
    let replies = redis
        .pipeline(&[vec!["INCR", "n"], vec!["INCR", "k"], vec!["HELLO", "3"]])
        .await
        .unwrap();
    assert_eq!(replies[0].as_ref().unwrap(), &Value::Int(1));
    assert!(matches!(replies[1], Err(Error::Server(_))));
    assert!(replies[2].as_ref().unwrap().pairs().is_some());
    assert_eq!(
        redis.call(&["MGET", "k", "missing"]).await.unwrap(),
        Value::Array(vec![Value::Bulk("v".into()), Value::Null])
    );
}
