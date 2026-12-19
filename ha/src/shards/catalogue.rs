use super::{Member, State, Storage, parse_int, sha256_hex};
use crate::{
    Error, Result,
    etcd::{Etcd, EtcdArgs, Image, RETENTION, b64, pack, truthy, upper},
    token_hex,
};
use serde_json::{Value, json};
use std::sync::Arc;

pub type Delivery = (usize, Vec<Image>);

pub struct Catalogue {
    etcd: Etcd,
    head: Vec<u8>,
    count: usize,
    fingerprint: String,
    storage: Arc<Storage>,
}

impl Catalogue {
    pub fn prefix(group: &str) -> Vec<u8> {
        [b"/rivet/shards/".as_slice(), group.as_bytes(), b"/"].concat()
    }

    pub fn fingerprint(members: &[Member], identity: &str) -> String {
        let listed: Vec<Value> = members
            .iter()
            .map(|member| json!([member.name, member.host, member.port]))
            .collect();
        sha256_hex(&pack(&json!([listed, identity])))
    }

    pub fn new(args: &EtcdArgs, members: &[Member], storage: Arc<Storage>) -> Result<Self> {
        let etcd = Etcd::new(args, Self::prefix(&args.group))?;
        Ok(Self {
            head: etcd.key(b"head"),
            count: members.len(),
            fingerprint: Self::fingerprint(members, storage.identity()),
            etcd,
            storage,
        })
    }

    pub fn etcd(&self) -> &Etcd {
        &self.etcd
    }

    pub fn head_key(&self) -> &[u8] {
        &self.head
    }

    pub fn event(&self, seq: u64) -> Vec<u8> {
        self.etcd.event(seq)
    }

    pub fn volume_key(&self, member: usize) -> Vec<u8> {
        self.etcd.key(format!("volumes/{member}").as_bytes())
    }

    pub fn checkpoint(&self, member: usize) -> Vec<u8> {
        self.etcd.key(format!("applied/{member}").as_bytes())
    }

    pub fn inbox(&self, member: usize) -> Vec<u8> {
        self.etcd.key(format!("in/{member}/").as_bytes())
    }

    pub fn delivery(&self, member: usize, seq: u64) -> Vec<u8> {
        [self.inbox(member), format!("{seq:020}").into_bytes()].concat()
    }

    pub fn staged(&self, id: &str) -> Vec<u8> {
        self.etcd.key(format!("staged/{id}/").as_bytes())
    }

    pub fn cas_request(key: &[u8], previous: Option<&[u8]>, operations: Vec<Value>) -> Value {
        let compare = match previous {
            None => json!({"key": b64(key), "target": "VERSION", "version": "0"}),
            Some(previous) => json!({"key": b64(key), "target": "VALUE", "value": b64(previous)}),
        };
        json!({"compare": [compare], "success": operations})
    }

    pub async fn cas(
        &self,
        key: &[u8],
        previous: Option<&[u8]>,
        operations: Vec<Value>,
    ) -> Result<bool> {
        let request = Self::cas_request(key, previous, operations);
        let result = self.etcd.call("txn", &request).await?;
        Ok(truthy(result.get("succeeded")))
    }

    pub async fn state(&self) -> Result<(State, Vec<u8>, i64)> {
        let (mut encoded, mut revision) = self.etcd.entry(&self.head).await?;
        if encoded.is_none() {
            let fresh = pack(&State::fresh(&token_hex(), self.count, &self.fingerprint));
            self.cas(&self.head, None, vec![Etcd::put(&self.head, &fresh)])
                .await?;
            (encoded, revision) = self.etcd.entry(&self.head).await?;
        }
        let encoded = encoded.ok_or_else(|| Error::unavailable("shard catalogue has no head"))?;
        let state = State::parse(&encoded)?;
        if state.config() != Some(self.fingerprint.as_str()) || state.count() != self.count as u64 {
            return Err(Error::unavailable("shard membership manifest mismatch"));
        }
        Ok((state, encoded, revision))
    }

    pub async fn disk(&self, member: usize, token: &[u8]) -> Result<()> {
        let key = self.volume_key(member);
        let (mut value, _) = self.etcd.entry(&key).await?;
        if value.is_none() {
            self.cas(&key, None, vec![Etcd::put(&key, token)]).await?;
            (value, _) = self.etcd.entry(&key).await?;
        }
        if value.as_deref() != Some(token) {
            return Err(Error::unavailable(
                "the assigned shard requires its original volume",
            ));
        }
        Ok(())
    }

    pub async fn verify_generation(&self, member: usize, generation: u64) -> Result<()> {
        let (remote, _) = self.etcd.entry(&self.checkpoint(member)).await?;
        let acknowledged = match remote.filter(|value| !value.is_empty()) {
            Some(value) => parse_int(&value)?,
            None => 0,
        };
        if acknowledged > i128::from(generation) {
            return Err(Error::unavailable(
                "shard volume is behind its acknowledged durable generation",
            ));
        }
        Ok(())
    }

    pub fn acknowledge_request(&self, member: usize, generation: u64, inbox: &[u8]) -> Value {
        json!({
            "success": [
                Etcd::put(&self.checkpoint(member), generation.to_string().as_bytes()),
                Etcd::remove(inbox),
            ]
        })
    }

    pub async fn acknowledge(&self, member: usize, generation: u64, inbox: &[u8]) -> Result<()> {
        self.etcd
            .call("txn", &self.acknowledge_request(member, generation, inbox))
            .await
            .map(drop)
    }

    pub fn record_plain(nonce: &str, images: &[Image]) -> Vec<u8> {
        let mut sorted = images.to_vec();
        sorted.sort();
        let rows: Vec<Value> = sorted
            .iter()
            .map(|(key, image)| json!([b64(key), image.as_deref().map(b64)]))
            .collect();
        pack(&json!([nonce, rows]))
    }

    pub fn record(&self, seq: u64, nonce: &str, images: &[Image]) -> Vec<u8> {
        self.storage
            .seal(&self.event(seq), &Self::record_plain(nonce, images))
    }

    pub fn joint_request(
        &self,
        previous: &[u8],
        state: &State,
        deliveries: &[Delivery],
        nonce: &str,
    ) -> (Value, Vec<u8>) {
        let seq = state.seq() + 1;
        let all: Vec<Image> = deliveries
            .iter()
            .flat_map(|(_, rows)| rows.iter().cloned())
            .collect();
        let record = self.record(seq, nonce, &all);
        let mut operations = vec![
            Etcd::put(&self.head, &state.encode_with(&[("seq", json!(seq))])),
            Etcd::put(&self.event(seq), &record),
        ];
        for (member, rows) in deliveries {
            let blob = if deliveries.len() == 1 {
                record.clone()
            } else {
                self.record(seq, nonce, rows)
            };
            operations.push(Etcd::put(&self.delivery(*member, seq), &blob));
        }
        if seq > RETENTION {
            operations.push(Etcd::remove(&self.event(seq - RETENTION)));
        }
        (
            Self::cas_request(&self.head, Some(previous), operations),
            record,
        )
    }

    pub async fn store_joint(
        &self,
        previous: &[u8],
        state: &State,
        deliveries: &[Delivery],
        nonce: &str,
    ) -> Result<bool> {
        let (request, record) = self.joint_request(previous, state, deliveries, nonce);
        let result = self.etcd.call("txn", &request).await?;
        if truthy(result.get("succeeded")) {
            return Ok(true);
        }
        let (existing, _) = self.etcd.entry(&self.event(state.seq() + 1)).await?;
        Ok(existing.as_deref() == Some(record.as_slice()))
    }

    pub async fn store_event(
        &self,
        previous: &[u8],
        state: &State,
        member: usize,
        images: Vec<Image>,
        nonce: &str,
    ) -> Result<bool> {
        self.store_joint(previous, state, &[(member, images)], nonce)
            .await
    }

    pub fn switch_request(
        &self,
        previous: &[u8],
        state: &State,
        transfer: Value,
        purge: bool,
        saved: Option<(usize, u64)>,
    ) -> Value {
        let mut operations = vec![Etcd::put(
            &self.head,
            &state.encode_with(&[("move", transfer)]),
        )];
        if let Some((member, generation)) = saved {
            operations.push(Etcd::put(
                &self.checkpoint(member),
                generation.to_string().as_bytes(),
            ));
        }
        if purge && let Some(current) = state.transfer() {
            let prefix = self.staged(&current.id);
            operations.push(json!({
                "request_delete_range": {"key": b64(&prefix), "range_end": b64(&upper(&prefix))}
            }));
        }
        Self::cas_request(&self.head, Some(previous), operations)
    }

    pub async fn switch(
        &self,
        previous: &[u8],
        state: &State,
        transfer: Value,
        purge: bool,
        saved: Option<(usize, u64)>,
    ) -> Result<bool> {
        let request = self.switch_request(previous, state, transfer, purge, saved);
        let result = self.etcd.call("txn", &request).await?;
        Ok(truthy(result.get("succeeded")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use clap::Parser;

    #[derive(Parser)]
    struct Harness {
        #[command(flatten)]
        etcd: EtcdArgs,
    }

    fn members() -> Vec<Member> {
        ["0", "1"]
            .iter()
            .zip([7000u16, 7001])
            .map(|(name, port)| Member {
                name: (*name).to_owned(),
                host: "127.0.0.1".to_owned(),
                port,
            })
            .collect()
    }

    fn catalogue(storage: Storage) -> Catalogue {
        let args =
            Harness::try_parse_from(["t", "--etcd", "http://127.0.0.1:2379", "--group", "g"])
                .unwrap()
                .etcd;
        Catalogue::new(&args, &members(), Arc::new(storage)).unwrap()
    }

    fn image(key: &str, value: Option<&str>) -> Image {
        (
            Bytes::copy_from_slice(key.as_bytes()),
            value.map(|v| Bytes::copy_from_slice(v.as_bytes())),
        )
    }

    fn put_of(operation: &Value) -> (Vec<u8>, Vec<u8>) {
        let put = &operation["request_put"];
        (
            crate::etcd::raw(put["key"].as_str().unwrap()).unwrap(),
            crate::etcd::raw(put["value"].as_str().unwrap()).unwrap(),
        )
    }

    #[test]
    fn fingerprints_membership_like_python() {
        assert_eq!(
            Catalogue::fingerprint(&members(), "plain"),
            "fba51f72e3e40b3de7a8158a2fa3c085232baab70f0ba312aca8fef0823d188c"
        );
        assert_eq!(
            Catalogue::fingerprint(
                &members(),
                "3dd9d9cfe15023d076161dd1a2da82aed8dfffe72c0c6e3a7ebf29fcc01d4b2e"
            ),
            "97249d5329ebedc353c9b1469844fbc3598efa069727b329cbcdf60d9ad89fad"
        );
    }

    #[test]
    fn lays_out_catalogue_keys() {
        let store = catalogue(Storage::plain("g"));
        assert_eq!(Catalogue::prefix("g"), b"/rivet/shards/g/");
        assert_eq!(store.head_key(), b"/rivet/shards/g/head");
        assert_eq!(store.event(3), b"/rivet/shards/g/log/00000000000000000003");
        assert_eq!(store.volume_key(2), b"/rivet/shards/g/volumes/2");
        assert_eq!(store.checkpoint(1), b"/rivet/shards/g/applied/1");
        assert_eq!(store.inbox(0), b"/rivet/shards/g/in/0/");
        assert_eq!(
            store.delivery(0, 12),
            b"/rivet/shards/g/in/0/00000000000000000012"
        );
        assert_eq!(store.staged("abc"), b"/rivet/shards/g/staged/abc/");
    }

    #[test]
    fn encodes_change_records_like_python() {
        assert_eq!(
            Catalogue::record_plain("n", &[image("key", Some("img")), image("f", None)]),
            b"[\"n\",[[\"Zg==\",null],[\"a2V5\",\"aW1n\"]]]"
        );
    }

    #[test]
    fn builds_cas_requests() {
        assert_eq!(
            pack(&Catalogue::cas_request(b"k", None, vec![])),
            b"{\"compare\":[{\"key\":\"aw==\",\"target\":\"VERSION\",\"version\":\"0\"}],\"success\":[]}"
        );
        assert_eq!(
            pack(&Catalogue::cas_request(b"k", Some(b"v"), vec![json!(1)])),
            b"{\"compare\":[{\"key\":\"aw==\",\"target\":\"VALUE\",\"value\":\"dg==\"}],\"success\":[1]}"
        );
    }

    #[test]
    fn builds_joint_commits_with_deliveries() {
        let store = catalogue(Storage::plain("g"));
        let head = pack(&State::fresh("e", 2, "c"));
        let state = State::parse(&head).unwrap();
        let single = vec![(1, vec![image("b", Some("2")), image("a", None)])];
        let (request, record) = store.joint_request(&head, &state, &single, "n");
        assert_eq!(record, b"[\"n\",[[\"YQ==\",null],[\"Yg==\",\"Mg==\"]]]");
        assert_eq!(request["compare"][0]["value"], b64(&head).as_str());
        let operations = request["success"].as_array().unwrap();
        assert_eq!(operations.len(), 3);
        assert_eq!(
            put_of(&operations[0]),
            (
                store.head_key().to_vec(),
                b"{\"epoch\":\"e\",\"seq\":1,\"routes\":{},\"move\":null,\"count\":2,\"config\":\"c\"}"
                    .to_vec()
            )
        );
        assert_eq!(put_of(&operations[1]), (store.event(1), record.clone()));
        assert_eq!(put_of(&operations[2]), (store.delivery(1, 1), record));
        let joint = vec![
            (1, vec![image("b", Some("2"))]),
            (0, vec![image("a", Some("1"))]),
        ];
        let (request, record) = store.joint_request(&head, &state, &joint, "n");
        let operations = request["success"].as_array().unwrap();
        assert_eq!(operations.len(), 4);
        assert_eq!(record, b"[\"n\",[[\"YQ==\",\"MQ==\"],[\"Yg==\",\"Mg==\"]]]");
        assert_eq!(
            put_of(&operations[2]),
            (
                store.delivery(1, 1),
                b"[\"n\",[[\"Yg==\",\"Mg==\"]]]".to_vec()
            )
        );
        assert_eq!(
            put_of(&operations[3]),
            (
                store.delivery(0, 1),
                b"[\"n\",[[\"YQ==\",\"MQ==\"]]]".to_vec()
            )
        );
        let late = state.with(&[("seq", json!(RETENTION))]).unwrap();
        let (request, _) = store.joint_request(&head, &late, &single, "n");
        let operations = request["success"].as_array().unwrap();
        assert_eq!(
            operations[3]["request_delete_range"]["key"],
            b64(&store.event(1)).as_str()
        );
    }

    #[test]
    fn seals_records_with_the_event_purpose() {
        let storage = Storage::with_key("g", &[7; 32]).unwrap();
        let store = catalogue(Storage::with_key("g", &[7; 32]).unwrap());
        let sealed = store.record(4, "n", &[image("k", Some("v"))]);
        assert_eq!(
            storage.open(&store.event(4), &sealed).unwrap(),
            b"[\"n\",[[\"aw==\",\"dg==\"]]]"
        );
        assert!(storage.open(&store.event(5), &sealed).is_err());
    }

    #[test]
    fn builds_switches_and_acknowledgements() {
        let store = catalogue(Storage::plain("g"));
        let head = b"{\"epoch\":\"e\",\"seq\":3,\"routes\":{},\"move\":{\"id\":\"m\",\"slot\":1,\"source\":0,\"target\":1,\"phase\":\"cleanup\"},\"count\":2,\"config\":\"c\"}";
        let state = State::parse(head).unwrap();
        let request = store.switch_request(head, &state, Value::Null, true, Some((0, 9)));
        let operations = request["success"].as_array().unwrap();
        assert_eq!(
            put_of(&operations[0]).1,
            b"{\"epoch\":\"e\",\"seq\":3,\"routes\":{},\"move\":null,\"count\":2,\"config\":\"c\"}"
        );
        assert_eq!(put_of(&operations[1]), (store.checkpoint(0), b"9".to_vec()));
        assert_eq!(
            pack(&operations[2]),
            format!(
                "{{\"request_delete_range\":{{\"key\":\"{}\",\"range_end\":\"{}\"}}}}",
                b64(b"/rivet/shards/g/staged/m/"),
                b64(b"/rivet/shards/g/staged/m0")
            )
            .into_bytes()
        );
        let request = store.switch_request(head, &state, json!({"id": "x"}), false, None);
        assert_eq!(request["success"].as_array().unwrap().len(), 1);
        let ack = store.acknowledge_request(2, 5, b"inbox-key");
        assert!(ack.get("compare").is_none());
        assert_eq!(
            put_of(&ack["success"][0]),
            (store.checkpoint(2), b"5".to_vec())
        );
        assert_eq!(
            ack["success"][1]["request_delete_range"]["key"],
            b64(b"inbox-key").as_str()
        );
    }
}
