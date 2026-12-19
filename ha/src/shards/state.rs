use super::keys::SLOTS;
use crate::{Error, Result, etcd::pack};
use serde_json::{Map, Value, json};
use std::collections::HashMap;

#[derive(Clone, Debug, PartialEq)]
pub struct Transfer {
    fields: Map<String, Value>,
    pub id: String,
    pub slot: u16,
    pub source: usize,
    pub target: usize,
    pub phase: String,
    pub version: Option<u64>,
    pub digest: Option<String>,
    pub count: Option<u64>,
}

fn index(value: Option<&Value>) -> Option<usize> {
    value?.as_u64().and_then(|n| usize::try_from(n).ok())
}

fn text(value: Option<&Value>) -> Option<String> {
    value?.as_str().map(str::to_owned)
}

pub fn with_fields(fields: &Map<String, Value>, updates: &[(&str, Value)]) -> Map<String, Value> {
    let mut merged = fields.clone();
    for (name, value) in updates {
        merged.insert((*name).to_owned(), value.clone());
    }
    merged
}

impl Transfer {
    pub fn begin(id: String, slot: u16, source: usize, target: usize) -> Value {
        json!({
            "id": id,
            "slot": slot,
            "source": source,
            "target": target,
            "phase": "copy",
            "version": 2,
        })
    }

    fn parse(value: &Value) -> Option<Self> {
        let fields = value.as_object()?;
        Some(Self {
            id: text(fields.get("id"))?,
            slot: fields
                .get("slot")?
                .as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .filter(|n| *n < SLOTS)?,
            source: index(fields.get("source"))?,
            target: index(fields.get("target"))?,
            phase: text(fields.get("phase"))?,
            version: fields.get("version").and_then(Value::as_u64),
            digest: text(fields.get("digest")),
            count: fields.get("count").and_then(Value::as_u64),
            fields: fields.clone(),
        })
    }

    pub fn versioned(&self) -> bool {
        self.version == Some(2)
    }

    pub fn with(&self, updates: &[(&str, Value)]) -> Value {
        Value::Object(with_fields(&self.fields, updates))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct State {
    fields: Map<String, Value>,
    epoch: String,
    seq: u64,
    count: u64,
    routes: HashMap<u16, usize>,
    transfer: Option<Transfer>,
}

fn invalid() -> Error {
    Error::invalid("invalid shard catalogue head")
}

impl State {
    pub fn fresh(epoch: &str, count: usize, config: &str) -> Value {
        json!({
            "epoch": epoch,
            "seq": 0,
            "routes": {},
            "move": null,
            "count": count,
            "config": config,
        })
    }

    pub fn parse(blob: &[u8]) -> Result<Self> {
        let value: Value = serde_json::from_slice(blob).map_err(|_| invalid())?;
        Self::from_fields(value.as_object().ok_or_else(invalid)?.clone())
    }

    fn from_fields(fields: Map<String, Value>) -> Result<Self> {
        let epoch = text(fields.get("epoch")).ok_or_else(invalid)?;
        let seq = fields
            .get("seq")
            .and_then(Value::as_u64)
            .ok_or_else(invalid)?;
        let count = fields
            .get("count")
            .and_then(Value::as_u64)
            .ok_or_else(invalid)?;
        let mut routes = HashMap::new();
        for (name, owner) in fields
            .get("routes")
            .and_then(Value::as_object)
            .ok_or_else(invalid)?
        {
            let owner = index(Some(owner))
                .filter(|owner| (*owner as u64) < count)
                .ok_or_else(invalid)?;
            if let Ok(number) = name.parse::<u16>()
                && number.to_string() == *name
            {
                routes.insert(number, owner);
            }
        }
        let transfer = match fields.get("move") {
            None | Some(Value::Null) => None,
            Some(value) => Some(Transfer::parse(value).ok_or_else(invalid)?),
        };
        Ok(Self {
            fields,
            epoch,
            seq,
            count,
            routes,
            transfer,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        pack(&Value::Object(self.fields.clone()))
    }

    pub fn epoch(&self) -> &str {
        &self.epoch
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn config(&self) -> Option<&str> {
        self.fields.get("config").and_then(Value::as_str)
    }

    pub fn owner(&self, number: u16) -> usize {
        self.routes.get(&number).copied().unwrap_or_else(|| {
            usize::try_from(u64::from(number) * self.count / u64::from(SLOTS)).unwrap_or(usize::MAX)
        })
    }

    pub fn transfer(&self) -> Option<&Transfer> {
        self.transfer.as_ref()
    }

    pub fn routes(&self) -> Map<String, Value> {
        self.fields
            .get("routes")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default()
    }

    pub fn with(&self, updates: &[(&str, Value)]) -> Result<Self> {
        Self::from_fields(with_fields(&self.fields, updates))
    }

    pub fn encode_with(&self, updates: &[(&str, Value)]) -> Vec<u8> {
        pack(&Value::Object(with_fields(&self.fields, updates)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEAD: &[u8] = b"{\"epoch\":\"e\",\"seq\":5,\"routes\":{\"100\":2,\"0100\":1},\"move\":{\"id\":\"m\",\"slot\":7,\"source\":0,\"target\":1,\"phase\":\"copy\",\"version\":2},\"count\":3,\"config\":\"c\"}";

    #[test]
    fn creates_fresh_heads_like_python() {
        assert_eq!(
            pack(&State::fresh("e", 3, "c")),
            b"{\"epoch\":\"e\",\"seq\":0,\"routes\":{},\"move\":null,\"count\":3,\"config\":\"c\"}"
        );
        let state = State::parse(&pack(&State::fresh("e", 3, "c"))).unwrap();
        assert_eq!(
            (state.epoch(), state.seq(), state.config()),
            ("e", 0, Some("c"))
        );
        assert!(state.transfer().is_none());
    }

    #[test]
    fn round_trips_heads_byte_for_byte() {
        let state = State::parse(HEAD).unwrap();
        assert_eq!(state.encode(), HEAD);
        assert_eq!(state.seq(), 5);
        let transfer = state.transfer().unwrap();
        assert_eq!(
            (
                transfer.slot,
                transfer.source,
                transfer.target,
                transfer.phase.as_str()
            ),
            (7, 0, 1, "copy")
        );
        assert!(transfer.versioned());
        assert_eq!(
            pack(&transfer.with(&[
                ("phase", json!("receive")),
                ("digest", json!("d")),
                ("count", json!(2))
            ])),
            b"{\"id\":\"m\",\"slot\":7,\"source\":0,\"target\":1,\"phase\":\"receive\",\"version\":2,\"digest\":\"d\",\"count\":2}"
        );
        assert_eq!(
            state.encode_with(&[("seq", json!(6))]),
            String::from_utf8_lossy(HEAD)
                .replace("\"seq\":5", "\"seq\":6")
                .into_bytes()
        );
        assert_eq!(
            state.encode_with(&[("move", Value::Null)]),
            b"{\"epoch\":\"e\",\"seq\":5,\"routes\":{\"100\":2,\"0100\":1},\"move\":null,\"count\":3,\"config\":\"c\"}"
        );
    }

    #[test]
    fn computes_owners_like_python() {
        let state = State::parse(HEAD).unwrap();
        assert_eq!(state.owner(0), 0);
        assert_eq!(state.owner(5461), 0);
        assert_eq!(state.owner(5462), 1);
        assert_eq!(state.owner(10922), 1);
        assert_eq!(state.owner(10923), 2);
        assert_eq!(state.owner(16383), 2);
        assert_eq!(state.owner(100), 2);
        assert_eq!((0..SLOTS).filter(|n| state.owner(*n) == 0).count(), 5461);
    }

    #[test]
    fn edits_routes_preserving_insertion_order() {
        let state = State::parse(HEAD).unwrap();
        let mut routes = state.routes();
        routes.shift_remove("100");
        routes.insert("9".into(), json!(0));
        let moved = state
            .with(&[("routes", Value::Object(routes)), ("move", Value::Null)])
            .unwrap();
        assert_eq!(
            moved.encode(),
            b"{\"epoch\":\"e\",\"seq\":5,\"routes\":{\"0100\":1,\"9\":0},\"move\":null,\"count\":3,\"config\":\"c\"}"
        );
        assert_eq!(moved.owner(9), 0);
        assert_eq!(moved.owner(100), 0);
    }

    #[test]
    fn rejects_malformed_heads() {
        for bad in [
            &b"[]"[..],
            b"{",
            b"{\"seq\":0,\"routes\":{},\"count\":1}",
            b"{\"epoch\":\"e\",\"seq\":-1,\"routes\":{},\"count\":1}",
            b"{\"epoch\":\"e\",\"seq\":0,\"routes\":{\"1\":\"x\"},\"count\":1}",
            b"{\"epoch\":\"e\",\"seq\":0,\"routes\":{},\"count\":1,\"move\":{\"id\":\"m\"}}",
        ] {
            assert!(State::parse(bad).is_err());
        }
    }
}
