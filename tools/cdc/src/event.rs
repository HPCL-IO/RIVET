use crate::json::{integer, quote, sha256_hex};
use anyhow::{Result, anyhow, bail};
use base64::{Engine, engine::general_purpose::STANDARD};
use rivet_wire::rvt1::Value;
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    SnapshotBegin,
    SnapshotRow,
    SnapshotEnd,
    Put,
    Delete,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::SnapshotBegin => "snapshot_begin",
            Self::SnapshotRow => "snapshot_row",
            Self::SnapshotEnd => "snapshot_end",
            Self::Put => "put",
            Self::Delete => "delete",
        }
    }
}

pub struct Scope<'a> {
    pub source: &'a str,
    pub database: u8,
    pub pattern: &'a str,
}

#[derive(Debug)]
pub struct Event {
    pub id: String,
    pub body: String,
}

pub fn ascii_epoch(epoch: &[u8]) -> Result<&str> {
    if !epoch.is_ascii() {
        bail!("epoch {epoch:?} is not ASCII");
    }
    std::str::from_utf8(epoch).map_err(Into::into)
}

pub fn encoded(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}

impl Scope<'_> {
    pub fn event(
        &self,
        epoch: &str,
        revision: i64,
        kind: Kind,
        entry: Option<(&[u8], &Value)>,
    ) -> Result<Event> {
        let key = entry.map(|(key, _)| encoded(key));
        let mut body = String::with_capacity(160);
        body.push_str("{\"source\":");
        quote(self.source, &mut body);
        body.push_str(",\"database\":");
        integer(self.database, &mut body);
        body.push_str(",\"pattern\":");
        quote(self.pattern, &mut body);
        body.push_str(",\"epoch\":");
        quote(epoch, &mut body);
        body.push_str(",\"revision\":");
        integer(revision, &mut body);
        body.push_str(",\"kind\":");
        quote(kind.name(), &mut body);
        if let (Some(key), Some((_, value))) = (&key, entry) {
            body.push_str(",\"key\":");
            quote(key, &mut body);
            body.push_str(",\"value\":");
            wire_value(value, &mut body)?;
        }
        let mut token = String::with_capacity(160);
        token.push('[');
        quote(self.source, &mut token);
        token.push(',');
        integer(self.database, &mut token);
        token.push(',');
        quote(self.pattern, &mut token);
        token.push(',');
        quote(epoch, &mut token);
        token.push(',');
        integer(revision, &mut token);
        token.push(',');
        quote(kind.name(), &mut token);
        token.push(',');
        match &key {
            Some(key) => quote(key, &mut token),
            None => token.push_str("null"),
        }
        token.push(']');
        let id = sha256_hex(token.as_bytes());
        body.push_str(",\"id\":");
        quote(&id, &mut body);
        body.push('}');
        Ok(Event { id, body })
    }
}

pub fn wire_value(value: &Value, out: &mut String) -> Result<()> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Status(text) => quote(text, out),
        Value::Int(number) => integer(number, out),
        Value::Bulk(bytes) => {
            out.push_str("{\"bytes\":");
            quote(&encoded(bytes), out);
            out.push('}');
        }
        Value::Array(items) | Value::Push(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                wire_value(item, out)?;
            }
            out.push(']');
        }
        Value::Map(pairs) => {
            out.push_str("{\"map\":[");
            for (index, (key, item)) in sorted_entries(pairs)?.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push('[');
                quote(&encoded(key), out);
                out.push(',');
                wire_value(item, out)?;
                out.push(']');
            }
            out.push_str("]}");
        }
        Value::Set(items) => {
            out.push_str("{\"set\":[");
            for (index, item) in sorted_members(items)?.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                wire_value(item, out)?;
            }
            out.push_str("]}");
        }
        Value::Error(text) => bail!("server error {text:?} inside a value cannot be encoded"),
    }
    Ok(())
}

pub fn sorted_entries(pairs: &[(Value, Value)]) -> Result<Vec<(&[u8], &Value)>> {
    let mut entries = pairs
        .iter()
        .map(|(key, value)| match key {
            Value::Bulk(bytes) => Ok((bytes.as_ref(), value)),
            other => Err(anyhow!("map key {other:?} is not a byte string")),
        })
        .collect::<Result<Vec<_>>>()?;
    entries.sort_by(|left, right| left.0.cmp(right.0));
    let mut distinct: Vec<(&[u8], &Value)> = Vec::with_capacity(entries.len());
    for entry in entries {
        match distinct.last_mut() {
            Some(last) if last.0 == entry.0 => *last = entry,
            _ => distinct.push(entry),
        }
    }
    Ok(distinct)
}

fn sorted_members(items: &[Value]) -> Result<Vec<&Value>> {
    let mut members: Vec<&Value> = items.iter().collect();
    let Some(first) = members.first().copied() else {
        return Ok(members);
    };
    for member in &members {
        if !matches!(
            member,
            Value::Null | Value::Status(_) | Value::Int(_) | Value::Bulk(_)
        ) {
            bail!("set member {member:?} is not hashable");
        }
        if std::mem::discriminant(*member) != std::mem::discriminant(first) {
            bail!("set members of different types cannot be ordered");
        }
    }
    if first.is_null() {
        members.truncate(1);
        return Ok(members);
    }
    members.sort_by(|left, right| scalar_order(left, right));
    members.dedup();
    Ok(members)
}

fn scalar_order(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::Bulk(left), Value::Bulk(right)) => left.cmp(right),
        (Value::Int(left), Value::Int(right)) => left.cmp(right),
        (Value::Status(left), Value::Status(right)) => left.cmp(right),
        _ => Ordering::Equal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn bulk(data: &[u8]) -> Value {
        Value::Bulk(Bytes::copy_from_slice(data))
    }

    fn value_json(value: &Value) -> String {
        let mut out = String::new();
        wire_value(value, &mut out).unwrap();
        out
    }

    #[test]
    fn event_ids_match_python() {
        let scope = Scope {
            source: "test",
            database: 0,
            pattern: "data:*",
        };
        let begin = scope.event("e1", 7, Kind::SnapshotBegin, None).unwrap();
        assert_eq!(
            begin.id,
            "85a07cbeb83c1684d5f48e35e385920d40fa532d83f9daac1e37b432dda39aea"
        );
        let row = scope
            .event(
                "e1",
                7,
                Kind::SnapshotRow,
                Some((b"data:b", &bulk(b"\x00"))),
            )
            .unwrap();
        assert_eq!(
            row.body,
            r#"{"source":"test","database":0,"pattern":"data:*","epoch":"e1","revision":7,"kind":"snapshot_row","key":"ZGF0YTpi","value":{"bytes":"AA=="},"id":"5b6551da59463c2b7ded6434d12ab6e61a0a7c740826cb58ba7f178160d60315"}"#
        );
        assert!(ascii_epoch(b"e\xff").is_err());
    }

    #[test]
    fn values_are_sorted_and_deduplicated_like_python() {
        let map = Value::Map(vec![
            (bulk(b"z"), bulk(b"1")),
            (bulk(b"a"), bulk(b"\xff")),
            (bulk(b"z"), Value::Int(2)),
        ]);
        assert_eq!(
            value_json(&map),
            r#"{"map":[["YQ==",{"bytes":"/w=="}],["eg==",2]]}"#
        );
        let set = Value::Set(vec![bulk(b"b"), bulk(b"a"), bulk(b"b")]);
        assert_eq!(
            value_json(&set),
            r#"{"set":[{"bytes":"YQ=="},{"bytes":"Yg=="}]}"#
        );
        let mixed = Value::Set(vec![bulk(b"a"), Value::Int(1)]);
        assert!(wire_value(&mixed, &mut String::new()).is_err());
        assert_eq!(
            value_json(&Value::Set(vec![Value::Null, Value::Null])),
            r#"{"set":[null]}"#
        );
        let list = Value::Array(vec![
            Value::Int(-1),
            Value::Null,
            Value::Status("ok \u{2713}".into()),
            Value::Push(vec![]),
        ]);
        assert_eq!(value_json(&list), r#"[-1,null,"ok \u2713",[]]"#);
        assert!(wire_value(&Value::Error("ERR".into()), &mut String::new()).is_err());
        let bad_key = Value::Map(vec![(Value::Int(1), Value::Null)]);
        assert!(wire_value(&bad_key, &mut String::new()).is_err());
    }
}
