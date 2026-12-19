use crate::grpc::proto;
use crate::input::encode_base64;
use rivet_wire::rvt1::Value;
use serde_json::{Value as Json, json};
use std::cmp::Ordering;

pub const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

fn rank(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Int(_) => 1,
        Value::Bulk(_) => 2,
        Value::Status(_) => 3,
        Value::Error(_) => 4,
        Value::Array(_) | Value::Push(_) => 5,
        Value::Map(_) => 6,
        Value::Set(_) => 7,
    }
}

fn python_order(left: &Value, right: &Value) -> Ordering {
    rank(left)
        .cmp(&rank(right))
        .then_with(|| match (left, right) {
            (Value::Int(a), Value::Int(b)) => a.cmp(b),
            (Value::Bulk(a), Value::Bulk(b)) => a.cmp(b),
            (Value::Status(a), Value::Status(b)) | (Value::Error(a), Value::Error(b)) => a.cmp(b),
            _ => Ordering::Equal,
        })
}

pub fn sorted_members(items: &[Value]) -> Vec<&Value> {
    let mut members: Vec<&Value> = items.iter().collect();
    members.sort_by(|a, b| python_order(a, b));
    members.dedup_by(|a, b| a == b);
    members
}

pub fn json_value(value: &Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Status(text) => Json::String(text.clone()),
        Value::Error(text) => json!({ "error": text }),
        Value::Int(number) if number.unsigned_abs() > MAX_SAFE_INTEGER => {
            json!({ "integer": number.to_string() })
        }
        Value::Int(number) => Json::from(*number),
        Value::Bulk(data) => json!({ "bytes": encode_base64(data) }),
        Value::Array(items) | Value::Push(items) => {
            Json::Array(items.iter().map(json_value).collect())
        }
        Value::Map(pairs) => json!({
            "map": pairs
                .iter()
                .map(|(key, value)| json!([json_value(key), json_value(value)]))
                .collect::<Vec<_>>()
        }),
        Value::Set(items) => json!({
            "set": sorted_members(items).into_iter().map(json_value).collect::<Vec<_>>()
        }),
    }
}

pub fn proto_value(value: &Value) -> proto::Value {
    use proto::value::Data;
    let data = match value {
        Value::Null => Data::NullValue(true),
        Value::Status(text) => Data::Text(text.clone()),
        Value::Error(text) => Data::Error(text.clone()),
        Value::Int(number) => Data::Integer(*number),
        Value::Bulk(data) => Data::Bulk(data.to_vec()),
        Value::Array(items) | Value::Push(items) => Data::List(proto::Values {
            items: items.iter().map(proto_value).collect(),
        }),
        Value::Set(items) => Data::Set(proto::Values {
            items: items.iter().map(proto_value).collect(),
        }),
        Value::Map(pairs) => Data::Mapping(proto::Pairs {
            entries: pairs
                .iter()
                .map(|(key, value)| proto::Pair {
                    key: Some(proto_value(key)),
                    value: Some(proto_value(value)),
                })
                .collect(),
        }),
    };
    proto::Value { data: Some(data) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use proto::value::Data;

    fn bulk(data: &[u8]) -> Value {
        Value::Bulk(Bytes::copy_from_slice(data))
    }

    #[test]
    fn encodes_scalars() {
        assert_eq!(json_value(&Value::Null), Json::Null);
        assert_eq!(json_value(&Value::Status("OK".into())), json!("OK"));
        assert_eq!(json_value(&bulk(b"\x00\xff")), json!({"bytes": "AP8="}));
        assert_eq!(json_value(&Value::Int(1)), json!(1));
        assert_eq!(
            json_value(&Value::Error("ERR value".into())),
            json!({"error": "ERR value"})
        );
    }

    #[test]
    fn encodes_integers_beyond_the_javascript_safe_range() {
        let limit = MAX_SAFE_INTEGER as i64;
        assert_eq!(json_value(&Value::Int(limit)), json!(9007199254740991i64));
        assert_eq!(json_value(&Value::Int(-limit)), json!(-9007199254740991i64));
        assert_eq!(
            json_value(&Value::Int(limit + 1)),
            json!({"integer": "9007199254740992"})
        );
        assert_eq!(
            json_value(&Value::Int(-limit - 1)),
            json!({"integer": "-9007199254740992"})
        );
        assert_eq!(
            json_value(&Value::Int(i64::MIN)),
            json!({"integer": "-9223372036854775808"})
        );
    }

    #[test]
    fn encodes_collections() {
        let map = Value::Map(vec![(bulk(b"b"), bulk(b"2")), (bulk(b"a"), Value::Int(1))]);
        assert_eq!(
            json_value(&map),
            json!({"map": [[{"bytes": "Yg=="}, {"bytes": "Mg=="}], [{"bytes": "YQ=="}, 1]]})
        );
        let set = Value::Set(vec![bulk(b"z"), bulk(b"a"), bulk(b"m"), bulk(b"a")]);
        assert_eq!(
            json_value(&set),
            json!({"set": [{"bytes": "YQ=="}, {"bytes": "bQ=="}, {"bytes": "eg=="}]})
        );
        let list = Value::Array(vec![bulk(b"x"), Value::Null, Value::Array(vec![])]);
        assert_eq!(json_value(&list), json!([{"bytes": "eA=="}, null, []]));
        let push = Value::Push(vec![Value::Status("message".into())]);
        assert_eq!(json_value(&push), json!(["message"]));
    }

    #[test]
    fn serializes_compactly_like_fastapi() {
        let value = Value::Array(vec![Value::Status("é\u{1}".into()), Value::Int(2)]);
        assert_eq!(
            serde_json::to_string(&json_value(&value)).unwrap(),
            "[\"é\\u0001\",2]"
        );
    }

    #[test]
    fn sorts_mixed_sets_deterministically() {
        let set = [bulk(b"b"), Value::Int(3), bulk(b"a"), Value::Int(-1)];
        let sorted: Vec<_> = sorted_members(&set).into_iter().cloned().collect();
        assert_eq!(
            sorted,
            vec![Value::Int(-1), Value::Int(3), bulk(b"a"), bulk(b"b")]
        );
    }

    #[test]
    fn converts_to_protobuf() {
        assert_eq!(proto_value(&Value::Null).data, Some(Data::NullValue(true)));
        assert_eq!(
            proto_value(&Value::Int(i64::MAX)).data,
            Some(Data::Integer(i64::MAX))
        );
        assert_eq!(
            proto_value(&Value::Status("PONG".into())).data,
            Some(Data::Text("PONG".into()))
        );
        assert_eq!(
            proto_value(&Value::Array(vec![])).data,
            Some(Data::List(proto::Values { items: vec![] }))
        );
        let map = proto_value(&Value::Map(vec![(bulk(b"k"), Value::Error("E".into()))]));
        let Some(Data::Mapping(pairs)) = map.data else {
            panic!("expected a mapping");
        };
        assert_eq!(
            pairs.entries[0].key.as_ref().unwrap().data,
            Some(Data::Bulk(b"k".to_vec()))
        );
        assert_eq!(
            pairs.entries[0].value.as_ref().unwrap().data,
            Some(Data::Error("E".into()))
        );
        let set = proto_value(&Value::Set(vec![bulk(b"z"), bulk(b"a")]));
        assert_eq!(
            set.data,
            Some(Data::Set(proto::Values {
                items: vec![proto_value(&bulk(b"z")), proto_value(&bulk(b"a"))]
            }))
        );
    }
}
