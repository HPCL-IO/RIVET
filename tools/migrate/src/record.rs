use crate::{
    command,
    database::Database,
    error::{Result, invalid},
    json,
    module_dump::{self, FieldValue, ModuleObject, VectorSet},
    reply::{HexFloat, Properties, Reply, Score, bytes_repr, reply_repr},
    stream::StreamState,
};
use bytes::Bytes;
use std::collections::BTreeSet;

pub const READ_KEY: &str = r#"
local k=KEYS[1]
local t=redis.call('TYPE',k).ok
if t=='none' then return {} end
local v
if t=='string' then v=redis.call('GET',k)
elseif t=='hash' then
    local entries=redis.call('HGETALL',k)
    local expires={}
    for pos=1,#entries,512 do
        local fields={}
        for i=pos,math.min(pos+511,#entries),2 do fields[#fields+1]=entries[i] end
        local times=redis.pcall('HPEXPIRETIME',k,'FIELDS',#fields,unpack(fields))
        if times.err then
            if string.find(string.lower(times.err),'unknown') then break end
            return redis.error_reply(times.err)
        end
        for j,at in ipairs(times) do
            if at>=0 then expires[#expires+1]=fields[j] expires[#expires+1]=at end
        end
    end
    v={entries,expires}
elseif t=='set' then v=redis.call('SMEMBERS',k)
elseif t=='list' then v=redis.call('LRANGE',k,0,-1)
elseif t=='zset' then v=redis.call('ZRANGE',k,0,-1,'WITHSCORES')
elseif t=='stream' then v=redis.call('XINFO','STREAM',k,'FULL','COUNT',0)
elseif t=='ReJSON-RL' then v=redis.call('JSON.GET',k)
elseif t=='CMSk-TYPE' or t=='MBbloomCF' or t=='TopK-TYPE' or t=='TDIS-TYPE' or t=='vectorset' then v=redis.call('DUMP',k)
elseif t=='TSDB-TYPE' then v={redis.call('TS.INFO',k),redis.call('TS.RANGE',k,'-','+')}
elseif t=='MBbloom--' then
    v={}
    local pos=0
    repeat
        local part=redis.call('BF.SCANDUMP',k,pos)
        pos=part[1]
        if pos~=0 then v[#v+1]=part end
    until pos==0
else return {t} end
return {t,redis.call('PEXPIRETIME',k),v}
"#;

pub const STRING: &[u8] = b"string";
pub const HASH: &[u8] = b"hash";
pub const SET: &[u8] = b"set";
pub const LIST: &[u8] = b"list";
pub const SORTED_SET: &[u8] = b"zset";
pub const STREAM: &[u8] = b"stream";
pub const JSON: &[u8] = b"ReJSON-RL";
pub const SERIES: &[u8] = b"TSDB-TYPE";
pub const BLOOM: &[u8] = b"MBbloom--";
pub const COUNT_MIN: &[u8] = b"CMSk-TYPE";
pub const CUCKOO: &[u8] = b"MBbloomCF";
pub const TOP_K: &[u8] = b"TopK-TYPE";
pub const DIGEST: &[u8] = b"TDIS-TYPE";
pub const VECTOR_SET: &[u8] = b"vectorset";

pub const DUMPED_KINDS: &[&[u8]] = &[SERIES, BLOOM, COUNT_MIN, CUCKOO, TOP_K, DIGEST, VECTOR_SET];

const TOP_K_HEAP_FIELD: usize = 5;
const TOP_K_BUCKET: usize = 24;
const SERIES_SETTINGS: [&[u8]; 6] = [
    b"retentionTime",
    b"chunkSize",
    b"chunkType",
    b"duplicatePolicy",
    b"ignoreMaxTimeDiff",
    b"labels",
];

#[derive(Clone, Debug, PartialEq)]
pub struct Series {
    pub settings: Vec<Reply>,
    pub max_value_difference: HexFloat,
    pub samples: Vec<(Reply, HexFloat)>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Content {
    Raw(Reply),
    Hash {
        entries: Properties,
        deadlines: Properties,
    },
    Set(BTreeSet<Reply>),
    Sorted(Vec<(Reply, Score)>),
    Stream(StreamState),
    Json(Vec<u8>),
    Series(Series),
    Module(ModuleObject),
    Vectors(VectorSet),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    pub kind: Bytes,
    pub expires: i64,
    pub content: Content,
}

fn replace_with_zeros(buffer: &mut Vec<u8>, start: usize, end: usize, count: usize) {
    let start = start.min(buffer.len());
    let end = end.clamp(start, buffer.len());
    buffer.splice(start..end, std::iter::repeat_n(0, count));
}

fn normalize_top_k(object: &mut ModuleObject) -> Result<()> {
    let field = object
        .fields
        .get_mut(TOP_K_HEAP_FIELD)
        .ok_or_else(|| invalid("list index out of range"))?;
    let FieldValue::Bytes(raw) = &mut field.value else {
        return Err(invalid("TopK heap field is not a byte string"));
    };
    let length = raw.len();
    for offset in (0..length).step_by(TOP_K_BUCKET) {
        replace_with_zeros(raw, offset + 8, offset + 16, 8);
        replace_with_zeros(raw, offset + 20, offset + 24, 4);
    }
    Ok(())
}

fn series(value: &Reply, key: &[u8]) -> Result<Series> {
    let parts = value.expect_list("TS.INFO")?;
    let [info, samples] = parts else {
        return Err(invalid("unexpected time-series reply"));
    };
    let info = Properties::from_reply(info, "TS.INFO")?;
    if !matches!(info.require(b"sourceKey")?, Reply::Nil) || info.require(b"rules")?.is_truthy() {
        return Err(invalid(format!(
            "native time-series snapshot required for compaction links on {}",
            bytes_repr(key)
        )));
    }
    let settings = SERIES_SETTINGS
        .iter()
        .map(|name| info.require(name).cloned())
        .collect::<Result<_>>()?;
    let max_value_difference = HexFloat::new(
        info.require(b"ignoreMaxValDiff")?
            .to_float("ignoreMaxValDiff")?,
    );
    let samples = samples
        .expect_list("TS.RANGE")?
        .iter()
        .map(|sample| match sample.expect_list("TS.RANGE")? {
            [time, value] => Ok((time.clone(), HexFloat::new(value.to_float("TS.RANGE")?))),
            _ => Err(invalid("unexpected time-series sample")),
        })
        .collect::<Result<_>>()?;
    Ok(Series {
        settings,
        max_value_difference,
        samples,
    })
}

fn content(kind: &[u8], value: Reply, key: &[u8]) -> Result<Content> {
    Ok(match kind {
        HASH => {
            let parts = value.expect_list("hash")?;
            let [entries, deadlines] = parts else {
                return Err(invalid("unexpected hash reply"));
            };
            Content::Hash {
                entries: Properties::from_reply(entries, "HGETALL")?,
                deadlines: Properties::from_reply(deadlines, "HPEXPIRETIME")?,
            }
        }
        SET => Content::Set(value.expect_list("SMEMBERS")?.iter().cloned().collect()),
        SORTED_SET => {
            let items = value.expect_list("ZRANGE")?;
            if !items.len().is_multiple_of(2) {
                return Err(invalid("zip() argument 2 is shorter than argument 1"));
            }
            Content::Sorted(
                items
                    .chunks_exact(2)
                    .map(|pair| Ok((pair[0].clone(), Score(pair[1].to_float("ZRANGE")?))))
                    .collect::<Result<_>>()?,
            )
        }
        STREAM => Content::Stream(StreamState::from_info(&value)?),
        JSON => Content::Json(json::canonical(value.expect_data("JSON.GET")?)?),
        SERIES => Content::Series(series(&value, key)?),
        COUNT_MIN | CUCKOO | TOP_K | DIGEST => {
            let mut object = module_dump::fields(value.expect_data("DUMP")?)?;
            if kind == TOP_K {
                normalize_top_k(&mut object)?;
            }
            Content::Module(object)
        }
        VECTOR_SET => Content::Vectors(module_dump::vectors(value.expect_data("DUMP")?)?),
        _ => Content::Raw(value),
    })
}

pub async fn read(database: &mut Database, key: &[u8]) -> Result<Option<Record>> {
    let item = database.call(command!["EVAL", READ_KEY, 1i64, key]).await?;
    let Reply::List(mut parts) = item else {
        return if item.is_truthy() {
            Err(invalid(format!(
                "unexpected reply {} for {}",
                reply_repr(&item),
                bytes_repr(key)
            )))
        } else {
            Ok(None)
        };
    };
    if parts.is_empty() {
        return Ok(None);
    }
    if parts.len() != 3 {
        return Err(invalid(format!(
            "unsupported key type {} for {}",
            reply_repr(&parts[0]),
            bytes_repr(key)
        )));
    }
    let value = parts.pop().unwrap_or(Reply::Nil);
    let expires = parts
        .pop()
        .unwrap_or(Reply::Nil)
        .expect_int("PEXPIRETIME")?;
    let kind = parts
        .pop()
        .unwrap_or(Reply::Nil)
        .expect_data("TYPE")?
        .clone();
    let content = content(&kind, value, key)?;
    Ok(Some(Record {
        kind,
        expires,
        content,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::module_dump::Field;

    fn python_slice_assignment(raw: &[u8]) -> Vec<u8> {
        let mut normalized = raw.to_vec();
        for offset in (0..raw.len()).step_by(TOP_K_BUCKET) {
            replace_with_zeros(&mut normalized, offset + 8, offset + 16, 8);
            replace_with_zeros(&mut normalized, offset + 20, offset + 24, 4);
        }
        normalized
    }

    #[test]
    fn zeroes_top_k_heap_pointers_like_python_slices() {
        let raw: Vec<u8> = (1..=48).collect();
        let normalized = python_slice_assignment(&raw);
        let mut expected = raw.clone();
        for base in [0, 24] {
            expected[base + 8..base + 16].fill(0);
            expected[base + 20..base + 24].fill(0);
        }
        assert_eq!(normalized, expected);
        let partial: Vec<u8> = (1..=34).collect();
        let normalized = python_slice_assignment(&partial);
        let mut expected: Vec<u8> = (1..=24).collect();
        expected[8..16].fill(0);
        expected[20..24].fill(0);
        expected.extend(25..=32);
        expected.extend([0; 8]);
        expected.extend([0; 4]);
        assert_eq!(normalized, expected);
    }

    #[test]
    fn normalizes_the_sixth_top_k_field() {
        let mut object = ModuleObject {
            module: 1,
            fields: (0..6)
                .map(|index| Field {
                    tag: 5,
                    value: FieldValue::Bytes(vec![index as u8 + 1; 24]),
                })
                .collect(),
        };
        normalize_top_k(&mut object).unwrap();
        assert_eq!(object.fields[0].value, FieldValue::Bytes(vec![1; 24]));
        let FieldValue::Bytes(heap) = &object.fields[5].value else {
            panic!("expected bytes");
        };
        assert_eq!(&heap[..8], &[6; 8]);
        assert_eq!(&heap[8..16], &[0; 8]);
        assert_eq!(&heap[16..20], &[6; 4]);
        assert_eq!(&heap[20..24], &[0; 4]);
        object.fields.truncate(5);
        assert!(normalize_top_k(&mut object).is_err());
    }

    #[test]
    fn compares_hashes_and_sorted_sets_like_python() {
        let data = |text: &'static str| Reply::Data(Bytes::from_static(text.as_bytes()));
        let left = content(
            HASH,
            Reply::List(vec![
                Reply::List(vec![data("a"), data("1"), data("b"), data("2")]),
                Reply::List(vec![data("b"), Reply::Int(5)]),
            ]),
            b"k",
        )
        .unwrap();
        let right = content(
            HASH,
            Reply::List(vec![
                Reply::List(vec![data("b"), data("2"), data("a"), data("1")]),
                Reply::List(vec![data("b"), Reply::Int(5)]),
            ]),
            b"k",
        )
        .unwrap();
        assert_eq!(left, right);
        let sorted = |score: &'static str| {
            content(SORTED_SET, Reply::List(vec![data("m"), data(score)]), b"k").unwrap()
        };
        assert_eq!(sorted("1e-10"), sorted("1.0000000000000000e-10"));
        assert_eq!(sorted("3.5"), sorted("3.50"));
        assert_ne!(sorted("3.5"), sorted("3.6"));
        let set = |items: Vec<Reply>| content(SET, Reply::List(items), b"k").unwrap();
        assert_eq!(
            set(vec![data("x"), data("y")]),
            set(vec![data("y"), data("x")])
        );
    }

    #[test]
    fn rejects_linked_time_series() {
        let data = |text: &'static str| Reply::Data(Bytes::from_static(text.as_bytes()));
        let info = |source: Reply, rules: Reply| {
            Reply::List(vec![
                data("sourceKey"),
                source,
                data("rules"),
                rules,
                data("retentionTime"),
                Reply::Int(0),
                data("chunkSize"),
                Reply::Int(4096),
                data("chunkType"),
                data("compressed"),
                data("duplicatePolicy"),
                Reply::Nil,
                data("ignoreMaxTimeDiff"),
                Reply::Int(0),
                data("ignoreMaxValDiff"),
                data("0"),
                data("labels"),
                Reply::List(vec![]),
            ])
        };
        let samples = Reply::List(vec![Reply::List(vec![Reply::Int(1), data("2.5")])]);
        let plain = series(
            &Reply::List(vec![info(Reply::Nil, Reply::List(vec![])), samples.clone()]),
            b"ts",
        )
        .unwrap();
        assert_eq!(plain.samples, vec![(Reply::Int(1), HexFloat::new(2.5))]);
        let linked = series(
            &Reply::List(vec![
                info(data("other"), Reply::List(vec![])),
                samples.clone(),
            ]),
            b"ts",
        );
        assert_eq!(
            linked.unwrap_err().to_string(),
            "native time-series snapshot required for compaction links on b'ts'"
        );
        let ruled = series(
            &Reply::List(vec![
                info(Reply::Nil, Reply::List(vec![data("x")])),
                samples,
            ]),
            b"ts",
        );
        assert!(ruled.is_err());
    }
}
