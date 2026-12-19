use crate::Error;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::Write;

pub const BLOCK_SIZE: u64 = 4 * 1024 * 1024;
pub const MANIFEST_LIMIT: u64 = 64 * 1024 * 1024;
pub const FORMAT: u64 = 1;

pub fn digest(data: &[u8]) -> String {
    Sha256::digest(data)
        .iter()
        .fold(String::with_capacity(64), |mut text, byte| {
            let _ = write!(text, "{byte:02x}");
            text
        })
}

pub fn hash_id(value: &str) -> Result<&str, Error> {
    if value.len() == 64
        && value
            .bytes()
            .all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
    {
        Ok(value)
    } else {
        Err("invalid SHA-256 identifier".into())
    }
}

pub fn block_ranges(size: u64) -> impl Iterator<Item = (u64, u64)> {
    (0..size.div_ceil(BLOCK_SIZE)).map(move |index| {
        let start = index * BLOCK_SIZE;
        (start, BLOCK_SIZE.min(size - start))
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub source: String,
    pub revision: u64,
    pub bytes: u64,
    pub blocks: Vec<String>,
}

impl Manifest {
    pub fn encode(&self) -> Vec<u8> {
        let mut text = format!("{{\"block_size\":{BLOCK_SIZE},\"blocks\":[");
        for (index, block) in self.blocks.iter().enumerate() {
            if index > 0 {
                text.push(',');
            }
            push_python_string(&mut text, block);
        }
        let _ = write!(
            text,
            "],\"bytes\":{},\"format\":{FORMAT},\"revision\":{},\"source\":",
            self.bytes, self.revision
        );
        push_python_string(&mut text, &self.source);
        text.push('}');
        text.into_bytes()
    }

    pub fn decode(identifier: &str, raw: &[u8]) -> Result<Self, Error> {
        if digest(raw) != identifier {
            return Err("invalid manifest checksum".into());
        }
        let document: Value = serde_json::from_slice(raw)?;
        let invalid = || -> Error { "invalid journal backup manifest".into() };
        let field = |name: &str| document.get(name).ok_or_else(invalid);
        let bytes = field("bytes")?.as_u64().filter(|n| *n > 0);
        let blocks = field("blocks")?.as_array();
        let (Some(bytes), Some(blocks)) = (bytes, blocks) else {
            return Err(invalid());
        };
        if field("format")?.as_u64() != Some(FORMAT)
            || field("block_size")?.as_u64() != Some(BLOCK_SIZE)
            || blocks.len() as u64 != bytes.div_ceil(BLOCK_SIZE)
        {
            return Err(invalid());
        }
        let blocks = blocks
            .iter()
            .map(|block| {
                block
                    .as_str()
                    .ok_or_else(|| -> Error { "invalid SHA-256 identifier".into() })
                    .and_then(hash_id)
                    .map(str::to_owned)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let source = field("source")?.as_str().ok_or_else(invalid)?.to_owned();
        let revision = field("revision")?.as_u64().ok_or_else(invalid)?;
        Ok(Self {
            source,
            revision,
            bytes,
            blocks,
        })
    }

    pub fn reusable_for(&self, source: &str, revision: u64, size: u64) -> &[String] {
        if self.source == source && self.bytes <= size && self.revision <= revision {
            let full = usize::try_from(self.bytes / BLOCK_SIZE).unwrap_or(usize::MAX);
            &self.blocks[..full.min(self.blocks.len())]
        } else {
            &[]
        }
    }
}

pub fn push_python_string(out: &mut String, value: &str) {
    out.push('"');
    for character in value.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            ' '..='~' => out.push(character),
            _ => {
                let mut units = [0u16; 2];
                for unit in character.encode_utf16(&mut units) {
                    let _ = write!(out, "\\u{unit:04x}");
                }
            }
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Manifest {
        Manifest {
            source: "a1b2c3".into(),
            revision: 42,
            bytes: BLOCK_SIZE + 10,
            blocks: vec!["0".repeat(64), "f".repeat(64)],
        }
    }

    #[test]
    fn encoding_matches_python_json_dumps() {
        let expected = format!(
            "{{\"block_size\":4194304,\"blocks\":[\"{}\",\"{}\"],\"bytes\":4194314,\"format\":1,\"revision\":42,\"source\":\"a1b2c3\"}}",
            "0".repeat(64),
            "f".repeat(64)
        );
        assert_eq!(String::from_utf8(sample().encode()).unwrap(), expected);
        assert_eq!(
            digest(&sample().encode()),
            "5257d0398745cb91090e08bd4c49acc546e6a3025bf54506a0cb8516c3c2fffa"
        );
    }

    #[test]
    fn empty_and_escaped_sources_match_python() {
        let manifest = Manifest {
            source: "q\"\\\n\u{1}\u{7f}é𝄞".into(),
            revision: 0,
            bytes: 8,
            blocks: vec![],
        };
        assert_eq!(
            String::from_utf8(manifest.encode()).unwrap(),
            r#"{"block_size":4194304,"blocks":[],"bytes":8,"format":1,"revision":0,"source":"q\"\\\n\u0001\u007f\u00e9\ud834\udd1e"}"#
        );
    }

    #[test]
    fn digest_is_lowercase_sha256() {
        assert_eq!(
            digest(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn hash_ids_are_validated() {
        assert!(hash_id(&"a".repeat(64)).is_ok());
        assert!(hash_id(&"A".repeat(64)).is_err());
        assert!(hash_id(&"a".repeat(63)).is_err());
        assert!(hash_id(&"g".repeat(64)).is_err());
        assert_eq!(
            hash_id("").unwrap_err().to_string(),
            "invalid SHA-256 identifier"
        );
    }

    #[test]
    fn blocks_split_at_four_mebibytes() {
        assert_eq!(block_ranges(0).count(), 0);
        assert_eq!(block_ranges(1).collect::<Vec<_>>(), [(0, 1)]);
        assert_eq!(
            block_ranges(BLOCK_SIZE).collect::<Vec<_>>(),
            [(0, BLOCK_SIZE)]
        );
        assert_eq!(
            block_ranges(BLOCK_SIZE + 1).collect::<Vec<_>>(),
            [(0, BLOCK_SIZE), (BLOCK_SIZE, 1)]
        );
        assert_eq!(
            block_ranges(3 * BLOCK_SIZE - 1).collect::<Vec<_>>(),
            [
                (0, BLOCK_SIZE),
                (BLOCK_SIZE, BLOCK_SIZE),
                (2 * BLOCK_SIZE, BLOCK_SIZE - 1)
            ]
        );
    }

    #[test]
    fn decoding_round_trips_and_validates() {
        let manifest = sample();
        let raw = manifest.encode();
        let identifier = digest(&raw);
        assert_eq!(Manifest::decode(&identifier, &raw).unwrap(), manifest);
        assert_eq!(
            Manifest::decode(&"0".repeat(64), &raw)
                .unwrap_err()
                .to_string(),
            "invalid manifest checksum"
        );
        let check = |text: &str| {
            Manifest::decode(&digest(text.as_bytes()), text.as_bytes())
                .unwrap_err()
                .to_string()
        };
        let block = "a".repeat(64);
        let invalid = "invalid journal backup manifest";
        assert_eq!(
            check(&format!(
                r#"{{"block_size":4194304,"blocks":["{block}"],"bytes":5,"format":2,"revision":1,"source":"s"}}"#
            )),
            invalid
        );
        assert_eq!(
            check(&format!(
                r#"{{"block_size":1024,"blocks":["{block}"],"bytes":5,"format":1,"revision":1,"source":"s"}}"#
            )),
            invalid
        );
        assert_eq!(
            check(&format!(
                r#"{{"block_size":4194304,"blocks":["{block}","{block}"],"bytes":5,"format":1,"revision":1,"source":"s"}}"#
            )),
            invalid
        );
        assert_eq!(
            check(
                r#"{"block_size":4194304,"blocks":[],"bytes":0,"format":1,"revision":1,"source":"s"}"#
            ),
            invalid
        );
        assert_eq!(
            check(
                r#"{"block_size":4194304,"blocks":["xyz"],"bytes":5,"format":1,"revision":1,"source":"s"}"#
            ),
            "invalid SHA-256 identifier"
        );
        assert_eq!(check(r#"{"format":1}"#), invalid);
    }

    #[test]
    fn decodes_manifests_written_by_the_python_tool() {
        let raw = br#"{"block_size":4194304,"blocks":["5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03"],"bytes":3,"format":1,"revision":7,"source":"epoch"}"#;
        let manifest = Manifest::decode(&digest(raw), raw).unwrap();
        assert_eq!(manifest.revision, 7);
        assert_eq!(manifest.source, "epoch");
        assert_eq!(manifest.encode(), raw);
    }

    #[test]
    fn only_full_blocks_of_a_matching_base_are_reused() {
        let manifest = sample();
        assert_eq!(
            manifest.reusable_for("a1b2c3", 42, BLOCK_SIZE + 10).len(),
            1
        );
        assert_eq!(manifest.reusable_for("a1b2c3", 50, 3 * BLOCK_SIZE).len(), 1);
        assert!(
            manifest
                .reusable_for("other", 42, BLOCK_SIZE + 10)
                .is_empty()
        );
        assert!(
            manifest
                .reusable_for("a1b2c3", 41, BLOCK_SIZE + 10)
                .is_empty()
        );
        assert!(manifest.reusable_for("a1b2c3", 42, BLOCK_SIZE).is_empty());
    }
}
