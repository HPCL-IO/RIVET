use crate::error::{Result, invalid};
use std::collections::BTreeMap;

const MODULE_OBJECT: u8 = 7;
const FOOTER: usize = 10;
const STRING_LIMIT: u64 = 256 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldValue {
    Number(u64),
    Bytes(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub tag: u64,
    pub value: FieldValue,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModuleObject {
    pub module: u64,
    pub fields: Vec<Field>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorNode {
    pub id: u64,
    pub attributes: Vec<u8>,
    pub vector: Vec<u8>,
    pub layers: Vec<Vec<u64>>,
    pub norm: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorSet {
    pub module: u64,
    pub dimension: u64,
    pub config: u64,
    pub projection: Option<(u64, Vec<u8>)>,
    pub nodes: BTreeMap<Vec<u8>, VectorNode>,
}

struct Reader<'a> {
    data: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(count)
            .filter(|end| *end <= self.data.len())
            .ok_or_else(|| invalid("truncated Redis module object"))?;
        let slice = &self.data[self.position..end];
        self.position = end;
        Ok(slice)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn big_endian(&mut self, count: usize) -> Result<u64> {
        Ok(self
            .take(count)?
            .iter()
            .fold(0, |value, &byte| (value << 8) | u64::from(byte)))
    }

    fn length(&mut self) -> Result<u64> {
        let tag = self.byte()?;
        self.length_from(tag)
    }

    fn length_from(&mut self, tag: u8) -> Result<u64> {
        match tag {
            0..64 => Ok(u64::from(tag)),
            64..128 => Ok(u64::from(tag - 64) * 256 + u64::from(self.byte()?)),
            128 => self.big_endian(4),
            129 => self.big_endian(8),
            _ => Err(invalid("invalid Redis module length")),
        }
    }

    fn sized(&mut self, length: u64) -> Result<&'a [u8]> {
        let count =
            usize::try_from(length).map_err(|_| invalid("truncated Redis module object"))?;
        self.take(count)
    }

    fn string(&mut self) -> Result<Vec<u8>> {
        let tag = self.byte()?;
        match tag {
            0..192 => {
                let length = self.length_from(tag)?;
                Ok(self.sized(length)?.to_vec())
            }
            192..=194 => {
                let raw = self.take(1 << (tag - 192))?;
                let mut padded = [0u8; 8];
                padded[..raw.len()].copy_from_slice(raw);
                let shift = 64 - 8 * raw.len() as u32;
                let number = (i64::from_le_bytes(padded) << shift) >> shift;
                Ok(number.to_string().into_bytes())
            }
            195 => {
                let packed = self.length()?;
                let size = self.length()?;
                if size > STRING_LIMIT {
                    return Err(invalid("Redis module string is too large"));
                }
                let data = self.sized(packed)?;
                lzf_decompress(data, size as usize)
            }
            _ => Err(invalid("unknown Redis module string encoding")),
        }
    }
}

pub fn lzf_decompress(data: &[u8], size: usize) -> Result<Vec<u8>> {
    let mut out: Vec<u8> = Vec::with_capacity(size);
    let mut index = 0;
    while index < data.len() {
        let code = data[index] as usize;
        index += 1;
        if code < 32 {
            let end = index + code + 1;
            if end > data.len() {
                return Err(invalid("truncated LZF literal"));
            }
            out.extend_from_slice(&data[index..end]);
            index = end;
        } else {
            let mut count = code >> 5;
            if count == 7 {
                if index == data.len() {
                    return Err(invalid("truncated LZF length"));
                }
                count += data[index] as usize;
                index += 1;
            }
            if index == data.len() {
                return Err(invalid("truncated LZF back-reference"));
            }
            let offset = ((code & 31) << 8) + data[index] as usize + 1;
            index += 1;
            if offset > out.len() || out.len() + count + 2 > size {
                return Err(invalid("invalid LZF back-reference"));
            }
            for _ in 0..count + 2 {
                out.push(out[out.len() - offset]);
            }
        }
        if out.len() > size {
            return Err(invalid("invalid LZF size"));
        }
    }
    if out.len() != size {
        return Err(invalid("incorrect LZF size"));
    }
    Ok(out)
}

pub fn fields(payload: &[u8]) -> Result<ModuleObject> {
    let body = &payload[..payload.len().saturating_sub(FOOTER)];
    let mut reader = Reader {
        data: body,
        position: 0,
    };
    if reader.byte()? != MODULE_OBJECT {
        return Err(invalid("expected a Redis module object"));
    }
    let module = reader.length()?;
    let mut fields = Vec::new();
    loop {
        let tag = reader.length()?;
        let value = match tag {
            0 => break,
            1 | 2 => FieldValue::Number(reader.length()?),
            3 => FieldValue::Bytes(reader.take(4)?.to_vec()),
            4 => FieldValue::Bytes(reader.take(8)?.to_vec()),
            5 => FieldValue::Bytes(reader.string()?),
            _ => return Err(invalid("unknown Redis module field")),
        };
        fields.push(Field { tag, value });
    }
    if reader.position < body.len() {
        return Err(invalid("trailing Redis module data"));
    }
    Ok(ModuleObject { module, fields })
}

struct VectorFields {
    fields: std::vec::IntoIter<Field>,
}

impl VectorFields {
    fn next(&mut self) -> Result<Field> {
        self.fields
            .next()
            .ok_or_else(|| invalid("truncated vector set fields"))
    }

    fn number(&mut self) -> Result<u64> {
        match self.next()? {
            Field {
                tag: 2,
                value: FieldValue::Number(number),
            } => Ok(number),
            _ => Err(invalid("invalid vector set field")),
        }
    }

    fn bytes(&mut self) -> Result<Vec<u8>> {
        match self.next()? {
            Field {
                tag: 5,
                value: FieldValue::Bytes(bytes),
            } => Ok(bytes),
            _ => Err(invalid("invalid vector set field")),
        }
    }
}

struct NodeParameters<'a> {
    fields: &'a mut VectorFields,
    remaining: u64,
}

impl NodeParameters<'_> {
    fn next(&mut self) -> Result<u64> {
        if self.remaining == 0 {
            return Err(invalid("truncated vector set node"));
        }
        self.remaining -= 1;
        self.fields.number()
    }
}

pub fn vectors(payload: &[u8]) -> Result<VectorSet> {
    let object = fields(payload)?;
    let mut raw = VectorFields {
        fields: object.fields.into_iter(),
    };
    let dimension = raw.number()?;
    let count = raw.number()?;
    let config = raw.number()?;
    let flags = raw.number()?;
    let projection = if flags & 1 != 0 {
        Some((raw.number()?, raw.bytes()?))
    } else {
        None
    };
    let mut nodes = BTreeMap::new();
    for _ in 0..count {
        let name = raw.bytes()?;
        let attributes = if flags & 2 != 0 {
            raw.bytes()?
        } else {
            Vec::new()
        };
        let vector = raw.bytes()?;
        let remaining = raw.number()?;
        let mut parameters = NodeParameters {
            fields: &mut raw,
            remaining,
        };
        let id = parameters.next()?;
        let version = parameters.next()?;
        let mut layers = Vec::new();
        for _ in 0..(version & 255) + 1 {
            let links = parameters.next()?;
            let capacity = parameters.next()?;
            if links > capacity {
                return Err(invalid("invalid vector link count"));
            }
            let mut neighbours = (0..links)
                .map(|_| parameters.next())
                .collect::<Result<Vec<_>>>()?;
            neighbours.sort_unstable();
            layers.push(neighbours);
            if version >> 24 != 0 {
                parameters.next()?;
            }
        }
        let mut norm = parameters.next()?;
        if config & 255 != 1 {
            norm &= 0xffff_ffff;
        }
        if parameters.remaining != 0 || nodes.contains_key(&name) {
            return Err(invalid("invalid vector set node"));
        }
        nodes.insert(
            name,
            VectorNode {
                id,
                attributes,
                vector,
                layers,
                norm,
            },
        );
    }
    if raw.fields.next().is_some() {
        return Err(invalid("trailing vector set fields"));
    }
    Ok(VectorSet {
        module: object.module,
        dimension,
        config,
        projection,
        nodes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lzf_compress_literal_then_repeat(literal: &[u8], repeat: usize) -> Vec<u8> {
        let mut packed = vec![(literal.len() - 1) as u8];
        packed.extend_from_slice(literal);
        let count = repeat - 2;
        let offset = literal.len() - 1;
        if count < 7 {
            packed.push(((count << 5) | (offset >> 8)) as u8);
        } else {
            packed.push(((7 << 5) | (offset >> 8)) as u8);
            packed.push((count - 7) as u8);
        }
        packed.push((offset & 255) as u8);
        packed
    }

    fn payload(body: &[u8]) -> Vec<u8> {
        let mut data = body.to_vec();
        data.extend_from_slice(&[0; FOOTER]);
        data
    }

    fn module_header() -> Vec<u8> {
        let mut body = vec![MODULE_OBJECT, 129];
        body.extend_from_slice(&0x0123_4567_89ab_cdefu64.to_be_bytes());
        body
    }

    #[test]
    fn decompresses_literals_and_back_references() {
        let packed = lzf_compress_literal_then_repeat(b"abc", 12);
        assert_eq!(lzf_decompress(&packed, 15).unwrap(), b"abcabcabcabcabc");
        let short = lzf_compress_literal_then_repeat(b"xy", 4);
        assert_eq!(lzf_decompress(&short, 6).unwrap(), b"xyxyxy");
        assert_eq!(lzf_decompress(&[2, b'a', b'b', b'c'], 3).unwrap(), b"abc");
        assert_eq!(lzf_decompress(&[], 0).unwrap(), b"");
    }

    #[test]
    fn rejects_malformed_lzf() {
        let message = |data: &[u8], size| lzf_decompress(data, size).unwrap_err().to_string();
        assert_eq!(message(&[3, b'a'], 4), "truncated LZF literal");
        assert_eq!(message(&[0, b'a', 0xe0], 9), "truncated LZF length");
        assert_eq!(message(&[0, b'a', 0x20], 9), "truncated LZF back-reference");
        assert_eq!(
            message(&[0, b'a', 0x20, 1], 9),
            "invalid LZF back-reference"
        );
        assert_eq!(
            message(&[0, b'a', 0x20, 0], 2),
            "invalid LZF back-reference"
        );
        assert_eq!(message(&[1, b'a', b'b'], 1), "invalid LZF size");
        assert_eq!(message(&[1, b'a', b'b'], 3), "incorrect LZF size");
    }

    #[test]
    fn parses_typed_module_fields() {
        let mut body = module_header();
        body.extend_from_slice(&[1, 5]);
        body.extend_from_slice(&[2, 0x41, 0x02]);
        body.extend_from_slice(&[2, 128, 0, 1, 0, 0]);
        body.extend_from_slice(&[3, 1, 2, 3, 4]);
        body.extend_from_slice(&[4, 1, 2, 3, 4, 5, 6, 7, 8]);
        body.extend_from_slice(&[5, 3, b'a', b'b', b'c']);
        body.extend_from_slice(&[5, 192, 0xfe]);
        body.extend_from_slice(&[5, 193, 0x34, 0x12]);
        body.extend_from_slice(&[5, 194, 0xff, 0xff, 0xff, 0xff]);
        let packed = lzf_compress_literal_then_repeat(b"abc", 12);
        body.extend_from_slice(&[5, 195, packed.len() as u8, 15]);
        body.extend_from_slice(&packed);
        body.push(0);
        let object = fields(&payload(&body)).unwrap();
        assert_eq!(object.module, 0x0123_4567_89ab_cdef);
        let expected = vec![
            Field {
                tag: 1,
                value: FieldValue::Number(5),
            },
            Field {
                tag: 2,
                value: FieldValue::Number(0x102),
            },
            Field {
                tag: 2,
                value: FieldValue::Number(0x10000),
            },
            Field {
                tag: 3,
                value: FieldValue::Bytes(vec![1, 2, 3, 4]),
            },
            Field {
                tag: 4,
                value: FieldValue::Bytes(vec![1, 2, 3, 4, 5, 6, 7, 8]),
            },
            Field {
                tag: 5,
                value: FieldValue::Bytes(b"abc".to_vec()),
            },
            Field {
                tag: 5,
                value: FieldValue::Bytes(b"-2".to_vec()),
            },
            Field {
                tag: 5,
                value: FieldValue::Bytes(b"4660".to_vec()),
            },
            Field {
                tag: 5,
                value: FieldValue::Bytes(b"-1".to_vec()),
            },
            Field {
                tag: 5,
                value: FieldValue::Bytes(b"abcabcabcabcabc".to_vec()),
            },
        ];
        assert_eq!(object.fields, expected);
    }

    #[test]
    fn rejects_malformed_module_objects() {
        let message = |body: &[u8]| fields(&payload(body)).unwrap_err().to_string();
        assert_eq!(message(&[6, 1, 0]), "expected a Redis module object");
        assert_eq!(message(&[7, 1, 9]), "unknown Redis module field");
        assert_eq!(
            message(&[7, 1, 5, 196]),
            "unknown Redis module string encoding"
        );
        assert_eq!(message(&[7, 1, 1, 130]), "invalid Redis module length");
        assert_eq!(message(&[7, 1, 3, 1]), "truncated Redis module object");
        assert_eq!(message(&[7, 1, 0, 0]), "trailing Redis module data");
        assert_eq!(
            message(&[7, 1, 5, 195, 1, 129, 0, 0, 0, 1, 0, 0, 0, 0]),
            "Redis module string is too large"
        );
        assert_eq!(
            fields(b"short").unwrap_err().to_string(),
            "truncated Redis module object"
        );
    }

    fn vector_payload(flags: u64, nodes: &[(&[u8], &[u64])]) -> Vec<u8> {
        let mut body = module_header();
        let number = |body: &mut Vec<u8>, value: u64| {
            body.push(2);
            body.push(129);
            body.extend_from_slice(&value.to_be_bytes());
        };
        let string = |body: &mut Vec<u8>, value: &[u8]| {
            body.push(5);
            body.push(value.len() as u8);
            body.extend_from_slice(value);
        };
        number(&mut body, 2);
        number(&mut body, nodes.len() as u64);
        number(&mut body, 2);
        number(&mut body, flags);
        if flags & 1 != 0 {
            number(&mut body, 4);
            string(&mut body, b"matrix");
        }
        for (name, parameters) in nodes {
            string(&mut body, name);
            if flags & 2 != 0 {
                string(&mut body, b"{}");
            }
            string(&mut body, b"vec");
            number(&mut body, parameters.len() as u64);
            for &parameter in *parameters {
                number(&mut body, parameter);
            }
        }
        body.push(0);
        payload(&body)
    }

    #[test]
    fn parses_vector_sets() {
        let set = vector_payload(
            3,
            &[
                (b"a", &[10, 0, 2, 4, 30, 20, 0x1_0000_0007]),
                (b"b", &[20, 1, 1, 2, 10, 0, 2, 9]),
            ],
        );
        let parsed = vectors(&set).unwrap();
        assert_eq!(parsed.dimension, 2);
        assert_eq!(parsed.projection, Some((4, b"matrix".to_vec())));
        assert_eq!(
            parsed.nodes[b"a".as_slice()],
            VectorNode {
                id: 10,
                attributes: b"{}".to_vec(),
                vector: b"vec".to_vec(),
                layers: vec![vec![20, 30]],
                norm: 7,
            }
        );
        assert_eq!(parsed.nodes[b"b".as_slice()].layers, vec![vec![10], vec![]]);
        let reordered = vector_payload(
            3,
            &[
                (b"b", &[20, 1, 1, 2, 10, 0, 2, 9]),
                (b"a", &[10, 0, 2, 4, 20, 30, 0x1_0000_0007]),
            ],
        );
        assert_eq!(vectors(&reordered).unwrap(), parsed);
    }

    #[test]
    fn rejects_malformed_vector_sets() {
        let message = |data: Vec<u8>| vectors(&data).unwrap_err().to_string();
        assert_eq!(
            message(vector_payload(0, &[(b"a", &[1, 0, 3, 2, 5, 6, 7])])),
            "invalid vector link count"
        );
        assert_eq!(
            message(vector_payload(0, &[(b"a", &[1, 0, 0, 0, 7, 8])])),
            "invalid vector set node"
        );
        assert_eq!(
            message(vector_payload(
                0,
                &[(b"a", &[1, 0, 0, 0, 7]), (b"a", &[2, 0, 0, 0, 7])]
            )),
            "invalid vector set node"
        );
        let mut trailing = vector_payload(0, &[(b"a", &[1, 0, 0, 0, 7])]);
        let end = trailing.len() - FOOTER - 1;
        trailing.splice(end..end, [2, 1]);
        assert_eq!(message(trailing), "trailing vector set fields");
    }
}
