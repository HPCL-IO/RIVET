use super::module::*;
use super::*;
use crate::server::db::search::schema::{Kind, Metric, Scalar, Schema, Source};
use bincode::Options;
const TYPE: u64 = 0x7edfe29dd7b1d000;
fn text(r: &mut Reader<impl Read>) -> io::Result<Bytes> {
    let s = b(r)?;
    if s.last() != Some(&0) {
        return Err(invalid("invalid search string"));
    }
    Ok(s.slice(..s.len() - 1))
}
fn string(w: &mut impl Write, data: &[u8]) -> io::Result<()> {
    let mut raw = data.to_vec();
    raw.push(0);
    bytes(w, &raw)
}
fn count(r: &mut Reader<impl Read>, max: usize) -> io::Result<usize> {
    let n = u(r)?;
    if n > max as u64 {
        return Err(invalid("invalid search field count"));
    }
    Ok(n as usize)
}
fn field(r: &mut Reader<impl Read>, version: u64) -> io::Result<Vec<Bytes>> {
    let name = text(r)?;
    let alias = count(r, 1)? == 1;
    let mut args = if alias {
        vec![text(r)?, "AS".into(), name]
    } else {
        vec![name]
    };
    let kind = u(r)?;
    let opts = u(r)?;
    if opts & !(1 | 2 | 4 | 32) != 0 {
        return Err(invalid("unsupported search field options"));
    }
    u(r)?;
    match kind {
        1 => {
            args.push("TEXT".into());
            u(r)?;
            let w = f(r)?;
            args.extend(["WEIGHT".into(), w.to_string().into()]);
            if opts & 2 != 0 {
                args.push("NOSTEM".into())
            }
        }
        2 => args.push("NUMERIC".into()),
        8 => {
            args.push("TAG".into());
            let flags = u(r)?;
            if flags & !7 != 0 {
                return Err(invalid("unsupported tag flags"));
            }
            let sep = b(r)?;
            if sep.len() != 1 {
                return Err(invalid("invalid tag separator"));
            }
            if sep[0] != 0 {
                args.extend(["SEPARATOR".into(), sep])
            }
            if flags & 1 != 0 {
                args.push("CASESENSITIVE".into())
            }
        }
        16 => {
            let bytes = u(r)?;
            if u(r)? != 0 {
                return Err(invalid("unsupported search vector algorithm"));
            }
            let scalar = match u(r)? {
                0 => "FLOAT32",
                1 => "FLOAT64",
                _ => return Err(invalid("unsupported search vector scalar")),
            };
            let dim = u(r)?;
            if dim == 0 || dim > 65536 || bytes != dim * if scalar == "FLOAT32" { 4 } else { 8 } {
                return Err(invalid("invalid search vector dimensions"));
            }
            let metric = match u(r)? {
                0 => "L2",
                1 => "IP",
                2 => "COSINE",
                _ => return Err(invalid("unsupported search vector metric")),
            };
            u(r)?;
            if version == 24 {
                u(r)?;
                u(r)?;
            }
            args.extend([
                "VECTOR".into(),
                "FLAT".into(),
                "6".into(),
                "TYPE".into(),
                scalar.into(),
                "DIM".into(),
                dim.to_string().into(),
                "DISTANCE_METRIC".into(),
                metric.into(),
            ]);
        }
        _ => return Err(invalid("unsupported search field type")),
    }
    if opts & 1 != 0 {
        args.push("SORTABLE".into());
        if opts & 32 != 0 {
            args.push("UNF".into());
        }
    }
    if opts & 4 != 0 {
        args.push("NOINDEX".into())
    }
    Ok(args)
}
pub(super) fn import(r: &mut Reader<impl Read>, catalog: &mut Db) -> io::Result<()> {
    let id = r.number()?;
    let version = id & 1023;
    if id >> 10 != TYPE >> 10 || !matches!(version, 24 | 27) || u(r)? != 1 {
        return Err(invalid("unsupported module auxiliary record"));
    }
    let indices = count(r, 1024)?;
    for _ in 0..indices {
        let name = text(r)?;
        let flags = u(r)?;
        if flags & !(0x80053 | 0x8 | 0x4000 | 0x8000 | 0x80) != 0 {
            return Err(invalid("unsupported search index flags"));
        }
        let n = count(r, 256)?;
        let mut fields = vec![];
        for _ in 0..n {
            fields.extend(field(r, version)?)
        }
        let source = text(r)?;
        let prefixes = count(r, 256)?;
        let mut args: Vec<Bytes> = vec![
            "ON".into(),
            source,
            "PREFIX".into(),
            prefixes.to_string().into(),
        ];
        for _ in 0..prefixes {
            args.push(text(r)?)
        }
        for _ in 0..4 {
            if u(r)? != 0 {
                return Err(invalid("unsupported search schema rule"));
            }
        }
        if f(r)? != 1. || u(r)? != 0 || u(r)? != 0 {
            return Err(invalid("unsupported search defaults"));
        }
        if flags & 8 != 0 {
            let n = count(r, 4096)?;
            args.extend(["STOPWORDS".into(), n.to_string().into()]);
            for _ in 0..n {
                args.push(b(r)?)
            }
        }
        if u(r)? != (-1000i64) as u64 || u(r)? != 0 {
            return Err(invalid("unsupported index expiry or aliases"));
        }
        args.push("SCHEMA".into());
        args.extend(fields);
        Schema::parse(&args).map_err(invalid)?;
        let key = crate::server::search::catalog_key(0, &name).map_err(invalid)?;
        if catalog.data.entries.contains_key(&key) {
            return Err(invalid("duplicate search index"));
        }
        catalog.store(
            &key,
            Object::String(persist::codec().serialize(&args).map_err(invalid)?.into()),
            None,
        );
    }
    ty(r, 0)
}
pub(super) fn export(w: &mut impl Write, defs: &[(usize, Bytes, Schema)]) -> io::Result<()> {
    if defs.is_empty() {
        return Ok(());
    }
    if defs.iter().any(|(id, _, _)| *id != 0) {
        return Err(invalid(
            "Redis Search RDB supports indexes in database zero",
        ));
    }
    w.write_all(&[247, 129])?;
    w.write_all(&(TYPE | 24).to_be_bytes())?;
    uint(w, 1)?;
    uint(w, defs.len() as u64)?;
    for (_, name, s) in defs {
        string(w, name)?;
        let mut flags = 0x80053;
        if s.custom_stops {
            flags |= 8
        }
        if s.fields.iter().any(|f| f.name != f.attribute) {
            flags |= 0x4000
        }
        if s.fields
            .iter()
            .any(|f| matches!(f.kind, Kind::Vector { .. }))
        {
            flags |= 0x8000
        }
        if s.fields.len() > 32 {
            flags |= 0x80
        }
        uint(w, flags)?;
        uint(w, s.fields.len() as u64)?;
        let mut sort = 0;
        let mut text_id = 0;
        for field in &s.fields {
            string(w, &field.name)?;
            let alias = field.name != field.attribute;
            uint(w, u64::from(alias))?;
            if alias {
                string(w, &field.attribute)?
            }
            let kind = match &field.kind {
                Kind::Text { .. } => 1,
                Kind::Numeric => 2,
                Kind::Tag { .. } => 8,
                Kind::Vector { .. } => 16,
            };
            uint(w, kind)?;
            let mut opts = if field.sortable { 1 } else { 0 };
            if !field.indexed {
                opts |= 4
            }
            if matches!(field.kind, Kind::Text { stem: false, .. }) {
                opts |= 2
            }
            if field.sortable && field.unf {
                opts |= 32
            }
            uint(w, opts)?;
            uint(
                w,
                if field.sortable {
                    sort += 1;
                    sort - 1
                } else {
                    u64::MAX
                },
            )?;
            match &field.kind {
                Kind::Text { weight, .. } => {
                    uint(w, text_id)?;
                    text_id += 1;
                    double(w, *weight)?
                }
                Kind::Numeric => {}
                Kind::Tag {
                    separator,
                    sensitive,
                } => {
                    let s = separator.unwrap_or('\0');
                    if s.len_utf8() != 1 {
                        return Err(invalid("Redis Search RDB requires a single-byte separator"));
                    }
                    uint(w, 6 | u64::from(*sensitive))?;
                    bytes(w, &[s as u8])?
                }
                Kind::Vector {
                    scalar,
                    dim,
                    metric,
                } => {
                    let t = u64::from(*scalar == Scalar::F64);
                    let m = match metric {
                        Metric::L2 => 0,
                        Metric::Inner => 1,
                        Metric::Cosine => 2,
                    };
                    for v in [
                        *dim as u64 * (if t == 0 { 4 } else { 8 }),
                        0,
                        t,
                        *dim as u64,
                        m,
                        0,
                        1024,
                        1024,
                    ] {
                        uint(w, v)?
                    }
                }
            }
        }
        string(
            w,
            if s.source == Source::Hash {
                b"HASH"
            } else {
                b"JSON"
            },
        )?;
        uint(w, s.prefixes.len() as u64)?;
        for p in &s.prefixes {
            string(w, p)?
        }
        for _ in 0..4 {
            uint(w, 0)?
        }
        double(w, 1.)?;
        uint(w, 0)?;
        uint(w, 0)?;
        if s.custom_stops {
            let mut words: Vec<_> = s.stops.iter().collect();
            words.sort_unstable();
            uint(w, words.len() as u64)?;
            for word in words {
                bytes(w, word.as_bytes())?
            }
        }
        uint(w, (-1000i64) as u64)?;
        uint(w, 0)?;
    }
    w.write_all(&[0])
}
