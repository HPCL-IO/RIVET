use super::*;
use imbl::Vector;
pub(super) mod bloom;
pub(super) mod countmin;
pub(super) mod cuckoo;
pub(super) mod digest;
pub(super) mod topk;

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::server) enum Sketch {
    Bloom(bloom::Bloom),
    CountMin(countmin::CountMin),
    Cuckoo(cuckoo::Cuckoo),
    TopK(topk::TopK),
    Digest(digest::Digest),
}
impl Sketch {
    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Bloom(_) => "MBbloom--",
            Self::CountMin(_) => "CMSk-TYPE",
            Self::Cuckoo(_) => "MBbloomCF",
            Self::TopK(_) => "TopK-TYPE",
            Self::Digest(_) => "TDIS-TYPE",
        }
    }
    pub(super) fn reply(&self) -> Reply {
        match self {
            Self::Bloom(b) => b.info(None).unwrap(),
            Self::CountMin(s) => s.info(),
            Self::Cuckoo(s) => s.info(),
            Self::TopK(s) => s.info(),
            Self::Digest(s) => s.info(),
        }
    }
}
fn positive(b: &Bytes) -> Result<usize> {
    usize::try_from(integer(b)?)
        .ok()
        .filter(|i| *i > 0)
        .ok_or(SYNTAX)
}
fn probability(b: &Bytes) -> Result<f64> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|p| *p > 0.0 && *p < 1.0)
        .ok_or(SYNTAX)
}
fn info(fields: &[(&'static str, &'static str, Reply)], flag: Option<&Bytes>) -> Result<Reply> {
    if let Some(flag) = flag {
        let (_, label, value) = fields
            .iter()
            .find(|(name, _, _)| eq(flag, name.as_bytes()))
            .ok_or(SYNTAX)?;
        return Ok(Reply::Protocol(
            Box::new(Reply::Array(vec![value.clone()])),
            Box::new(Reply::Map(vec![(Reply::text(label), value.clone())])),
        ));
    }
    Ok(Reply::Map(
        fields
            .iter()
            .map(|(_, k, v)| (Reply::text(k), v.clone()))
            .collect(),
    ))
}
const LIMIT: usize = 64 * 1024 * 1024;
const MISSING: &str = "ERR not found";
const FULL: &str = "ERR non scaling filter is full";
