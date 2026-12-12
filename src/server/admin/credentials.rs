use bytes::Bytes;
use std::{
    io::{self, Write},
    sync::Arc,
};
use zeroize::Zeroizing;

pub(in crate::server) type Secret = Arc<Zeroizing<Vec<u8>>>;

const NAMES: [&str; 5] = [
    "requirepass",
    "masteruser",
    "masterauth",
    "tls-key-file-pass",
    "tls-client-key-file-pass",
];

#[derive(Clone, Default, PartialEq)]
pub(super) struct Credentials([Option<Secret>; 5]);

impl Credentials {
    pub(super) fn present(&self) -> bool {
        self.0.iter().any(Option::is_some)
    }
    pub(super) fn index(name: &[u8]) -> Option<usize> {
        NAMES
            .iter()
            .position(|key| name.eq_ignore_ascii_case(key.as_bytes()))
    }
    pub(super) fn get(&self, i: usize) -> Option<&[u8]> {
        self.0[i].as_ref().map(|v| v.as_slice())
    }
    pub(super) fn secret(&self, i: usize) -> Option<Secret> {
        self.0[i].clone()
    }
    pub(super) fn set(&mut self, i: usize, raw: &[u8]) -> Result<(), &'static str> {
        if raw.len() > 4096 || (i >= 3 && raw.iter().any(|b| matches!(b, 0 | b'\r' | b'\n'))) {
            return Err("ERR invalid credential");
        }
        let value = if i == 0 && !raw.is_empty() {
            super::super::acl::password_hash(raw).into_bytes()
        } else {
            raw.to_vec()
        };
        self.0[i] = Some(Arc::new(Zeroizing::new(value)));
        Ok(())
    }
    pub(super) fn replica(&self, cfg: &mut super::super::replication::ReplicaConfig) {
        for (i, slot) in [(1, &mut cfg.username), (2, &mut cfg.password)] {
            if let Some(raw) = self.get(i) {
                *slot = (!raw.is_empty()).then(|| Bytes::copy_from_slice(raw));
            }
        }
    }
    pub(super) fn save(&self, writer: &mut impl Write) -> io::Result<()> {
        for (key, value) in NAMES.iter().zip(&self.0) {
            if let Some(value) = value {
                write!(writer, "rivet-secret-{key} ")?;
                if value.is_empty() {
                    write!(writer, "-")?;
                }
                for byte in value.iter() {
                    write!(writer, "{byte:02x}")?;
                }
                writeln!(writer)?;
            }
        }
        Ok(())
    }
    pub(super) fn load(&mut self, name: &str, value: &str) -> io::Result<()> {
        let err = || io::Error::other("invalid saved credential");
        let i = Self::index(name.as_bytes()).ok_or_else(err)?;
        let mut decoded = Vec::new();
        if value != "-" {
            if !value.len().is_multiple_of(2)
                || value.len() > 8192
                || !value.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(err());
            }
            for pair in value.as_bytes().chunks_exact(2) {
                decoded.push(
                    u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16)
                        .map_err(|_| err())?,
                );
            }
        }
        if i == 0
            && !decoded.is_empty()
            && (decoded.len() != 64 || !decoded.iter().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(err());
        }
        if i >= 3 && decoded.iter().any(|b| matches!(b, 0 | b'\r' | b'\n')) {
            return Err(err());
        }
        self.0[i] = Some(Arc::new(Zeroizing::new(decoded)));
        Ok(())
    }
}
