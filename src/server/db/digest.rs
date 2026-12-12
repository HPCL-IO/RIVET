use super::{Bytes, Db, Object, Result};
use sha1::{Digest, Sha1};

#[derive(Default)]
struct State([u8; 20]);

impl State {
    fn unordered(&mut self, bytes: &[u8]) {
        for (out, hash) in self.0.iter_mut().zip(Sha1::digest(bytes)) {
            *out ^= hash;
        }
    }
    fn ordered(&mut self, bytes: &[u8]) {
        self.unordered(bytes);
        self.0 = Sha1::digest(self.0).into();
    }
    fn hex(&self) -> String {
        const HEX: &[u8] = b"0123456789abcdef";
        let mut text = String::with_capacity(40);
        for byte in self.0 {
            text.push(char::from(HEX[(byte >> 4) as usize]));
            text.push(char::from(HEX[(byte & 15) as usize]));
        }
        text
    }
    fn field(&mut self, key: &[u8], value: &[u8], expires: bool) {
        let mut pair = Self::default();
        pair.ordered(key);
        pair.ordered(value);
        if expires {
            pair.unordered(b"!!hexpire!!");
        }
        self.unordered(&pair.0);
    }
    fn object(&mut self, key: &Bytes, object: &Object, expires: bool) -> Result<()> {
        let kind: u32 = match object {
            Object::String(_) => 0,
            Object::List(_) => 1,
            Object::Set(_) => 2,
            Object::Sorted(_) => 3,
            Object::Hash(_) | Object::HashWithExpiry(_) => 4,
            Object::Stream(_) => 6,
            _ => 5,
        };
        self.ordered(&kind.to_be_bytes());
        match object {
            Object::String(value) => self.ordered(&value.read()?),
            Object::List(list) => {
                for item in list.iter() {
                    self.ordered(&item.read()?);
                }
            }
            Object::Set(set) => {
                for item in set.iter() {
                    self.unordered(&item);
                }
            }
            Object::Sorted(set) => {
                for (member, score) in &set.expanded().order {
                    self.field(
                        member,
                        crate::protocol::shortest_double(*score).as_bytes(),
                        false,
                    );
                }
            }
            Object::Hash(hash) => {
                for (field, value) in hash.iter() {
                    self.field(&field, &value, false);
                }
            }
            Object::HashWithExpiry(hash) => {
                for (field, value) in hash.values.iter() {
                    self.field(&field, &value, hash.deadlines.contains_key(&field));
                }
            }
            Object::Stream(stream) => {
                for (ms, seq, fields) in stream.digest_entries() {
                    self.ordered(format!("{ms}.{seq}").as_bytes());
                    for item in fields {
                        self.ordered(item);
                    }
                }
            }
            _ => self.ordered(&super::rdb::payload(key, object)?),
        }
        if expires {
            self.unordered(b"!!expire!!");
        }
        Ok(())
    }
}

pub(in crate::server) fn key(db: &Db, key: &Bytes) -> Result<Bytes> {
    let mut digest = State::default();
    if let Some(entry) = db.data.entries.get(key) {
        digest.object(key, &entry.value, db.deadlines.contains_key(key))?;
    }
    Ok(digest.hex().into())
}

pub(in crate::server) fn dataset(dbs: &[Db]) -> Result<String> {
    let mut digest = State::default();
    for (index, db) in dbs
        .iter()
        .enumerate()
        .filter(|(_, db)| !db.data.entries.is_empty())
    {
        digest.ordered(&(index as u32).to_be_bytes());
        for (key, entry) in &db.data.entries {
            let mut record = State::default();
            record.ordered(key);
            record.object(key, &entry.value, db.deadlines.contains_key(key))?;
            digest.unordered(&record.0);
        }
    }
    Ok(digest.hex())
}
