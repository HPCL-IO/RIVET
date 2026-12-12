use super::db::{
    Object,
    search::{Index, Schema},
};
use super::*;
use bincode::Options;
use std::{collections::BTreeSet, io};
pub(super) const CATALOG_DB: usize = 20;
const BAD: &str = "ERR invalid search index definition";
const UNKNOWN: &str = "Unknown Index name";
pub(super) fn catalog_key(db: usize, index: &Bytes) -> Result<Bytes, &'static str> {
    if db >= functions::CATALOG_DB || index.is_empty() || index.len() > 1024 {
        return Err(BAD);
    }
    let mut k = Vec::with_capacity(1 + index.len());
    k.push(db as u8);
    k.extend(index);
    Ok(k.into())
}
fn read(value: &Object) -> Result<Vec<Bytes>, &'static str> {
    let Object::String(raw) = value else {
        return Err(BAD);
    };
    if raw.len() > 1024 * 1024 {
        return Err(BAD);
    }
    persist::codec()
        .reject_trailing_bytes()
        .deserialize(&raw.read()?)
        .map_err(|_| BAD)
}
pub(super) fn validate(catalog: &Db) -> io::Result<Vec<(usize, Bytes, Schema)>> {
    catalog
        .data
        .entries
        .iter()
        .map(|(key, v)| {
            let id = key
                .first()
                .copied()
                .map(usize::from)
                .ok_or_else(|| io::Error::other(BAD))?;
            let name = key.slice(1..);
            catalog_key(id, &name).map_err(io::Error::other)?;
            if catalog.deadlines.contains_key(key) {
                return Err(io::Error::other(BAD));
            }
            let args = read(&v.value).map_err(io::Error::other)?;
            let schema = Schema::parse(&args).map_err(io::Error::other)?;
            Ok((id, name, schema))
        })
        .collect()
}
pub(super) fn rebuild(dbs: &mut [Db], items: Vec<(usize, Bytes, Schema)>) {
    for db in &mut dbs[..functions::CATALOG_DB] {
        db.searches.clear()
    }
    for (id, name, schema) in items {
        let db = &mut dbs[id];
        let index = Index::rebuild(schema, db);
        db.searches.insert(name, index);
    }
}
impl Engine {
    pub(super) fn drop_searches(&mut self, id: Option<usize>) {
        let catalog = &mut self.dbs[CATALOG_DB];
        let removed: Vec<_> = catalog
            .data
            .entries
            .keys()
            .filter(|k| id.is_none_or(|i| k.first() == Some(&(i as u8))))
            .cloned()
            .collect();
        for k in removed {
            catalog.delete(&k);
        }
        for (index, db) in self.dbs[..functions::CATALOG_DB].iter_mut().enumerate() {
            if id.is_none_or(|i| i == index) {
                db.searches.clear()
            }
        }
    }
    pub(super) fn search_command(
        &mut self,
        s: &Session,
        r: &Request,
        now: i64,
    ) -> Result<Reply, &'static str> {
        use Op::*;
        let a = &r.args;
        let id = s.db;
        let db = &mut self.dbs[id];
        db.expire_due(now, usize::MAX);
        if r.op == Ftlist {
            return Ok(Reply::Set(
                db.searches.keys().cloned().map(Reply::Bulk).collect(),
            ));
        }
        let name = a.first().ok_or(db::ARITY)?;
        let catalog = catalog_key(id, name)?;
        if matches!(r.op, Ftcreate | Ftalter) {
            let old = self.dbs[CATALOG_DB].data.entries.get(&catalog);
            let args = if r.op == Ftcreate {
                if old.is_some() {
                    return Err("Index already exists");
                }
                a[1..].to_vec()
            } else {
                if !db::eq(&a[1], b"SCHEMA") || !db::eq(&a[2], b"ADD") {
                    return Err(db::SYNTAX);
                }
                let mut args = read(&old.ok_or(UNKNOWN)?.value)?;
                args.extend_from_slice(&a[3..]);
                args
            };
            let schema = Schema::parse(&args)?;
            let data = persist::codec().serialize(&args).map_err(|_| BAD)?;
            if data.len() > 1024 * 1024
                || old.is_none() && self.dbs[CATALOG_DB].data.entries.len() >= 1024
            {
                return Err("ERR search catalog limit reached");
            }
            let index = Index::rebuild(schema, &self.dbs[id]);
            self.dbs[id].searches.insert(name.clone(), index);
            self.dbs[CATALOG_DB].store(&catalog, Object::string(data.into()), None);
            return Ok(Reply::ok());
        }
        if r.op == Ftdropindex {
            if a.get(1).is_some_and(|f| !db::eq(f, b"DD")) {
                return Err(db::SYNTAX);
            }
            let old = self.dbs[id].searches.get(name).ok_or(UNKNOWN)?;
            let keys = if a.len() == 2 {
                old.keys().cloned().collect::<BTreeSet<_>>()
            } else {
                BTreeSet::new()
            };
            let allowed = self.acl.document_access(&s.user, r.op, true);
            if !keys.iter().all(allowed) {
                return Err("NOPERM search document key");
            }
            self.dbs[id].searches.remove(name);
            for key in keys {
                self.dbs[id].delete(&key);
            }
            self.dbs[CATALOG_DB].delete(&catalog);
            return Ok(Reply::ok());
        }
        let db = &self.dbs[id];
        let index = db.searches.get(name).ok_or(UNKNOWN)?.visible(db);
        let allowed = self.acl.document_access(&s.user, r.op, false);
        match r.op {
            Ftsearch => index.search(db, &a[1..], &allowed),
            Fttagvals => index.tagvals(&a[1], &allowed),
            Ftinfo => Ok(index.info(name, &allowed)),
            _ => Err(db::SYNTAX),
        }
    }
}
