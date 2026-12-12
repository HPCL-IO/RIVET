use super::{Engine, Reply, integer};
use crate::server::{
    arity,
    db::Object,
    functions::CATALOG_DB,
    persist, transactions,
    wire::{self, Format, Op},
};
use bincode::Options;
use bytes::{Bytes, BytesMut};
use std::io;

const IMAGE_LIMIT: u64 = 1024 * 1024;

fn database(raw: &Bytes) -> io::Result<usize> {
    usize::try_from(integer(raw).map_err(io::Error::other)?)
        .ok()
        .filter(|n| *n < CATALOG_DB)
        .ok_or_else(|| io::Error::other("invalid quorum database"))
}

impl Engine {
    pub(super) fn quorum(&mut self, session: u64, args: &[Bytes]) -> io::Result<Reply> {
        if std::env::var_os("RIVET_QUORUM_WORKER").as_deref() != Some(std::ffi::OsStr::new("1")) {
            return Err(io::Error::other("quorum worker disabled"));
        }
        if self.snapshot.is_some() || self.journal.is_some() || self.replication.upstream.is_some()
        {
            return Err(io::Error::other(
                "quorum worker requires a private volatile engine",
            ));
        }
        if args.len() == 1 && args[0].eq_ignore_ascii_case(b"ATTACH") {
            if self
                .replication
                .quorum_owner
                .is_some_and(|id| id != session)
            {
                return Err(io::Error::other("quorum worker already attached"));
            }
            self.replication.quorum_owner = Some(session);
            return Ok(Reply::Bulk(self.replication.id.clone()));
        }
        if self.replication.quorum_owner != Some(session) {
            return Err(io::Error::other("quorum worker is not attached"));
        }
        match args {
            [cmd] if cmd.eq_ignore_ascii_case(b"RESET") => {
                let now = self.now();
                for db in &mut self.dbs[..CATALOG_DB] {
                    db.run(Op::Flushdb, &[], now).map_err(io::Error::other)?;
                }
                Ok(Reply::ok())
            }
            [cmd, image, field]
                if cmd.eq_ignore_ascii_case(b"VIEW")
                    && field.eq_ignore_ascii_case(b"DEADLINE")
                    && image.len() as u64 <= IMAGE_LIMIT =>
            {
                let (_, deadline): (Object, Option<i64>) = persist::codec()
                    .with_limit(IMAGE_LIMIT)
                    .deserialize(image)
                    .map_err(io::Error::other)?;
                Ok(deadline.map_or(Reply::Null, Reply::Int))
            }
            [cmd, image]
                if cmd.eq_ignore_ascii_case(b"VIEW") && image.len() as u64 <= IMAGE_LIMIT =>
            {
                let (value, _): (Object, Option<i64>) = persist::codec()
                    .with_limit(IMAGE_LIMIT)
                    .deserialize(image)
                    .map_err(io::Error::other)?;
                Ok(value.reply())
            }
            [cmd, db, mode, frame] if cmd.eq_ignore_ascii_case(b"PLAN") => {
                self.prepare(database(db)?, mode, frame)
            }
            [cmd, db, key, image @ ..] if cmd.eq_ignore_ascii_case(b"PATCH") => {
                let db = &mut self.dbs[database(db)?];
                match image {
                    [] => {
                        db.delete(key);
                    }
                    [image] if image.len() as u64 <= IMAGE_LIMIT => {
                        let (value, ttl): (Object, Option<i64>) = persist::codec()
                            .with_limit(IMAGE_LIMIT)
                            .deserialize(image)
                            .map_err(io::Error::other)?;
                        db.store(key, value, ttl);
                    }
                    _ => return Err(io::Error::other("invalid quorum image")),
                }
                Ok(Reply::ok())
            }
            _ => Err(io::Error::other("invalid quorum worker request")),
        }
    }

    fn prepare(&mut self, index: usize, mode: &Bytes, frame: &Bytes) -> io::Result<Reply> {
        let single = mode.as_ref() == b"ONE";
        let rollback = mode.as_ref() == b"ROLLBACK";
        if !single && !rollback && mode.as_ref() != b"MULTI" {
            return Err(io::Error::other("invalid transaction mode"));
        }
        let now = self.now();
        let mut input = BytesMut::from(frame.as_ref());
        let mut commands = Vec::new();
        while !input.is_empty() {
            let req = wire::request(&mut input, false)?
                .ok_or_else(|| io::Error::other("incomplete quorum command"))?;
            if commands.len() >= 1024
                || !arity(req.op, req.args.len())
                || !transactions::data_command(req.op)
                || matches!(
                    req.op,
                    Op::Rvcas
                        | Op::Rvlease
                        | Op::Rvget
                        | Op::Rvvalidate
                        | Op::Rvrev
                        | Op::Rvchanges
                        | Op::Rvsnapshot
                        | Op::Rvelemchanges
                        | Op::Rvelemrev
                        | Op::Rvelemsnapshot
                        | Op::Blpop
                        | Op::Brpop
                        | Op::Blmove
                        | Op::Brpoplpush
                        | Op::Blmpop
                        | Op::Bzpopmin
                        | Op::Bzpopmax
                        | Op::Bzmpop
                )
            {
                return Err(io::Error::other("command unavailable in quorum mode"));
            }
            commands.push(req);
        }
        if single && commands.len() != 1 {
            return Err(io::Error::other("expected one command"));
        }
        let db = &mut self.dbs[index];
        let previous = db.replica_keys.replace(Default::default());
        db.begin_transaction();
        let mut replies = Vec::with_capacity(commands.len());
        let result = (|| {
            for cmd in commands {
                let reply = db.run(cmd.op, &cmd.args, now).unwrap_or_else(Reply::error);
                if rollback && reply.error_message().is_some() {
                    return Ok((reply, vec![]));
                }
                replies.push(reply);
            }
            let dirty = db.replica_keys.as_ref().unwrap();
            if dirty.len() > 64 {
                return Err(io::Error::other(
                    "quorum transaction exceeds 64 changed keys",
                ));
            }
            let mut rows = Vec::with_capacity(dirty.len());
            let mut bytes = 0u64;
            for (key, change) in dirty {
                let value = if let Some(value) = &change.value {
                    let item = (value, change.expires);
                    let size = persist::codec()
                        .serialized_size(&item)
                        .map_err(io::Error::other)?;
                    bytes = bytes.saturating_add(size).saturating_add(key.len() as u64);
                    if bytes > IMAGE_LIMIT {
                        return Err(io::Error::other("quorum images exceed 1 MiB"));
                    }
                    Reply::Bulk(
                        persist::codec()
                            .serialize(&item)
                            .map_err(io::Error::other)?
                            .into(),
                    )
                } else {
                    Reply::Null
                };
                rows.push(Reply::Array(vec![Reply::Bulk(key.clone()), value]));
            }
            let reply = if single {
                replies.pop().unwrap()
            } else {
                Reply::Array(replies)
            };
            Ok((reply, rows))
        })();
        db.end_transaction(false);
        db.replica_keys = previous;
        let (reply, images) = result?;
        let mut encoded = Vec::new();
        wire::encode(&reply, Format::Resp2, &mut encoded);
        Ok(Reply::Array(vec![
            Reply::Bulk(encoded.into()),
            Reply::Array(images),
        ]))
    }
}
