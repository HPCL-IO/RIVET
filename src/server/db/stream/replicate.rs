use super::{Bytes, Db, Id, Op, Reply, eq};

impl Db {
    pub(in crate::server) fn stream_replication(
        &self,
        op: Op,
        args: &[Bytes],
        reply: &Reply,
    ) -> Option<(Bytes, Vec<Vec<Bytes>>)> {
        match op {
            Op::Xadd => {
                let [key, rest @ ..] = args else { return None };
                let (options, body) = super::trim::Options::parse(rest, true).ok()?;
                if options.approximate() {
                    return None;
                }
                let Reply::Bulk(id) = reply else { return None };
                let id_index = args.len().checked_sub(body.len())?;
                let mut command = Vec::with_capacity(args.len() + 1);
                command.push("XADD".into());
                command.extend_from_slice(&args[..id_index]);
                command.push(id.clone());
                command.extend_from_slice(&body[1..]);
                Some((key.clone(), vec![command]))
            }
            Op::Xgroup => {
                let [sub, key, name, ..] = args else {
                    return None;
                };
                let mut command = Vec::with_capacity(args.len() + 1);
                command.push("XGROUP".into());
                command.extend_from_slice(args);
                if eq(sub, b"CREATE") || eq(sub, b"SETID") {
                    command[4] = self.stream(key).ok()??.groups.get(name)?.last.bytes();
                }
                Some((key.clone(), vec![command]))
            }
            Op::Xreadgroup => self.group_delivery_replication(args, reply),
            _ => None,
        }
    }

    fn group_delivery_replication(
        &self,
        args: &[Bytes],
        reply: &Reply,
    ) -> Option<(Bytes, Vec<Vec<Bytes>>)> {
        let (prefix, [streams, key, position]) = args.split_last_chunk::<3>()?;
        let [_, name, owner, options @ ..] = prefix else {
            return None;
        };
        if !eq(streams, b"STREAMS")
            || position.as_ref() != b">"
            || !options.len().is_multiple_of(2)
            || !options
                .chunks_exact(2)
                .all(|p| eq(&p[0], b"COUNT") || eq(&p[0], b"MAXCOUNT") || eq(&p[0], b"BLOCK"))
        {
            return None;
        }
        let Reply::Streams(streams) = reply else {
            return None;
        };
        let [(Reply::Bulk(actual), Reply::Array(rows))] = streams.as_slice() else {
            return None;
        };
        if actual != key || rows.is_empty() {
            return None;
        }
        let group = self.stream(key).ok()??.groups.get(name)?;
        let last = group.last.bytes();
        let mut commands = Vec::with_capacity(rows.len() + 1);
        for row in rows {
            let Reply::Array(row) = row else { return None };
            let [Reply::Bulk(id), _] = row.as_slice() else {
                return None;
            };
            let delivery = group.pending.get(&Id::parse(id, 0).ok()?)?;
            if delivery.consumer != owner {
                return None;
            }
            commands.push(vec![
                "XCLAIM".into(),
                key.clone(),
                name.clone(),
                owner.clone(),
                "0".into(),
                id.clone(),
                "TIME".into(),
                delivery.time.to_string().into(),
                "RETRYCOUNT".into(),
                delivery.count.to_string().into(),
                "FORCE".into(),
                "JUSTID".into(),
                "LASTID".into(),
                last.clone(),
            ]);
        }
        commands.push(vec![
            "XGROUP".into(),
            "SETID".into(),
            key.clone(),
            name.clone(),
            last,
            "ENTRIESREAD".into(),
            group.read.unwrap_or(-1).to_string().into(),
        ]);
        Some((key.clone(), commands))
    }
}
