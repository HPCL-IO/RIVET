use super::*;

impl Group {
    pub(super) fn ack(&mut self, id: Id) -> bool {
        let Some(p) = self.pending.remove(&id) else {
            return false;
        };
        if let Some(c) = self.consumers.get_mut(&p.consumer) {
            c.pending.remove(&id);
        }
        true
    }
    pub(super) fn assign(&mut self, id: Id, owner: &Bytes, time: i64, count: i64, now: i64) {
        self.ack(id);
        self.pending.insert(
            id,
            Delivery {
                consumer: owner.clone(),
                time,
                count,
            },
        );
        let c = self
            .consumers
            .entry(owner.clone())
            .or_insert_with(|| Consumer::new(now));
        c.seen = now;
        c.active = Some(now);
        c.pending.insert(id);
    }
}

impl Db {
    pub(super) fn group_command(&mut self, a: &[Bytes], now: i64) -> Result<Reply> {
        let [cmd, key, name, rest @ ..] = a else {
            return Err(ARITY);
        };
        let existing = self.stream(key)?;
        let mut s = existing.cloned().unwrap_or_default();
        let reply = if eq(cmd, b"CREATE") || eq(cmd, b"SETID") {
            let create = eq(cmd, b"CREATE");
            let (raw, opts) = rest.split_first().ok_or(ARITY)?;
            let id = match raw.as_ref() {
                b"$" => s.last,
                b"-" if !create => Id(0, 0),
                b"+" if !create => MAX,
                _ => Id::parse(raw, 0)?,
            };
            let mut mk = false;
            let mut read = None;
            let mut opts = opts.iter();
            while let Some(opt) = opts.next() {
                if create && eq(opt, b"MKSTREAM") {
                    mk = true;
                } else if eq(opt, b"ENTRIESREAD") {
                    let n = integer(opts.next().ok_or(SYNTAX)?)?;
                    if n < -1 {
                        return Err("ERR value for ENTRIESREAD must be positive or -1");
                    }
                    read = Some((n >= 0).then_some(n));
                } else {
                    return Err(SYNTAX);
                }
            }
            if existing.is_none() && !mk {
                return Err("ERR The XGROUP subcommand requires the key to exist");
            }
            if create && s.groups.contains_key(name) {
                return Err("BUSYGROUP Consumer Group name already exists");
            }
            if !create && !s.groups.contains_key(name) {
                return Err(NO_GROUP);
            }
            let group = s.groups.entry(name.clone()).or_default();
            group.last = id;
            group.read = read.flatten();
            Reply::ok()
        } else {
            if existing.is_none() {
                return Err("ERR The XGROUP subcommand requires the key to exist");
            }
            if eq(cmd, b"DESTROY") && rest.is_empty() {
                if s.groups.remove(name).is_none() {
                    return Ok(Reply::Int(0));
                }
                Reply::Int(1)
            } else {
                let [owner] = rest else {
                    return Err(ARITY);
                };
                let group = s.groups.get_mut(name).ok_or(NO_GROUP)?;
                if eq(cmd, b"CREATECONSUMER") {
                    if group.consumers.contains_key(owner) {
                        return Ok(Reply::Int(0));
                    }
                    group.consumers.insert(owner.clone(), Consumer::new(now));
                    Reply::Int(1)
                } else if eq(cmd, b"DELCONSUMER") {
                    let Some(c) = group.consumers.remove(owner) else {
                        return Ok(Reply::Int(0));
                    };
                    for id in &c.pending {
                        group.pending.remove(id);
                    }
                    Reply::Int(c.pending.len() as i64)
                } else {
                    return Err(SYNTAX);
                }
            }
        };
        let event = if eq(cmd, b"CREATE") {
            "xgroup-create"
        } else if eq(cmd, b"SETID") {
            "xgroup-setid"
        } else if eq(cmd, b"CREATECONSUMER") {
            "xgroup-createconsumer"
        } else if eq(cmd, b"DELCONSUMER") {
            "xgroup-delconsumer"
        } else {
            "xgroup-destroy"
        };
        self.write_group(key, s, Some(event));
        Ok(reply)
    }
}
