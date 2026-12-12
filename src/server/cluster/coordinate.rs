use super::super::{blocking, encryption, transactions};
use super::*;
use db::Object;
use parking_lot::MutexGuard;
use std::io::{Read, Write};

mod native;

enum ApplyError {
    Capacity(&'static str),
    Unavailable(String),
}

impl From<ApplyError> for String {
    fn from(error: ApplyError) -> Self {
        match error {
            ApplyError::Capacity(reason) => reason.into(),
            ApplyError::Unavailable(reason) => reason,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Effect {
    node: u16,
    key: Bytes,
    value: Option<Object>,
    deadline: Option<i64>,
}
#[derive(Serialize, Deserialize)]
struct Decision {
    id: [u8; 16],
    effects: Vec<Effect>,
    ownership: Option<(u16, u16)>,
}
type Engines<'a> = Vec<MutexGuard<'a, Engine>>;
const FILE: &str = "pending.rvc";
const AAD: &[u8] = b"RIVET cluster commit v1";

/// Select only commands whose complete key set is fixed by argument position.
/// Script execution, patterns and database-wide operations need the full view.
fn named_keys(commands: &[Request]) -> Option<HashSet<&Bytes>> {
    let mut keys = HashSet::new();
    for request in commands {
        match request.op {
            Op::Mget | Op::Del | Op::Unlink | Op::Exists => keys.extend(request.args.iter()),
            Op::Mset | Op::Msetnx => keys.extend(request.args.iter().step_by(2)),
            Op::Get | Op::Set | Op::Incr | Op::Incrby | Op::Decr | Op::Decrby | Op::Append => {
                keys.insert(request.args.first()?);
            }
            _ => return None,
        }
    }
    Some(keys)
}

fn nodes(state: &State) -> io::Result<Vec<Arc<Mutex<Engine>>>> {
    state
        .nodes
        .iter()
        .map(|n| {
            n.engine
                .upgrade()
                .ok_or_else(|| io::Error::other("cluster shard is unavailable"))
        })
        .collect()
}

fn persist_decision(state: &State, decision: &Decision) -> io::Result<()> {
    let mut tmp = tempfile::NamedTempFile::new_in(&state.directory)?;
    if let Some(key) = &state.key {
        tmp.write_all(b"RVC1E")?;
        let mut cipher = encryption::Encoder::new(&mut tmp, key, AAD)?;
        bincode::serialize_into(&mut cipher, decision).map_err(io::Error::other)?;
        cipher.finish()?;
    } else {
        tmp.write_all(b"RVC1P")?;
        bincode::serialize_into(&mut tmp, decision).map_err(io::Error::other)?;
    }
    tmp.as_file().sync_all()?;
    tmp.persist_noclobber(state.directory.join(FILE))?;
    persist::sync_directory(&state.directory)
}

fn effect(engine: &mut Engine, change: &Effect) {
    let db = &mut engine.dbs[0];
    match &change.value {
        Some(v) => db.store(&change.key, v.clone(), change.deadline),
        None => {
            db.delete(&change.key);
        }
    }
}

fn receipt_matches(engine: &Engine, id: &[u8; 16]) -> bool {
    matches!(engine.dbs[RECEIPT_DB].data.entries.get(b"decision".as_slice()).map(|e| &e.value),
        Some(Object::String(bytes)) if bytes.read().is_ok_and(|b| b.as_ref() == id))
}

fn mark(engine: &mut Engine, decision: &Decision) {
    engine.dbs[RECEIPT_DB].store(
        &Bytes::from_static(b"decision"),
        Object::string(Bytes::copy_from_slice(&decision.id)),
        None,
    );
}

fn finish(state: &State, engines: &mut Engines<'_>, decision: &Decision) -> io::Result<()> {
    let affected: HashSet<_> = decision
        .effects
        .iter()
        .map(|e| usize::from(e.node))
        .collect();
    let history_owner = affected
        .iter()
        .copied()
        .min()
        .filter(|_| decision.ownership.is_none());
    let mut order: Vec<_> = affected.iter().copied().collect();
    order.sort_unstable();
    let mut moved = std::collections::HashMap::new();
    if let Some((_, target)) = decision.ownership {
        order.sort_by_key(|i| *i != usize::from(target));
        for entry in decision
            .effects
            .iter()
            .filter(|e| e.node != target && e.value.is_none())
        {
            let receipt = &engines[usize::from(entry.node)].dbs[RECEIPT_DB];
            moved.insert(entry.key.clone(), feed::version(receipt, &entry.key)?);
        }
    }
    let mut revision = state.sequence.load(Ordering::Acquire);
    for i in order {
        let engine = &mut engines[i];
        let pending =
            history_owner == Some(i) && !feed::recorded(&engine.dbs[RECEIPT_DB], &decision.id);
        if receipt_matches(engine, &decision.id) && !pending {
            continue;
        }
        if pending {
            let mut rows = decision
                .effects
                .iter()
                .map(|e| (e.key.clone(), e.value.clone()))
                .collect();
            revision = engine.stage_cluster_batch(state, &mut rows)?;
            feed::mark(&mut engine.dbs[RECEIPT_DB], &decision.id);
        }
        for entry in decision.effects.iter().filter(|e| usize::from(e.node) == i) {
            let next = if entry.value.is_none() {
                None
            } else if decision.ownership.is_none() {
                Some(revision)
            } else {
                moved.get(&entry.key).copied().filter(|r| *r != 0)
            };
            feed::set_version(&mut engine.dbs[RECEIPT_DB], &entry.key, next);
        }
        mark(engine, decision);
        engine.commit_journal()?;
        engine.sync_journal()?;
    }
    if let Some((s, n)) = decision.ownership {
        let mut slots: Vec<_> = state
            .owner
            .iter()
            .map(|a| a.load(Ordering::Acquire))
            .collect();
        let previous = slots[usize::from(s)];
        slots[usize::from(s)] = n;
        topology::save(&state.directory, &state.nodes, &slots, &state.epochs())?;
        if previous != n && previous != NONE {
            engines[usize::from(previous)]
                .hub
                .retire_slot(usize::from(s));
        }
        state.owner[usize::from(s)].store(n, Ordering::Release);
        state.importing[usize::from(s)].store(NONE, Ordering::Release);
        state.migrating[usize::from(s)].store(NONE, Ordering::Release);
    }
    fs::remove_file(state.directory.join(FILE))?;
    persist::sync_directory(&state.directory)
}

pub(super) fn recover(state: &State) -> io::Result<()> {
    let path = state.directory.join(FILE);
    let mut file = match fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        other => other?,
    };
    let mut header = [0; 5];
    file.read_exact(&mut header)?;
    let decision: Decision = match (&header, &state.key) {
        (b"RVC1P", None) => bincode::deserialize_from(file),
        (b"RVC1E", Some(key)) => {
            let len = file.metadata()?.len() - 5;
            let mut reader = encryption::Decoder::new(file, len, key, AAD)?;
            let result = bincode::deserialize_from(&mut reader);
            if reader.read(&mut [0])? != 0 {
                return Err(io::Error::other("trailing decision bytes"));
            }
            result
        }
        _ => return Err(io::Error::other("invalid cluster decision format or key")),
    }
    .map_err(io::Error::other)?;
    if decision
        .effects
        .iter()
        .any(|e| usize::from(e.node) >= state.nodes.len())
        || decision
            .ownership
            .is_some_and(|(s, n)| usize::from(s) >= SLOTS || usize::from(n) >= state.nodes.len())
    {
        return Err(io::Error::other(
            "invalid shard or slot in cluster decision",
        ));
    }
    let nodes = nodes(state)?;
    let mut engines: Engines = nodes.iter().map(|m| m.lock()).collect();
    for entry in &decision.effects {
        let engine = &mut engines[usize::from(entry.node)];
        if !receipt_matches(engine, &decision.id) {
            effect(engine, entry);
        }
    }
    finish(state, &mut engines, &decision)
}

impl Local {
    pub(in crate::server) fn coordinated(&self, s: &Session, r: &Request) -> bool {
        if !s.authed || !super::super::arity(r.op, r.args.len()) {
            return false;
        }
        if s.queue.is_some() && r.op != Op::Exec {
            return false;
        }
        if r.op == Op::Rvcluster
            || (r.op == Op::Rvcas && r.args.first().is_some_and(|id| id.len() == 32))
        {
            return true;
        }
        if r.op == Op::Cluster {
            return topology::reconfigures(&r.args[0])
                || r.args.len() == 4
                    && db::eq(&r.args[0], b"SETSLOT")
                    && db::eq(&r.args[2], b"NODE");
        }
        let joint = |item: &Request| {
            if matches!(
                item.op,
                Op::Eval
                    | Op::EvalRo
                    | Op::Evalsha
                    | Op::EvalshaRo
                    | Op::Fcall
                    | Op::FcallRo
                    | Op::Sort
                    | Op::SortRo
            ) {
                return true;
            }
            let mut slots = keys(item).into_iter().map(|k| slot(k));
            slots.next().is_some_and(|first| slots.any(|s| s != first))
        };
        if r.op == Op::Exec {
            return s.queue.as_ref().is_some_and(|q| {
                q.iter().any(|cmd| {
                    joint(cmd) || keys(cmd).iter().any(|k| self.owner(slot(k)) != self.index)
                })
            });
        }
        transactions::data_command(r.op) && joint(r)
    }
    pub(in crate::server) fn execute(
        &self,
        s: &mut Session,
        r: Request,
    ) -> (crate::server::Replies, Option<blocking::Waiting>) {
        let result = self.execute_checked(s, r).unwrap_or_else(Reply::Error);
        (smallvec::smallvec![result], None)
    }
    fn execute_checked(&self, s: &mut Session, r: Request) -> Result<Reply, String> {
        let nodes = nodes(&self.state).map_err(|e| e.to_string())?;
        let mut engines: Engines = nodes.iter().map(|m| m.lock()).collect();
        if self.state.fault.load(Ordering::Acquire) {
            return Err("CLUSTERDOWN recovery required".into());
        }
        let me = usize::from(self.index);
        let origin = engines[me].acl.clone();
        if engines
            .iter()
            .any(|node| !origin.same_user(&node.acl, &s.user))
        {
            return Err(
                "NOPERM cross-shard commands require matching user rules on every shard".into(),
            );
        }
        if engines.iter().any(|e| e.journal_ok().is_err()) {
            return Err("CLUSTERDOWN participant journal unavailable".into());
        }
        let home = &mut engines[me];
        home.acl.check(&s.user, r.op, &r.args, "toplevel", s.addr)?;
        home.acl
            .audit(s, r.op, &r.args, "requested")
            .map_err(|e| e.to_string())?;
        if r.op == Op::Cluster && topology::reconfigures(&r.args[0]) {
            return self
                .reconfigure(&mut engines, &r.args)
                .map_err(str::to_owned);
        }
        if !self.state.covered.load(Ordering::Acquire) {
            return Err("CLUSTERDOWN The cluster is down".into());
        }
        let administrative = matches!(r.op, Op::Rvcluster | Op::Cluster);
        if administrative {
            return self.manage(&mut engines, &r.args, r.op);
        }
        let txn = r.op == Op::Exec;
        let rollback = txn && s.rollback;
        let mut guard = None;
        let commands = if txn {
            let q = s.queue.take().ok_or("ERR EXEC without MULTI")?;
            for (i, k, _) in &s.watches {
                let now = home.now();
                home.dbs[*i].expire_key(k, now);
            }
            let changed = s
                .watches
                .iter()
                .any(|(_, _, token)| token.load(Ordering::Relaxed));
            home.unwatch(s);
            if s.dirty {
                return Err("EXECABORT Transaction discarded because of previous errors".into());
            }
            if changed {
                return Ok(Reply::NullArray);
            }
            q
        } else if r.op == Op::Rvcas {
            let (pairs, child) = transactions::guarded_request(&r.args)?;
            guard = Some((r.args[0].clone(), pairs.to_vec()));
            vec![child]
        } else {
            vec![r]
        };
        for cmd in &commands {
            if !transactions::data_command(cmd.op)
                || super::super::db::pop::blocking(cmd.op)
                || matches!(
                    cmd.op,
                    Op::Rvcas | Op::Flushall | Op::Xread | Op::Xreadgroup
                )
            {
                return Err("ERR command unavailable in a cross-shard transaction".into());
            }
            home.acl.check(
                &s.user,
                cmd.op,
                &cmd.args,
                if txn { "multi" } else { "toplevel" },
                s.addr,
            )?;
            if txn {
                home.acl
                    .audit(s, cmd.op, &cmd.args, "requested")
                    .map_err(|e| e.to_string())?;
            }
        }
        if self
            .state
            .migrating
            .iter()
            .any(|v| v.load(Ordering::Acquire) != NONE)
            || self
                .state
                .importing
                .iter()
                .any(|v| v.load(Ordering::Acquire) != NONE)
        {
            return Err("TRYAGAIN Slot migration in progress".into());
        }
        let now = home.now();
        let mut scratch = Db::new(home.dbs[0].data.capacity, self.state.epoch.clone());
        scratch.list_limits = home.dbs[0].list_limits;
        scratch.zset_limits = home.dbs[0].zset_limits;
        scratch.collection_limits = home.dbs[0].collection_limits;
        if engines.iter().any(|e| {
            commands
                .iter()
                .any(|cmd| e.readonly_replica(cmd.op, &cmd.args))
        }) {
            return Err("READONLY a participant is following a primary".into());
        }
        if engines.iter().any(|e| {
            !e.can_accept_writes()
                && commands
                    .iter()
                    .any(|cmd| e.requires_writable_db(cmd.op, &cmd.args))
        }) {
            return Err("NOREPLICAS Not enough good replicas to write.".into());
        }
        for engine in &mut engines {
            engine.dbs[0].expire_due(now, usize::MAX);
            engine.commit_journal().map_err(|e| e.to_string())?;
        }
        if let Some(keys) = named_keys(&commands) {
            for k in keys {
                let db = &engines[usize::from(self.owner(slot(k)))].dbs[0];
                if let Some(v) = db.data.entries.get(k) {
                    scratch.store(k, v.value.clone(), db.deadlines.get(k).copied());
                }
            }
        } else {
            for engine in &engines {
                let db = &engine.dbs[0];
                for (k, v) in &db.data.entries {
                    scratch.store(k, v.value.clone(), db.deadlines.get(k).copied());
                }
            }
        }
        if let Some((epoch, pairs)) = guard {
            let mut valid = epoch == self.state.epoch;
            for pair in pairs.chunks_exact(2) {
                let requested = u64::try_from(db::integer(&pair[1])?).map_err(|_| db::SYNTAX)?;
                let shard = &engines[usize::from(self.owner(slot(&pair[0])))];
                let revision = feed::key_revision(shard, &pair[0]).map_err(|e| e.to_string())?;
                valid &= revision == requested;
            }
            if !valid {
                return Err("STALE revision or epoch changed".into());
            }
        }
        scratch.cluster_keys = Some(HashSet::new());
        let home = &mut engines[me];
        let original = std::mem::replace(&mut home.dbs[0], scratch);
        let mut replies = Vec::new();
        for cmd in &commands {
            let reply = home.command_inner(s, cmd, now);
            let failed = reply.error_message().is_some();
            replies.push(reply);
            if failed && rollback {
                break;
            }
        }
        let mut scratch = std::mem::replace(&mut home.dbs[0], original);
        if rollback && let Some(err) = replies.last().and_then(Reply::error_message) {
            return Err(format!("EXECABORT command {}: {err}", replies.len()));
        }
        let mut effects = Vec::new();
        for k in scratch.cluster_keys.take().unwrap_or_default() {
            let slot = slot(&k);
            if self.state.migrating[slot].load(Ordering::Acquire) != NONE {
                return Err("TRYAGAIN Slot migration in progress".into());
            }
            effects.push(Effect {
                node: self.owner(slot),
                value: scratch.data.entries.get(&k).map(|e| e.value.clone()),
                deadline: scratch.deadlines.get(&k).copied(),
                key: k,
            });
        }
        if !effects.is_empty() {
            self.apply(
                &mut engines,
                Decision {
                    id: [0; 16],
                    effects,
                    ownership: None,
                },
            )?;
        }
        Ok(if txn {
            Reply::Array(replies)
        } else {
            replies.pop().unwrap()
        })
    }
    fn manage(&self, engines: &mut Engines<'_>, a: &[Bytes], op: Op) -> Result<Reply, String> {
        match a {
            [sub, key] if db::eq(sub, b"GET") => {
                let slot = slot(key);
                let mut owner = self.owner(slot);
                let target = self.state.migrating[slot].load(Ordering::Acquire);
                if target != NONE
                    && !engines[usize::from(owner)].dbs[0]
                        .data
                        .entries
                        .contains_key(key)
                {
                    owner = target;
                }
                let engine = &mut engines[usize::from(owner)];
                let now = engine.now();
                engine.dbs[0].expire_key(key, now);
                engine.commit_journal().map_err(|e| e.to_string())?;
                let entry = engine.dbs[0].data.entries.get(key);
                let revision = feed::key_revision(engine, key).map_err(|e| e.to_string())?;
                Ok(Reply::Array(vec![
                    Reply::Bulk(self.state.epoch.clone()),
                    Reply::Int(revision as i64),
                    entry.map_or(Reply::Null, |e| e.value.reply()),
                ]))
            }
            [sub] if db::eq(sub, b"CURSOR") => Ok(Reply::Array(vec![
                Reply::Bulk(self.state.epoch.clone()),
                Reply::Int(self.state.sequence.load(Ordering::Acquire) as i64),
            ])),
            [sub] if db::eq(sub, b"SNAPSHOT") => {
                let mut rows = Vec::new();
                for e in engines {
                    let now = e.now();
                    e.dbs[0].expire_due(now, usize::MAX);
                    e.commit_journal().map_err(|e| e.to_string())?;
                    rows.extend(
                        e.dbs[0]
                            .data
                            .entries
                            .iter()
                            .map(|(k, v)| (Reply::Bulk(k.clone()), v.value.reply())),
                    );
                }
                Ok(Reply::Array(vec![
                    Reply::Bulk(self.state.epoch.clone()),
                    Reply::Int(self.state.sequence.load(Ordering::Acquire) as i64),
                    Reply::Map(rows),
                ]))
            }
            [sub, epoch, rev, count] if db::eq(sub, b"CHANGES") => {
                let n = u64::try_from(db::integer(rev)?).map_err(|_| db::SYNTAX)?;
                let limit = usize::try_from(db::integer(count)?)
                    .map_err(|_| db::SYNTAX)?
                    .clamp(1, 4096);
                if epoch != &self.state.epoch
                    || n > self.state.sequence.load(Ordering::Acquire)
                    || engines.iter().any(|e| e.cluster_log.dropped > n)
                {
                    return Err("LAGGED cluster history unavailable".into());
                }
                let mut rows: Vec<_> = engines
                    .iter()
                    .flat_map(|e| e.cluster_log.batches.iter())
                    .filter(|(v, _)| *v > n)
                    .collect();
                rows.sort_unstable_by_key(|(v, _)| *v);
                let page = rows
                    .into_iter()
                    .take(limit)
                    .map(|(revision, batch)| {
                        Ok(Reply::Array(vec![
                            Reply::Int(*revision as i64),
                            feed::reply(batch)?,
                        ]))
                    })
                    .collect::<io::Result<Vec<_>>>()
                    .map_err(|e| e.to_string())?;
                Ok(Reply::Array(page))
            }
            _ => {
                let (s, target) = match a {
                    [sub, raw, id] if db::eq(sub, b"MOVE") => {
                        (topology::slot_number(raw)?, self.node(id)?)
                    }
                    [sub, raw, mode, id]
                        if op == Op::Cluster
                            && db::eq(sub, b"SETSLOT")
                            && db::eq(mode, b"NODE") =>
                    {
                        (topology::slot_number(raw)?, self.node(id)?)
                    }
                    _ => return Err(db::SYNTAX.into()),
                };
                let from = self.owner(s);
                if from == target {
                    return Ok(Reply::ok());
                }
                if self.index != from && self.index != target {
                    return Err("ERR submit slot transfer to the source or destination".into());
                }
                let src = &engines[usize::from(from)].dbs[0];
                let dest = &engines[usize::from(target)].dbs[0];
                let mut effects = Vec::new();
                for (k, item) in src.data.entries.iter().filter(|(k, _)| slot(k) == s) {
                    if dest.data.entries.contains_key(k) {
                        return Err("BUSYKEY conflicting destination key".into());
                    }
                    effects.push(Effect {
                        node: target,
                        key: k.clone(),
                        value: Some(item.value.clone()),
                        deadline: src.deadlines.get(k).copied(),
                    });
                    effects.push(Effect {
                        node: from,
                        key: k.clone(),
                        value: None,
                        deadline: None,
                    });
                }
                self.apply(
                    engines,
                    Decision {
                        id: [0; 16],
                        effects,
                        ownership: Some((s as u16, target)),
                    },
                )?;
                Ok(Reply::ok())
            }
        }
    }
    fn apply(&self, engines: &mut Engines<'_>, mut decision: Decision) -> Result<(), ApplyError> {
        getrandom::fill(&mut decision.id).map_err(|e| ApplyError::Unavailable(e.to_string()))?;
        let before: Vec<_> = engines
            .iter()
            .map(|e| (e.admin.memory_limit().0 != 0).then(|| e.live_bytes()))
            .collect();
        for e in engines.iter_mut() {
            e.dbs[0].begin_transaction();
        }
        for change in &decision.effects {
            effect(&mut engines[usize::from(change.node)], change);
        }
        let failed = engines.iter_mut().zip(before).find_map(|(e, size)| {
            let size = size?;
            let cap = e.admin.memory_limit().0;
            if decision.ownership.is_some()
                && cap > 0
                && e.live_bytes() > cap
                && e.live_bytes() > size
            {
                Some("OOM slot migration exceeds destination maxmemory")
            } else {
                e.enforce_memory(size).err()
            }
        });
        if let Some(msg) = failed {
            for e in engines {
                e.dbs[0].end_transaction(false);
            }
            return Err(ApplyError::Capacity(msg));
        }
        decision.effects.clear();
        for (node, e) in engines.iter().enumerate() {
            if let Some(rows) = &e.dbs[0].journal_keys {
                decision.effects.extend(rows.iter().map(|(k, v)| Effect {
                    node: node as u16,
                    key: k.clone(),
                    deadline: v.expires,
                    value: v.value.clone(),
                }));
            }
        }
        if let Err(error) = persist_decision(&self.state, &decision) {
            for e in engines.iter_mut() {
                e.dbs[0].end_transaction(false);
            }
            if self.state.directory.join(FILE).exists() {
                self.state.fault.store(true, Ordering::Release);
            }
            return Err(ApplyError::Unavailable(format!(
                "MISCONF cluster decision: {error}"
            )));
        }
        for e in engines.iter_mut() {
            e.dbs[0].end_transaction(true);
            if let Some(keys) = &mut e.dbs[0].cluster_keys {
                keys.clear();
            }
        }
        if let Err(e) = finish(&self.state, engines, &decision) {
            self.state.fault.store(true, Ordering::Release);
            return Err(ApplyError::Unavailable(format!(
                "CLUSTERDOWN cluster decision needs recovery: {e}"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_skips_a_participant_with_a_durable_receipt() {
        let root = tempfile::tempdir().unwrap();
        let cfgs = [0, 1].map(|i| Config {
            journal: Some(root.path().join(format!("{i}.wal"))),
            ..Default::default()
        });
        let decision = Decision {
            id: [13; 16],
            effects: (0..2)
                .map(|node| Effect {
                    node,
                    key: Bytes::from_static(b"k"),
                    value: Some(Object::string(Bytes::from_static(b"value"))),
                    deadline: None,
                })
                .collect(),
            ownership: None,
        };
        let open = || {
            cfgs.each_ref()
                .map(|cfg| Arc::new(Mutex::new(Engine::new(cfg).unwrap())))
        };
        let state = |engines: &[Arc<Mutex<Engine>>; 2]| State {
            nodes: engines
                .iter()
                .enumerate()
                .map(|(i, e)| Node {
                    id: format!("node-{i}").into(),
                    addr: ([127, 0, 0, 1], 4000 + i as u16).into(),
                    engine: Arc::downgrade(e),
                })
                .collect(),
            owner: vec![],
            covered: AtomicBool::new(true),
            config_epochs: vec![],
            migrating: vec![],
            importing: vec![],
            directory: root.path().into(),
            epoch: Bytes::new(),
            sequence: AtomicU64::new(0),
            fault: AtomicBool::new(false),
            key: None,
        };
        let first_revision = {
            let engines = open();
            persist_decision(&state(&engines), &decision).unwrap();
            let mut first = engines[0].lock();
            effect(&mut first, &decision.effects[0]);
            let mut rows = decision
                .effects
                .iter()
                .map(|e| (e.key.clone(), e.value.clone()))
                .collect();
            first
                .stage_cluster_batch(&state(&engines), &mut rows)
                .unwrap();
            feed::mark(&mut first.dbs[RECEIPT_DB], &decision.id);
            mark(&mut first, &decision);
            first.commit_journal().unwrap();
            first.sync_journal().unwrap();
            first.journal.as_ref().unwrap().revision
        };
        let engines = open();
        let state = state(&engines);
        let (_, latest) = feed::restore(&state.nodes).unwrap();
        state.sequence.store(latest, Ordering::Release);
        recover(&state).unwrap();
        assert_eq!(state.sequence.load(Ordering::Acquire), 1);
        assert_eq!(engines[0].lock().cluster_log.batches.len(), 1);
        assert!(!root.path().join(FILE).exists());
        for engine in &engines {
            let e = engine.lock();
            assert!(receipt_matches(&e, &decision.id));
            assert_eq!(e.journal.as_ref().unwrap().revision, first_revision + 2);
            assert_eq!(
                e.dbs[0].data.entries[b"k".as_slice()].value.reply(),
                Reply::text("value")
            );
        }
    }
}
