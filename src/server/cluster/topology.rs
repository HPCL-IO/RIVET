use super::*;
use db::eq;
use std::io::Write;

#[derive(Serialize, Deserialize)]
struct Table {
    nodes: Vec<String>,
    slots: Vec<u16>,
    #[serde(default)]
    epochs: Vec<u64>,
}

pub(super) fn load(path: &Path, nodes: &[Node]) -> io::Result<(Vec<u16>, Vec<u64>)> {
    let initial = || (0..nodes.len() as u64).collect::<Vec<_>>();
    let names = nodes
        .iter()
        .map(|node| String::from_utf8_lossy(&node.id).into_owned())
        .collect::<Vec<_>>();
    let file = path.join("slots.json");
    match fs::File::open(&file) {
        Ok(data) => {
            let table: Table = serde_json::from_reader(data).map_err(io::Error::other)?;
            if table.nodes != names
                || table.slots.len() != SLOTS
                || table
                    .slots
                    .iter()
                    .any(|i| *i != NONE && usize::from(*i) >= nodes.len())
                || !table.epochs.is_empty() && table.epochs.len() != nodes.len()
            {
                return Err(io::Error::other(
                    "persisted slot table conflicts with the cluster manifest",
                ));
            }
            Ok((
                table.slots,
                if table.epochs.is_empty() {
                    initial()
                } else {
                    table.epochs
                },
            ))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let slots = (0..SLOTS)
                .map(|i| (i * nodes.len() / SLOTS) as u16)
                .collect::<Vec<_>>();
            let epochs = initial();
            save(path, nodes, &slots, &epochs)?;
            Ok((slots, epochs))
        }
        Err(e) => Err(e),
    }
}

pub(super) fn save(dir: &Path, nodes: &[Node], slots: &[u16], epochs: &[u64]) -> io::Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    let table = Table {
        nodes: nodes
            .iter()
            .map(|n| String::from_utf8_lossy(&n.id).into_owned())
            .collect(),
        slots: slots.to_vec(),
        epochs: epochs.to_vec(),
    };
    serde_json::to_writer(&mut temp, &table)?;
    temp.flush()?;
    temp.as_file().sync_all()?;
    temp.persist(dir.join("slots.json"))?;
    persist::sync_directory(dir)
}

pub(super) fn slot_number(raw: &Bytes) -> Result<usize, &'static str> {
    db::integer(raw)
        .ok()
        .and_then(|v| usize::try_from(v).ok())
        .filter(|v| *v < SLOTS)
        .ok_or("ERR Invalid or out of range slot")
}

impl Local {
    pub(super) fn node(&self, id: &Bytes) -> Result<u16, &'static str> {
        self.state
            .nodes
            .iter()
            .position(|n| n.id == *id)
            .map(|i| i as u16)
            .ok_or("ERR Unknown node")
    }
    fn ranges(&self) -> Vec<(usize, usize, u16)> {
        let mut ranges = Vec::new();
        let mut start = 0;
        for i in 1..=SLOTS {
            if i == SLOTS || self.owner(i) != self.owner(start) {
                if self.owner(start) != NONE {
                    ranges.push((start, i - 1, self.owner(start)));
                }
                start = i;
            }
        }
        ranges
    }
    fn slots_reply(&self) -> Reply {
        let slots = self
            .ranges()
            .into_iter()
            .map(|(start, end, index)| {
                let node = &self.state.nodes[usize::from(index)];
                let address = Reply::Array(vec![
                    Reply::Bulk(node.addr.ip().to_string().into()),
                    Reply::Int(i64::from(node.addr.port())),
                    Reply::Bulk(node.id.clone()),
                    Reply::Map(Vec::new()),
                ]);
                Reply::Array(vec![
                    Reply::Int(start as i64),
                    Reply::Int(end as i64),
                    address,
                ])
            })
            .collect();
        Reply::Array(slots)
    }

    fn shards_reply(&self) -> Reply {
        let ranges = self.ranges();
        let shards = self
            .state
            .nodes
            .iter()
            .enumerate()
            .map(|(i, node)| {
                let slots = ranges
                    .iter()
                    .filter(|(_, _, n)| usize::from(*n) == i)
                    .flat_map(|(start, end, _)| {
                        [Reply::Int(*start as i64), Reply::Int(*end as i64)]
                    })
                    .collect();
                let address = Reply::Bulk(node.addr.ip().to_string().into());
                let props = Reply::Map(vec![
                    (Reply::text("id"), Reply::Bulk(node.id.clone())),
                    (Reply::text("endpoint"), address.clone()),
                    (Reply::text("ip"), address),
                    (Reply::text("port"), Reply::Int(node.addr.port() as i64)),
                    (Reply::text("role"), Reply::text("master")),
                    (Reply::text("health"), Reply::text("online")),
                    (Reply::text("replication-offset"), Reply::Int(0)),
                ]);
                Reply::Map(vec![
                    (Reply::text("slots"), Reply::Array(slots)),
                    (Reply::text("nodes"), Reply::Array(vec![props])),
                ])
            })
            .collect();
        Reply::Array(shards)
    }

    fn nodes_reply(&self) -> Reply {
        use std::fmt::Write;
        let mut lines = String::new();
        let ranges = self.ranges();
        for (index, node) in self.state.nodes.iter().enumerate() {
            let flags = if index == usize::from(self.index) {
                "myself,master"
            } else {
                "master"
            };
            write!(
                lines,
                "{} {}@0 {flags} - 0 0 {} connected",
                String::from_utf8_lossy(&node.id),
                node.addr,
                self.state.config_epochs[index].load(Ordering::Acquire)
            )
            .unwrap();
            for (start, end, _) in ranges.iter().filter(|(_, _, n)| usize::from(*n) == index) {
                write!(lines, " {start}").unwrap();
                if start != end {
                    write!(lines, "-{end}").unwrap();
                }
            }
            lines.push('\n');
        }
        Reply::Bulk(lines.into())
    }

    pub(in crate::server) fn command(
        &self,
        db: &Db,
        args: &[Bytes],
    ) -> Result<Reply, &'static str> {
        let (sub, args) = args.split_first().ok_or(db::ARITY)?;
        match (sub.to_ascii_uppercase().as_slice(), args) {
            (b"KEYSLOT", [key]) => Ok(Reply::Int(slot(key) as i64)),
            (b"MYID" | b"MYSHARDID", []) => Ok(Reply::Bulk(
                self.state.nodes[usize::from(self.index)].id.clone(),
            )),
            (b"INFO", []) => {
                let nodes = self.state.nodes.len();
                let slots = self.ranges();
                let assigned: usize = slots.iter().map(|(start, end, _)| end - start + 1).sum();
                let primaries = slots.iter().map(|r| r.2).collect::<HashSet<_>>().len();
                let health = if assigned == SLOTS { "ok" } else { "fail" };
                let epochs = self.state.epochs();
                let current = epochs.iter().max().unwrap();
                let own = epochs[usize::from(self.index)];
                let info = format!(
                    "cluster_state:{health}\r\ncluster_slots_assigned:{assigned}\r\ncluster_slots_ok:{assigned}\r\ncluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_known_nodes:{nodes}\r\ncluster_size:{primaries}\r\ncluster_current_epoch:{current}\r\ncluster_my_epoch:{own}\r\n"
                );
                Ok(Reply::Bulk(info.into()))
            }
            // Shards are co-located primaries. There are no cluster bus links or replica sockets.
            (b"LINKS", []) => Ok(Reply::Array(Vec::new())),
            (b"SLAVES" | b"REPLICAS", [id]) => {
                self.node(id)?;
                Ok(Reply::Array(Vec::new()))
            }
            (b"COUNT-FAILURE-REPORTS", [id]) => {
                self.node(id)?;
                Ok(Reply::Int(0))
            }
            (b"SLOTS", []) => Ok(self.slots_reply()),
            (b"SHARDS", []) => Ok(self.shards_reply()),
            (b"NODES", []) => Ok(self.nodes_reply()),
            (b"COUNTKEYSINSLOT", [raw]) => {
                let s = slot_number(raw)?;
                Ok(Reply::Int(
                    db.data.entries.keys().filter(|k| slot(k) == s).count() as i64,
                ))
            }
            (b"GETKEYSINSLOT", [raw, count]) => {
                let s = slot_number(raw)?;
                let count = usize::try_from(db::integer(count)?).map_err(|_| db::SYNTAX)?;
                Ok(Reply::Array(
                    db.data
                        .entries
                        .keys()
                        .filter(|k| slot(k) == s)
                        .take(count)
                        .cloned()
                        .map(Reply::Bulk)
                        .collect(),
                ))
            }
            (b"SETSLOT", [raw, action]) if eq(action, b"STABLE") => {
                let s = slot_number(raw)?;
                if self.index != self.owner(s)
                    && self.state.importing[s].load(Ordering::Acquire) != self.index
                {
                    return Err("ERR Slot is not owned by this node");
                }
                self.state.importing[s].store(NONE, Ordering::Release);
                self.state.migrating[s].store(NONE, Ordering::Release);
                Ok(Reply::ok())
            }
            (b"SETSLOT", [raw, action, id]) => {
                let s = slot_number(raw)?;
                let target = self.node(id)?;
                if eq(action, b"MIGRATING") && self.owner(s) == self.index && target != self.index {
                    self.state.migrating[s].store(target, Ordering::Release);
                } else if eq(action, b"IMPORTING")
                    && self.owner(s) == target
                    && target != self.index
                {
                    self.state.importing[s].store(self.index, Ordering::Release);
                } else if !eq(action, b"NODE") || target != self.owner(s) {
                    return Err("ERR Invalid slot transition");
                }
                Ok(Reply::ok())
            }
            _ => Err("ERR Unsupported CLUSTER subcommand or invalid arguments"),
        }
    }
}

impl State {
    pub(super) fn epochs(&self) -> Vec<u64> {
        self.config_epochs
            .iter()
            .map(|e| e.load(Ordering::Acquire))
            .collect()
    }
}

pub(in crate::server) fn reconfigures(sub: &[u8]) -> bool {
    matches!(
        sub.to_ascii_uppercase().as_slice(),
        b"ADDSLOTS"
            | b"ADDSLOTSRANGE"
            | b"DELSLOTS"
            | b"DELSLOTSRANGE"
            | b"FLUSHSLOTS"
            | b"SAVECONFIG"
            | b"BUMPEPOCH"
            | b"SET-CONFIG-EPOCH"
    )
}

fn selection(args: &[Bytes], ranges: bool) -> Result<Vec<bool>, &'static str> {
    let width = if ranges { 2 } else { 1 };
    if args.is_empty() || !args.len().is_multiple_of(width) {
        return Err(db::ARITY);
    }
    let mut selected = vec![false; SLOTS];
    for pair in args.chunks_exact(width) {
        let first = slot_number(&pair[0])?;
        let last = slot_number(&pair[width - 1])?;
        if first > last {
            return Err("ERR start slot number is greater than end slot number");
        }
        for flag in &mut selected[first..=last] {
            if std::mem::replace(flag, true) {
                return Err("ERR Slot specified multiple times");
            }
        }
    }
    Ok(selected)
}

impl Local {
    // All shards are locked by the coordinator. Persist the complete table before
    // publishing any change, including a transition through incomplete coverage.
    pub(super) fn reconfigure(
        &self,
        engines: &mut [parking_lot::MutexGuard<'_, Engine>],
        args: &[Bytes],
    ) -> Result<Reply, &'static str> {
        let mut owners: Vec<_> = self
            .state
            .owner
            .iter()
            .map(|v| v.load(Ordering::Acquire))
            .collect();
        let mut epochs = self.state.epochs();
        let me = usize::from(self.index);
        let mut result = Reply::ok();
        let command = args[0].to_ascii_uppercase();
        match (command.as_slice(), &args[1..]) {
            (b"SAVECONFIG", []) => {}
            (b"BUMPEPOCH", []) => {
                let current = *epochs.iter().max().unwrap();
                if current > 0 && current == epochs[me] {
                    return Ok(Reply::Status(format!("STILL {current}")));
                }
                epochs[me] = current.checked_add(1).ok_or("ERR config epoch overflow")?;
                result = Reply::Status(format!("BUMPED {}", epochs[me]));
            }
            (b"SET-CONFIG-EPOCH", [raw]) => {
                if epochs.len() > 1 {
                    return Err(
                        "ERR The user can assign a config epoch only when the node does not know any other node.",
                    );
                }
                if epochs[me] != 0 {
                    return Err("ERR Node config epoch is already non-zero");
                }
                epochs[me] =
                    u64::try_from(db::integer(raw)?).map_err(|_| "ERR Invalid config epoch")?;
            }
            (
                b"ADDSLOTS" | b"ADDSLOTSRANGE" | b"DELSLOTS" | b"DELSLOTSRANGE" | b"FLUSHSLOTS",
                fields,
            ) => {
                let selected = if command == b"FLUSHSLOTS" {
                    if !fields.is_empty() {
                        return Err(db::ARITY);
                    }
                    owners.iter().map(|&n| n == self.index).collect()
                } else {
                    selection(fields, command.ends_with(b"RANGE"))?
                };
                let assign = command.starts_with(b"ADD");
                for (s, owner) in owners.iter_mut().enumerate().filter(|(s, _)| selected[*s]) {
                    if self.state.migrating[s].load(Ordering::Acquire) != NONE
                        || self.state.importing[s].load(Ordering::Acquire) != NONE
                    {
                        return Err("ERR Slot transfer in progress");
                    }
                    if assign {
                        if *owner != NONE {
                            return Err("ERR Slot is already busy");
                        }
                        *owner = self.index;
                    } else {
                        if *owner != self.index {
                            return Err("ERR Slot is not owned by this node");
                        }
                        *owner = NONE;
                    }
                }
                if engines
                    .iter()
                    .any(|e| e.dbs[0].data.entries.keys().any(|k| selected[slot(k)]))
                {
                    return Err("ERR Cannot reassign a slot that still holds keys");
                }
            }
            _ => return Err(db::ARITY),
        }
        if save(&self.state.directory, &self.state.nodes, &owners, &epochs).is_err() {
            self.halt();
            return Err("ERR Failed to save cluster configuration");
        }
        for (s, (cell, owner)) in self.state.owner.iter().zip(&owners).enumerate() {
            let previous = cell.swap(*owner, Ordering::Release);
            if previous != *owner && previous != NONE {
                engines[usize::from(previous)].hub.retire_slot(s);
            }
        }
        for (cell, epoch) in self.state.config_epochs.iter().zip(epochs) {
            cell.store(epoch, Ordering::Release);
        }
        self.state
            .covered
            .store(!owners.contains(&NONE), Ordering::Release);
        Ok(result)
    }
}
