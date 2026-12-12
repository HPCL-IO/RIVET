use super::*;
use db::eq;
use std::io::Write;

#[derive(Serialize, Deserialize)]
struct Table {
    nodes: Vec<String>,
    slots: Vec<u16>,
}

pub(super) fn load(path: &Path, nodes: &[Node]) -> io::Result<Vec<u16>> {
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
                || table.slots.iter().any(|i| usize::from(*i) >= nodes.len())
            {
                return Err(io::Error::other(
                    "persisted slot table conflicts with the cluster manifest",
                ));
            }
            Ok(table.slots)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let slots = (0..SLOTS)
                .map(|i| (i * nodes.len() / SLOTS) as u16)
                .collect::<Vec<_>>();
            save(path, nodes, &slots)?;
            Ok(slots)
        }
        Err(e) => Err(e),
    }
}

pub(super) fn save(dir: &Path, nodes: &[Node], slots: &[u16]) -> io::Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    let table = Table {
        nodes: nodes
            .iter()
            .map(|n| String::from_utf8_lossy(&n.id).into_owned())
            .collect(),
        slots: slots.to_vec(),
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
                ranges.push((start, i - 1, self.owner(start)));
                start = i;
            }
        }
        ranges
    }
    pub(in crate::server) fn command(
        &self,
        db: &Db,
        args: &[Bytes],
    ) -> Result<Reply, &'static str> {
        let (sub, args) = args.split_first().ok_or(db::ARITY)?;
        let me = &self.state.nodes[self.index as usize];
        match (sub.to_ascii_uppercase().as_slice(),args){
            (b"KEYSLOT",[key])=>Ok(Reply::Int(slot(key) as i64)),
            (b"MYID"|b"MYSHARDID",[])=>Ok(Reply::Bulk(me.id.clone())),
            (b"INFO",[])=>Ok(Reply::Bulk(format!("cluster_state:ok\r\ncluster_slots_assigned:{SLOTS}\r\ncluster_slots_ok:{SLOTS}\r\ncluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_known_nodes:{}\r\ncluster_size:{}\r\ncluster_current_epoch:1\r\n",self.state.nodes.len(),self.state.nodes.len()).into())),
            (b"SLOTS",[])=>Ok(Reply::Array(self.ranges().into_iter().map(|(a,b,n)|{
                let node=&self.state.nodes[n as usize];
                Reply::Array(vec![Reply::Int(a as i64),Reply::Int(b as i64),Reply::Array(vec![
                    Reply::Bulk(node.addr.ip().to_string().into()),Reply::Int(i64::from(node.addr.port())),Reply::Bulk(node.id.clone()),Reply::Map(Vec::new())])])
            }).collect())),
            (b"SHARDS",[])=>{
                let ranges=self.ranges();
                Ok(Reply::Array(self.state.nodes.iter().enumerate().map(|(i,node)|{
                    let slots=ranges.iter().filter(|(_,_,n)|usize::from(*n)==i).flat_map(|(a,b,_)|[Reply::Int(*a as i64),Reply::Int(*b as i64)]).collect();
                    let addr=Reply::Bulk(node.addr.ip().to_string().into());
                    let props=Reply::Map(vec![
                        (Reply::text("id"),Reply::Bulk(node.id.clone())),(Reply::text("endpoint"),addr.clone()),
                        (Reply::text("ip"),addr),(Reply::text("port"),Reply::Int(node.addr.port() as i64)),
                        (Reply::text("role"),Reply::text("master")),(Reply::text("health"),Reply::text("online")),
                        (Reply::text("replication-offset"),Reply::Int(0)),
                    ]);
                    Reply::Map(vec![(Reply::text("slots"),Reply::Array(slots)),(Reply::text("nodes"),Reply::Array(vec![props]))])
                }).collect()))
            }
            (b"NODES",[])=>{
                let ranges=self.ranges();
                let mut lines=String::new();
                use std::fmt::Write;
                for (i,node) in self.state.nodes.iter().enumerate(){
                    write!(lines,"{} {}@0 {}master - 0 0 1 connected",String::from_utf8_lossy(&node.id),node.addr,
                            if i==self.index as usize{"myself,"}else{""}).unwrap();
                    for (a,b,_) in ranges.iter().filter(|(_,_,n)|usize::from(*n)==i){
                        if a==b{write!(lines," {a}").unwrap();}else{write!(lines," {a}-{b}").unwrap();}
                    }
                    lines.push('\n');
                }Ok(Reply::Bulk(lines.into()))
            }
            (b"COUNTKEYSINSLOT",[raw])=>{let s=slot_number(raw)?; Ok(Reply::Int(db.data.entries.keys().filter(|k|slot(k)==s).count() as i64))}
            (b"GETKEYSINSLOT",[raw,count])=>{
                let s=slot_number(raw)?;let n=usize::try_from(db::integer(count)?).map_err(|_|db::SYNTAX)?;
                Ok(Reply::Array(db.data.entries.keys().filter(|k|slot(k)==s).take(n).cloned().map(Reply::Bulk).collect()))
            }
            (b"SETSLOT",[raw,action]) if eq(action,b"STABLE")=>{
                let s=slot_number(raw)?;
                if self.index!=self.owner(s) && self.state.importing[s].load(Ordering::Acquire)!=self.index {return Err("ERR Slot is not owned by this node");}
                self.state.importing[s].store(NONE,Ordering::Release);self.state.migrating[s].store(NONE,Ordering::Release);Ok(Reply::ok())
            }
            (b"SETSLOT",[raw,action,id])=>{
                let s=slot_number(raw)?;let n=self.node(id)?;
                if eq(action,b"MIGRATING") && self.owner(s)==self.index && n!=self.index{
                    self.state.migrating[s].store(n,Ordering::Release);
                }else if eq(action,b"IMPORTING") && self.owner(s)==n && n!=self.index{
                    self.state.importing[s].store(self.index,Ordering::Release);
                }else if eq(action,b"NODE") && n==self.owner(s){return Ok(Reply::ok());}
                else{return Err("ERR Invalid slot transition");}
                Ok(Reply::ok())
            }
            _=>Err("ERR Unsupported CLUSTER subcommand or invalid arguments")
        }
    }
}
