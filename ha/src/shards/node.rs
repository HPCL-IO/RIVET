use super::{
    Catalogue, Options, Peers, State, Storage, Transfer, Volume, hex, is_storage_failure,
    keys::{SLOTS, slot},
    now_ms, parse_int,
    peers::PeerTls,
    sha1_hex,
};
use crate::{
    Error, Result, cli,
    etcd::{Image, RETENTION, b64, raw, upper},
    quorum::decode_plan,
    session::{Backend, Mode, parse_frames},
    token_hex,
    worker::Worker,
};
use aws_lc_rs::digest;
use bytes::Bytes;
use rivet_wire::{resp::Resp, rvt1::Value};
use serde_json::{Value as Json, json};
use std::{
    collections::HashSet,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

pub const ATTEMPTS: usize = 32;
pub const PAGE: usize = 256;
const MAINTENANCE: Duration = Duration::from_millis(250);
const MOVE_POLL: Duration = Duration::from_millis(30);
const FEED_BYTES: usize = 16 << 20;
const CROSSSLOT: &[u8] = b"-CROSSSLOT Keys in request do not hash to the same slot\r\n";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    pub name: String,
    pub host: String,
    pub port: u16,
}

impl Member {
    pub fn address(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

pub fn member_id(name: &str) -> String {
    sha1_hex(name.as_bytes())
}

pub fn parse_members(text: &str) -> Result<Vec<Member>> {
    let parsed: Json =
        serde_json::from_str(text).map_err(|error| Error::invalid(error.to_string()))?;
    let entries = parsed
        .as_array()
        .filter(|entries| (1..=256).contains(&entries.len()))
        .ok_or_else(|| Error::invalid("expected 1 to 256 shard members"))?;
    let mut members = Vec::with_capacity(entries.len());
    for entry in entries {
        let invalid = || Error::invalid("invalid advertised member");
        let name = entry
            .get("name")
            .and_then(Json::as_str)
            .filter(|name| cli::valid_group(name))
            .ok_or_else(invalid)?;
        let host = entry
            .get("host")
            .and_then(Json::as_str)
            .filter(|host| !host.is_empty())
            .ok_or_else(invalid)?;
        let port = entry
            .get("port")
            .and_then(Json::as_u64)
            .and_then(|port| u16::try_from(port).ok())
            .filter(|port| *port >= 1)
            .ok_or_else(invalid)?;
        members.push(Member {
            name: name.to_owned(),
            host: host.to_owned(),
            port,
        });
    }
    let names: HashSet<&str> = members.iter().map(|m| m.name.as_str()).collect();
    let addresses: HashSet<(&str, u16)> =
        members.iter().map(|m| (m.host.as_str(), m.port)).collect();
    if names.len() != members.len() || addresses.len() != members.len() {
        return Err(Error::invalid("shard names and addresses must be unique"));
    }
    Ok(members)
}

pub fn load_members(path: &Path) -> Result<Vec<Member>> {
    let text = std::fs::read_to_string(path).map_err(|error| cli::located(path, error))?;
    parse_members(&text)
}

pub struct Local {
    pub volume: Volume,
    pub worker: Worker,
    verified: bool,
    seen: Option<u64>,
}

pub struct Cut {
    pub state: State,
    pub head: Vec<u8>,
    pub revision: i64,
}

pub struct Shards {
    pub members: Vec<Member>,
    pub member: usize,
    pub ids: Vec<String>,
    pub(super) storage: Arc<Storage>,
    pub(super) store: Catalogue,
    pub(super) peers: Peers,
    move_timeout: Duration,
    pub(super) local: Mutex<Local>,
}

pub(super) async fn view(worker: &mut Worker, image: &[u8]) -> Result<Resp> {
    Ok(Resp::from(worker.call("RVREPL", &[b"VIEW", image]).await?))
}

pub(super) async fn deadline(worker: &mut Worker, image: &[u8]) -> Result<Option<i64>> {
    match worker
        .call("RVREPL", &[b"VIEW", image, b"DEADLINE"])
        .await?
    {
        Value::Null => Ok(None),
        Value::Int(at) => Ok(Some(at)),
        _ => Err(Error::invalid("invalid worker deadline")),
    }
}

pub(super) async fn command_keys(worker: &mut Worker, command: &[Bytes]) -> Result<Vec<Bytes>> {
    let mut args: Vec<&[u8]> = Vec::with_capacity(command.len() + 1);
    args.push(b"GETKEYS");
    args.extend(command.iter().map(Bytes::as_ref));
    Ok(match worker.call("COMMAND", &args).await? {
        Value::Array(items) | Value::Set(items) => items
            .iter()
            .filter_map(|item| item.text().map(Bytes::copy_from_slice))
            .collect(),
        _ => Vec::new(),
    })
}

pub fn decode_changes(plain: &[u8]) -> Result<Vec<Image>> {
    let invalid = || Error::invalid("invalid shard change record");
    let parsed: Json = serde_json::from_slice(plain).map_err(|_| invalid())?;
    let Some([_, rows]) = parsed.as_array().map(Vec::as_slice) else {
        return Err(invalid());
    };
    rows.as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(|row| match row.as_array().map(Vec::as_slice) {
            Some([Json::String(key), Json::Null]) => Ok((Bytes::from(raw(key)?), None)),
            Some([Json::String(key), Json::String(image)]) => {
                Ok((Bytes::from(raw(key)?), Some(Bytes::from(raw(image)?))))
            }
            _ => Err(invalid()),
        })
        .collect()
}

pub fn update_digest(context: &mut digest::Context, key: &[u8], image: &[u8]) {
    for part in [key, image] {
        context.update(&(part.len() as u64).to_be_bytes());
        context.update(part);
    }
}

fn revision_prefix(revision: i64) -> Result<[u8; 8]> {
    u64::try_from(revision)
        .map(u64::to_be_bytes)
        .map_err(|_| Error::invalid("negative shard key revision"))
}

fn is_worker_failure(error: &Error) -> bool {
    matches!(error, Error::Server(_)) || error.is_transport() && !is_storage_failure(error)
}

pub fn intervals(state: &State) -> Vec<(u16, u16, usize)> {
    let mut found = Vec::new();
    let mut start = 0;
    let mut previous = state.owner(0);
    for number in 1..SLOTS {
        let current = state.owner(number);
        if current != previous {
            found.push((start, number - 1, previous));
            previous = current;
            start = number;
        }
    }
    found.push((start, SLOTS - 1, previous));
    found
}

pub fn moved(number: u16, address: &str) -> Vec<u8> {
    format!("-MOVED {number} {address}\r\n").into_bytes()
}

fn slot_number(raw: &[u8]) -> Result<u16> {
    u16::try_from(parse_int(raw)?)
        .ok()
        .filter(|number| *number < SLOTS)
        .ok_or_else(|| Error::invalid("invalid slot"))
}

impl Shards {
    pub fn open(options: &Options) -> Result<Self> {
        let members = load_members(&options.members)?;
        let member = members
            .iter()
            .position(|m| m.name == options.node)
            .ok_or_else(|| Error::invalid(format!("'{}' is not in list", options.node)))?;
        let ids = members.iter().map(|m| member_id(&m.name)).collect();
        let storage = Arc::new(Storage::load(
            &options.etcd.group,
            options.storage_key_file.as_deref(),
        )?);
        let volume = Volume::open(&options.volume, storage.clone())?;
        let store = Catalogue::new(&options.etcd, &members, storage.clone())?;
        let worker = Worker::new(&options.worker)?;
        let credential = options
            .admin_password_file
            .as_deref()
            .or(options.password_file.as_deref());
        let password = cli::read_password(credential)?;
        let tls: Option<PeerTls> = options.tls_cert.as_ref().map(|_| {
            rivet_wire::tls::client_config(options.peer_ca.as_deref(), None)
                .map_err(|error| error.to_string())
        });
        let peers = Peers::new(&members, password, tls);
        let move_timeout = cli::positive_seconds(options.move_timeout)
            .ok_or_else(|| Error::invalid("invalid move timeout"))?;
        Ok(Self {
            members,
            member,
            ids,
            storage,
            store,
            peers,
            move_timeout,
            local: Mutex::new(Local {
                volume,
                worker,
                verified: false,
                seen: None,
            }),
        })
    }

    pub fn address(&self, index: usize) -> String {
        self.members[index].address()
    }

    pub async fn detach(&self) {
        self.local.lock().await.worker.close();
    }

    pub async fn cut(&self, local: &mut Local) -> Result<Cut> {
        let (state, head, revision) = self.store.state().await?;
        if !local.verified {
            let token = local.volume.get("volume")?.unwrap_or_default();
            self.store.disk(self.member, &token).await?;
            self.store
                .verify_generation(self.member, local.volume.generation()?)
                .await?;
            local.volume.bind(state.epoch(), state.seq())?;
            local.verified = true;
        }
        if let Err(error) = self.refresh(local, &state, revision).await {
            if !is_worker_failure(&error) {
                return Err(error);
            }
            local.worker.close();
            local.seen = None;
            return Err(Error::unavailable("private shard worker unavailable"));
        }
        Ok(Cut {
            state,
            head,
            revision,
        })
    }

    async fn refresh(&self, local: &mut Local, state: &State, revision: i64) -> Result<()> {
        if local
            .worker
            .client
            .as_ref()
            .is_none_or(|client| client.is_broken())
        {
            self.hydrate(local).await?;
            local.seen = None;
        }
        if local.seen != Some(state.seq()) {
            self.drain_inbox(local, revision).await?;
            local.seen = Some(state.seq());
        }
        Ok(())
    }

    async fn hydrate(&self, local: &mut Local) -> Result<()> {
        local.worker.close();
        local.worker.attach().await?;
        local.worker.call("RVREPL", &[b"RESET"]).await?;
        self.initialize_deadlines(local).await?;
        let mut after: Option<Vec<u8>> = None;
        loop {
            let rows = local.volume.rows(after.as_deref(), PAGE)?;
            for row in &rows {
                local.worker.patch(0, &row.key, Some(&row.image)).await?;
            }
            if rows.len() < PAGE {
                return Ok(());
            }
            after = rows.last().map(|row| row.ident.clone());
        }
    }

    async fn initialize_deadlines(&self, local: &mut Local) -> Result<()> {
        if local.volume.get("deadlines-ready")?.is_some() {
            return Ok(());
        }
        let mut found = Vec::new();
        let mut after: Option<Vec<u8>> = None;
        loop {
            let rows = local.volume.rows(after.as_deref(), PAGE)?;
            for row in &rows {
                if let Some(at) = deadline(&mut local.worker, &row.image).await? {
                    found.push((row.ident.clone(), at));
                }
            }
            if rows.len() < PAGE {
                break;
            }
            after = rows.last().map(|row| row.ident.clone());
        }
        local.volume.transaction(|volume| {
            for (ident, at) in &found {
                volume.set_deadline(ident, *at)?;
            }
            volume.set("deadlines-ready", b"1")
        })
    }

    async fn drain_inbox(&self, local: &mut Local, revision: i64) -> Result<()> {
        let start = self.store.inbox(self.member);
        let mut records = self
            .store
            .etcd()
            .scan(start.clone(), upper(&start), revision, 4);
        while let Some((path, record)) = records.next().await? {
            let seq = path
                .get(start.len()..)
                .map(parse_int)
                .transpose()?
                .and_then(|n| u64::try_from(n).ok())
                .ok_or_else(|| Error::invalid("invalid shard delivery"))?;
            let changes = decode_changes(&self.storage.open(&self.store.event(seq), &record)?)?;
            if seq > local.volume.sequence()? {
                let mut deadlines = Vec::with_capacity(changes.len());
                for (_, image) in &changes {
                    deadlines.push(match image {
                        Some(image) => deadline(&mut local.worker, image).await?,
                        None => None,
                    });
                }
                local.volume.transaction(|volume| {
                    for ((key, image), at) in changes.iter().zip(&deadlines) {
                        volume.apply(key, image.as_deref(), *at, seq)?;
                    }
                    volume.set("sequence", seq.to_string().as_bytes())?;
                    volume.advance()
                })?;
                for (key, image) in &changes {
                    local.worker.patch(0, key, image.as_deref()).await?;
                }
            }
            self.store
                .acknowledge(self.member, local.volume.generation()?, &path)
                .await?;
        }
        Ok(())
    }

    pub async fn migrate(&self, local: &mut Local, cut: &Cut) -> Result<()> {
        let Some(transfer) = cut.state.transfer() else {
            return Ok(());
        };
        let staged = self.store.staged(&transfer.id);
        match transfer.phase.as_str() {
            "copy" if self.member == transfer.source => {
                self.upload(local, cut, transfer, &staged).await
            }
            "receive" if self.member == transfer.target => {
                if local.volume.get("imported")?.as_deref() != Some(transfer.id.as_bytes()) {
                    local.volume.begin()?;
                    match self.import(local, cut, transfer, &staged).await {
                        Ok(()) => local.volume.commit()?,
                        Err(error) => {
                            local.volume.rollback();
                            return Err(error);
                        }
                    }
                    local.worker.close();
                }
                let number = transfer.slot;
                let mut routes = cut.state.routes();
                if transfer.target == usize::from(number) * self.members.len() / usize::from(SLOTS)
                {
                    routes.shift_remove(&number.to_string());
                } else {
                    routes.insert(number.to_string(), json!(transfer.target));
                }
                let published = cut.state.with(&[("routes", Json::Object(routes))])?;
                self.store
                    .switch(
                        &cut.head,
                        &published,
                        transfer.with(&[("phase", json!("cleanup"))]),
                        false,
                        Some((self.member, local.volume.generation()?)),
                    )
                    .await
                    .map(drop)
            }
            "cleanup" if self.member == transfer.source => {
                if local.volume.get("retired")?.as_deref() != Some(transfer.id.as_bytes()) {
                    local.volume.transaction(|volume| {
                        volume.delete_slot(transfer.slot)?;
                        volume.set("retired", transfer.id.as_bytes())?;
                        volume.advance()
                    })?;
                    local.worker.close();
                }
                self.store
                    .switch(
                        &cut.head,
                        &cut.state,
                        Json::Null,
                        true,
                        Some((self.member, local.volume.generation()?)),
                    )
                    .await
                    .map(drop)
            }
            _ => Ok(()),
        }
    }

    async fn upload(
        &self,
        local: &mut Local,
        cut: &Cut,
        transfer: &Transfer,
        staged: &[u8],
    ) -> Result<()> {
        let mut check = digest::Context::new(&digest::SHA256);
        let mut count = 0u64;
        let mut after: Option<Vec<u8>> = None;
        loop {
            let rows = local
                .volume
                .slot_rows(transfer.slot, after.as_deref(), PAGE)?;
            for row in &rows {
                let image = if transfer.versioned() {
                    [revision_prefix(row.revision)?.as_slice(), &row.image].concat()
                } else {
                    row.image.clone()
                };
                let (ident, sealed) = self.storage.encode_object(&row.key, &image);
                self.store
                    .etcd()
                    .call(
                        "put",
                        &json!({"key": b64(&[staged, ident.as_slice()].concat()), "value": b64(&sealed)}),
                    )
                    .await?;
                update_digest(&mut check, &row.key, &image);
                count += 1;
            }
            if rows.len() < PAGE {
                break;
            }
            after = rows.last().map(|row| row.ident.clone());
        }
        let digest = hex(check.finish().as_ref());
        self.store
            .switch(
                &cut.head,
                &cut.state,
                transfer.with(&[
                    ("phase", json!("receive")),
                    ("digest", json!(digest)),
                    ("count", json!(count)),
                ]),
                false,
                None,
            )
            .await
            .map(drop)
    }

    async fn import(
        &self,
        local: &mut Local,
        cut: &Cut,
        transfer: &Transfer,
        staged: &[u8],
    ) -> Result<()> {
        local.volume.delete_slot(transfer.slot)?;
        let mut check = digest::Context::new(&digest::SHA256);
        let mut count = 0u64;
        let mut objects = self
            .store
            .etcd()
            .scan(staged.to_vec(), upper(staged), cut.revision, 4);
        while let Some((path, sealed)) = objects.next().await? {
            let ident = path.get(staged.len()..).unwrap_or_default();
            let (key, image) = self.storage.decode_object(ident, &sealed)?;
            if slot(&key) != transfer.slot {
                return Err(Error::unavailable(
                    "slot transfer contains a mismatched key",
                ));
            }
            update_digest(&mut check, &key, &image);
            let (revision, image) = if transfer.versioned() {
                let (prefix, image) = image
                    .split_first_chunk::<8>()
                    .ok_or_else(|| Error::unavailable("incomplete slot key revision"))?;
                (u64::from_be_bytes(*prefix), image)
            } else {
                (cut.state.seq(), image.as_slice())
            };
            let at = deadline(&mut local.worker, image).await?;
            local.volume.apply(&key, Some(image), at, revision)?;
            count += 1;
        }
        if transfer.count != Some(count)
            || transfer.digest.as_deref() != Some(hex(check.finish().as_ref()).as_str())
        {
            return Err(Error::unavailable("incomplete slot transfer"));
        }
        local.volume.set("imported", transfer.id.as_bytes())?;
        local.volume.advance()
    }

    async fn maintain_once(&self) -> Result<()> {
        let mut local = self.local.lock().await;
        let cut = self.cut(&mut local).await?;
        self.migrate(&mut local, &cut).await?;
        let moving = cut.state.transfer().map(|transfer| transfer.slot);
        let expired: Vec<Image> = local
            .volume
            .expired(now_ms())?
            .into_iter()
            .filter(|key| {
                let number = slot(key);
                cut.state.owner(number) == self.member && moving != Some(number)
            })
            .map(|key| (Bytes::from(key), None))
            .collect();
        if !expired.is_empty() {
            self.store
                .store_event(&cut.head, &cut.state, self.member, expired, &token_hex())
                .await?;
        }
        Ok(())
    }

    pub async fn maintain(self: Arc<Self>) {
        loop {
            tokio::time::sleep(MAINTENANCE).await;
            let _ = self.maintain_once().await;
        }
    }

    pub async fn initiate(&self, number: i128, destination: &[u8]) -> Result<Vec<u8>> {
        let target = self.ids.iter().position(|id| id.as_bytes() == destination);
        let (Some(number), Some(target)) =
            (u16::try_from(number).ok().filter(|n| *n < SLOTS), target)
        else {
            return Err(Error::invalid("invalid slot or destination node ID"));
        };
        let end = Instant::now() + self.move_timeout;
        while Instant::now() < end {
            {
                let mut local = self.local.lock().await;
                let cut = self.cut(&mut local).await?;
                let source = cut.state.owner(number);
                match cut.state.transfer() {
                    Some(transfer) if transfer.slot != number || transfer.target != target => {
                        return Err(Error::unavailable("another slot transfer is active"));
                    }
                    None if source == target => return Ok(b"+OK\r\n".to_vec()),
                    None if source != self.member => {
                        return Ok(moved(number, &self.address(source)));
                    }
                    None => {
                        let begin = Transfer::begin(token_hex(), number, source, target);
                        self.store
                            .switch(&cut.head, &cut.state, begin, false, None)
                            .await?;
                    }
                    Some(_) => self.migrate(&mut local, &cut).await?,
                }
            }
            tokio::time::sleep(MOVE_POLL).await;
        }
        Err(Error::unavailable("slot transfer pending"))
    }

    fn cluster_reply(
        &self,
        local: &Local,
        state: &State,
        sub: &[u8],
        args: &[Bytes],
    ) -> Result<Resp> {
        let count = self.members.len();
        Ok(match (sub, args.len()) {
            (b"KEYSLOT", 2) => Resp::Int(i64::from(slot(&args[1]))),
            (b"MYID", 1) => Resp::from(self.ids[self.member].as_str()),
            (b"SLOTS", 1) => Resp::Array(
                intervals(state)
                    .into_iter()
                    .map(|(first, last, owner)| {
                        let member = &self.members[owner];
                        Resp::Array(vec![
                            Resp::Int(i64::from(first)),
                            Resp::Int(i64::from(last)),
                            Resp::Array(vec![
                                Resp::from(member.host.as_str()),
                                Resp::Int(i64::from(member.port)),
                                Resp::from(self.ids[owner].as_str()),
                            ]),
                        ])
                    })
                    .collect(),
            ),
            (b"SHARDS", 1) => {
                let mut groups = vec![Vec::new(); count];
                for (first, last, owner) in intervals(state) {
                    groups[owner].extend([Resp::Int(i64::from(first)), Resp::Int(i64::from(last))]);
                }
                Resp::Array(
                    self.members
                        .iter()
                        .zip(groups)
                        .enumerate()
                        .map(|(index, (member, slots))| {
                            Resp::Array(vec![
                                Resp::from("slots"),
                                Resp::Array(slots),
                                Resp::from("nodes"),
                                Resp::Array(vec![Resp::Array(vec![
                                    Resp::from("id"),
                                    Resp::from(self.ids[index].as_str()),
                                    Resp::from("port"),
                                    Resp::Int(i64::from(member.port)),
                                    Resp::from("ip"),
                                    Resp::from(member.host.as_str()),
                                    Resp::from("endpoint"),
                                    Resp::from(member.host.as_str()),
                                    Resp::from("role"),
                                    Resp::from("master"),
                                    Resp::from("health"),
                                    Resp::from("online"),
                                ])]),
                            ])
                        })
                        .collect(),
                )
            }
            (b"NODES", 1) => {
                let mut ranges = vec![Vec::new(); count];
                for (first, last, owner) in intervals(state) {
                    ranges[owner].push(if first == last {
                        first.to_string()
                    } else {
                        format!("{first}-{last}")
                    });
                }
                Resp::from(
                    ranges
                        .iter()
                        .enumerate()
                        .map(|(index, row)| {
                            format!(
                                "{} {}@0 {}master - 0 0 1 connected {}\n",
                                self.ids[index],
                                self.address(index),
                                if index == self.member { "myself," } else { "" },
                                row.join(" ")
                            )
                        })
                        .collect::<String>(),
                )
            }
            (b"INFO", 1) => Resp::from(format!(
                "cluster_state:ok\r\ncluster_slots_assigned:16384\r\ncluster_slots_ok:16384\r\ncluster_known_nodes:{count}\r\ncluster_size:{count}\r\n"
            )),
            (b"COUNTKEYSINSLOT", 2) => Resp::Int(local.volume.count_slot(slot_number(&args[1])?)?),
            (b"GETKEYSINSLOT", 3) => {
                let number = slot_number(&args[1])?;
                let limit = usize::try_from(parse_int(&args[2])?)
                    .ok()
                    .filter(|limit| *limit <= 4096)
                    .ok_or_else(|| Error::invalid("invalid count"))?;
                Resp::Array(
                    local
                        .volume
                        .slot_rows(number, None, limit)?
                        .into_iter()
                        .map(|row| Resp::from(row.key))
                        .collect(),
                )
            }
            _ => return Err(Error::invalid("unsupported CLUSTER subcommand")),
        })
    }

    pub async fn cluster(&self, args: &[Bytes]) -> Result<Vec<u8>> {
        let sub = args
            .first()
            .map(|a| a.to_ascii_uppercase())
            .unwrap_or_default();
        let mut local = self.local.lock().await;
        let cut = self.cut(&mut local).await?;
        Ok(self.cluster_reply(&local, &cut.state, &sub, args)?.to_vec())
    }

    pub async fn feed(&self, args: &[Bytes]) -> Result<Vec<u8>> {
        let mut local = self.local.lock().await;
        let cut = self.cut(&mut local).await?;
        if args.len() == 1 && args[0].eq_ignore_ascii_case(b"CURSOR") {
            return Ok(Resp::Array(vec![
                Resp::from(cut.state.epoch()),
                Resp::from(cut.state.seq()),
            ])
            .to_vec());
        }
        if args.len() != 4 || !args[0].eq_ignore_ascii_case(b"CHANGES") {
            return Err(Error::invalid("expected CURSOR, CHANGES or MOVE"));
        }
        let offset = parse_int(&args[2])?;
        let limit = parse_int(&args[3])?;
        if !(1..=4096).contains(&limit) {
            return Err(Error::invalid("invalid page size"));
        }
        let seq = i128::from(cut.state.seq());
        let oldest = (seq - i128::from(RETENTION)).max(0);
        if args[1].as_ref() != cut.state.epoch().as_bytes() || !(oldest..=seq).contains(&offset) {
            return Ok(b"-LAGGED cluster history unavailable\r\n".to_vec());
        }
        let offset = u64::try_from(offset).unwrap_or_default();
        let end = (offset + u64::try_from(limit).unwrap_or_default()).min(cut.state.seq());
        let mut frames = Vec::new();
        let mut count = 0u64;
        let mut bounded = false;
        let mut batches = self.store.etcd().scan(
            self.store.event(offset + 1),
            self.store.event(end + 1),
            cut.revision,
            4,
        );
        while let Some((path, blob)) = batches.next().await? {
            let position = offset + count + 1;
            if path != self.store.event(position) {
                return Err(Error::unavailable("incomplete shard change feed"));
            }
            let changes = decode_changes(&self.storage.open(&path, &blob)?)?;
            let mut values = Vec::with_capacity(changes.len() * 2);
            for (key, image) in changes {
                values.push(Resp::Bulk(key));
                values.push(match image {
                    Some(image) => view(&mut local.worker, &image).await?,
                    None => Resp::Nil,
                });
            }
            let frame = Resp::Array(vec![Resp::from(position), Resp::Array(values)]).to_vec();
            if count > 0 && frames.len() + frame.len() > FEED_BYTES {
                bounded = true;
                break;
            }
            frames.extend(frame);
            count += 1;
        }
        if !bounded && count != end - offset {
            return Err(Error::unavailable("missing shard change batch"));
        }
        let mut reply = format!("*{count}\r\n").into_bytes();
        reply.extend(frames);
        Ok(reply)
    }

    pub async fn command_info(&self, args: &[Bytes]) -> Result<Vec<u8>> {
        let mut local = self.local.lock().await;
        self.cut(&mut local).await?;
        let args: Vec<&[u8]> = args.iter().map(Bytes::as_ref).collect();
        Ok(Resp::from(local.worker.call("COMMAND", &args).await?).to_vec())
    }
}

impl Backend for Shards {
    async fn call(&self, database: u8, frames: Vec<u8>, mode: Mode) -> Result<Vec<u8>> {
        if database != 0 || mode == Mode::Head {
            return Err(Error::invalid(
                "sharded databases use RVCLUSTER CURSOR and database zero",
            ));
        }
        let commands = parse_frames(&frames).map_err(|error| Error::invalid(error.to_string()))?;
        let Some(first) = commands.first() else {
            return Ok(b"*0\r\n".to_vec());
        };
        let name = first
            .first()
            .map(|n| n.to_ascii_uppercase())
            .unwrap_or_default();
        if matches!(mode, Mode::Multi | Mode::Rollback)
            || matches!(name.as_slice(), b"EVAL" | b"EVAL_RO" | b"RVCAS")
        {
            return self.joint(commands, mode).await;
        }
        let mut local = self.local.lock().await;
        let nonce = token_hex();
        for _ in 0..ATTEMPTS {
            let cut = self.cut(&mut local).await?;
            let mut slots = HashSet::new();
            for command in &commands {
                let keys = command_keys(&mut local.worker, command).await?;
                if keys.is_empty() {
                    return Err(Error::invalid(
                        "sharded data commands require explicit keys",
                    ));
                }
                slots.extend(keys.iter().map(|key| slot(key)));
            }
            let number = match slots.into_iter().collect::<Vec<_>>().as_slice() {
                [number] => *number,
                _ => return Ok(CROSSSLOT.to_vec()),
            };
            let holder = cut.state.owner(number);
            if holder != self.member {
                return Ok(moved(number, &self.address(holder)));
            }
            if let Some(transfer) = cut.state.transfer()
                && transfer.slot == number
                && transfer.phase != "cleanup"
            {
                return Err(Error::unavailable("slot transfer in progress"));
            }
            let plan = local
                .worker
                .call("RVREPL", &[b"PLAN", b"0", mode.name().as_bytes(), &frames])
                .await?;
            let (reply, images) = decode_plan(plan)?;
            if images.iter().any(|(key, _)| slot(key) != number) {
                return Err(Error::invalid("data operation touched a different slot"));
            }
            if images.is_empty() {
                return Ok(reply.to_vec());
            }
            if self
                .store
                .store_event(&cut.head, &cut.state, self.member, images, &nonce)
                .await?
            {
                return Ok(reply.to_vec());
            }
        }
        Err(Error::unavailable("concurrent cluster writes"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::etcd::pack;

    fn state(routes: Json, count: usize) -> State {
        let mut fresh = State::fresh("e", count, "c");
        fresh["routes"] = routes;
        State::parse(&pack(&fresh)).unwrap()
    }

    #[test]
    fn validates_member_manifests() {
        let members = parse_members(
            r#"[{"name":"a","host":"127.0.0.1","port":7000},{"name":"b-2","host":"::1","port":7001}]"#,
        )
        .unwrap();
        assert_eq!(members[1].address(), "[::1]:7001");
        assert_eq!(members[0].address(), "127.0.0.1:7000");
        assert_eq!(member_id("0"), "b6589fc6ab0dc82cf12099d1c2d40ab994e8410c");
        let cases = [
            ("[]", "expected 1 to 256 shard members"),
            ("{}", "expected 1 to 256 shard members"),
            (
                r#"[{"name":"a b","host":"h","port":1}]"#,
                "invalid advertised member",
            ),
            (
                r#"[{"name":"a","host":"","port":1}]"#,
                "invalid advertised member",
            ),
            (
                r#"[{"name":"a","host":"h","port":0}]"#,
                "invalid advertised member",
            ),
            (
                r#"[{"name":"a","host":"h","port":65536}]"#,
                "invalid advertised member",
            ),
            (
                r#"[{"name":"a","host":"h","port":"1"}]"#,
                "invalid advertised member",
            ),
            (r#"[1]"#, "invalid advertised member"),
            (
                r#"[{"name":"a","host":"h","port":1},{"name":"a","host":"h","port":2}]"#,
                "shard names and addresses must be unique",
            ),
            (
                r#"[{"name":"a","host":"h","port":1},{"name":"b","host":"h","port":1}]"#,
                "shard names and addresses must be unique",
            ),
        ];
        for (text, message) in cases {
            assert_eq!(
                parse_members(text).unwrap_err().reply(),
                format!("-ERR {message}\r\n").into_bytes(),
                "{text}"
            );
        }
        let many: Vec<String> = (0..257)
            .map(|i| format!(r#"{{"name":"n{i}","host":"h","port":{}}}"#, i + 1))
            .collect();
        assert!(parse_members(&format!("[{}]", many.join(","))).is_err());
        assert_eq!(
            parse_members(&format!("[{}]", many[..256].join(",")))
                .unwrap()
                .len(),
            256
        );
    }

    #[test]
    fn computes_slot_intervals() {
        assert_eq!(
            intervals(&state(json!({}), 3)),
            vec![(0, 5461, 0), (5462, 10922, 1), (10923, 16383, 2)]
        );
        assert_eq!(
            intervals(&state(json!({"0": 2, "16383": 0}), 3)),
            vec![
                (0, 0, 2),
                (1, 5461, 0),
                (5462, 10922, 1),
                (10923, 16382, 2),
                (16383, 16383, 0)
            ]
        );
        assert_eq!(intervals(&state(json!({}), 1)), vec![(0, 16383, 0)]);
    }

    #[test]
    fn decodes_change_records() {
        assert_eq!(
            decode_changes(b"[\"n\",[[\"aw==\",\"dg==\"],[\"Zg==\",null]]]").unwrap(),
            vec![
                (Bytes::from_static(b"k"), Some(Bytes::from_static(b"v"))),
                (Bytes::from_static(b"f"), None)
            ]
        );
        assert!(decode_changes(b"[\"n\"]").is_err());
        assert!(decode_changes(b"[\"n\",[[\"aw==\",1]]]").is_err());
        assert!(decode_changes(b"[\"n\",[[\"a\",null]]]").is_err());
    }

    #[test]
    fn digests_transfers_like_python() {
        let mut check = digest::Context::new(&digest::SHA256);
        update_digest(&mut check, b"k", b"img");
        let mut expected = Vec::new();
        expected.extend(1u64.to_be_bytes());
        expected.extend(b"k");
        expected.extend(3u64.to_be_bytes());
        expected.extend(b"img");
        assert_eq!(
            hex(check.finish().as_ref()),
            super::super::sha256_hex(&expected)
        );
        assert_eq!(revision_prefix(258).unwrap(), [0, 0, 0, 0, 0, 0, 1, 2]);
        assert!(revision_prefix(-1).is_err());
    }

    #[test]
    fn formats_redirections() {
        assert_eq!(moved(12, "h:1"), b"-MOVED 12 h:1\r\n");
        assert_eq!(slot_number(b"16383").unwrap(), 16383);
        assert_eq!(
            slot_number(b"16384").unwrap_err().reply(),
            b"-ERR invalid slot\r\n"
        );
        assert!(slot_number(b"-1").is_err());
    }

    #[test]
    fn classifies_worker_failures() {
        assert!(is_worker_failure(&Error::Server("ERR x".into())));
        assert!(is_worker_failure(&Error::Io(std::io::Error::other("x"))));
        assert!(!is_worker_failure(&Error::from(
            rusqlite::Error::InvalidQuery
        )));
        assert!(!is_worker_failure(&Error::unavailable("x")));
        assert!(!is_worker_failure(&Error::invalid("x")));
    }
}
