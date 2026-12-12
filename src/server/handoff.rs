use super::{Config, listener::Listener, tenants::Router};
use std::{future::pending, io};
#[cfg(unix)]
pub(super) mod sessions;

pub(super) struct Control {
    #[cfg(unix)]
    pub links: Option<std::sync::Arc<sessions::Links>>,
    #[cfg(unix)]
    channel: Option<unix::Channel>,
}
pub(super) async fn listeners(
    cfg: &Config,
    _router: &Router,
) -> io::Result<(Option<Listener>, Listener, Control)> {
    #[cfg(unix)]
    if let Some(fds) = std::env::var_os("RIVET_HANDOFF_FDS") {
        if !cfg.resp_enabled {
            return Err(io::Error::other("listener handoff requires RESP"));
        }
        let (redis, native, control) = unix::open(cfg, _router, &fds).await?;
        return Ok((Some(redis), native, control));
    }
    Ok((
        if cfg.resp_enabled {
            Some(Listener::bind(cfg.redis_bind, cfg.uring_network).await?)
        } else {
            None
        },
        Listener::bind(cfg.native_bind, cfg.uring_network).await?,
        Control {
            #[cfg(unix)]
            links: None,
            #[cfg(unix)]
            channel: None,
        },
    ))
}
impl Control {
    pub fn draining(&self) -> bool {
        #[cfg(unix)]
        if let Some(channel) = &self.channel {
            return channel.deadline.is_some();
        }
        false
    }
    pub async fn ready(&mut self) -> io::Result<()> {
        #[cfg(unix)]
        if let Some(channel) = &mut self.channel {
            return channel.send(b'R').await;
        }
        Ok(())
    }
    pub async fn request(&mut self) -> io::Result<()> {
        #[cfg(unix)]
        if let Some(channel) = &mut self.channel {
            use tokio::io::AsyncReadExt;
            match channel.socket.read_u8().await {
                Ok(b'D') => {
                    channel.deadline = Some(std::time::Instant::now() + channel.grace);
                    self.links
                        .as_ref()
                        .unwrap()
                        .phase
                        .send_replace(sessions::Phase::Freeze);
                }
                Ok(_) => channel.send(b'B').await?,
                Err(_) => self.channel = None,
            }
            return Ok(());
        }
        pending().await
    }
    pub async fn step(&mut self, _router: &Router, _active: usize) -> io::Result<bool> {
        #[cfg(unix)]
        if let Some(c) = &mut self.channel {
            let links = self.links.as_ref().unwrap();
            if _active == links.count() {
                let result =
                    unix::transfer(_router, &c.directory, false).and_then(|()| links.checkpoint());
                if let Err(error) = result {
                    eprintln!("upgrade checkpoint: {error}");
                } else {
                    use tokio::io::AsyncReadExt;
                    if c.send(b'P').await.is_err()
                        || !matches!(
                            tokio::time::timeout(
                                std::time::Duration::from_secs(10),
                                c.socket.read_u8()
                            )
                            .await,
                            Ok(Ok(b'Y'))
                        )
                    {
                        links.phase.send_replace(sessions::Phase::Serving);
                        self.channel = None;
                        return Ok(false);
                    }
                    links.phase.send_replace(sessions::Phase::Retire);
                    return Ok(true);
                }
            } else if c.deadline.is_some_and(|t| std::time::Instant::now() < t) {
                return Ok(false);
            }
            c.deadline = None;
            links.phase.send_replace(sessions::Phase::Serving);
            if c.send(b'B').await.is_err() {
                self.channel = None;
            }
        }
        Ok(false)
    }
    pub async fn finish(&mut self) -> io::Result<()> {
        #[cfg(unix)]
        if let Some(links) = &self.links
            && *links.phase.borrow() == sessions::Phase::Retire
        {
            if let Some(c) = &mut self.channel {
                c.send(b'A').await?;
            }
            links.finish().await;
        }
        Ok(())
    }
}

#[cfg(unix)]
mod unix {
    use super::*;
    use crate::server::{Engine, db::Db, encryption, functions, persist, triggers, wasm};
    use bincode::Options;
    use bytes::Bytes;
    use std::{
        ffi::OsStr,
        fs::File,
        io::{Read, Write},
        net::SocketAddr,
        os::fd::{FromRawFd, OwnedFd},
        path::{Path, PathBuf},
        time::{Duration, Instant},
    };
    use tokio::io::AsyncWriteExt;

    pub(super) struct Channel {
        pub socket: tokio::net::UnixStream,
        pub directory: PathBuf,
        pub grace: Duration,
        pub deadline: Option<Instant>,
    }
    impl Channel {
        pub async fn send(&mut self, value: u8) -> io::Result<()> {
            self.socket.write_all(&[value]).await
        }
    }
    fn owned(raw: i32) -> io::Result<OwnedFd> {
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        fd.try_clone()
    }
    fn listener(raw: i32, expected: SocketAddr) -> io::Result<std::net::TcpListener> {
        let socket = std::net::TcpListener::from(owned(raw)?);
        if socket.local_addr()? != expected {
            return Err(io::Error::other(
                "inherited listener address differs from configuration",
            ));
        }
        socket.set_nonblocking(true)?;
        Ok(socket)
    }
    pub(super) async fn open(
        cfg: &Config,
        router: &Router,
        fds: &OsStr,
    ) -> io::Result<(Listener, Listener, Control)> {
        let parsed = fds
            .to_str()
            .unwrap_or("")
            .split(',')
            .map(str::parse::<i32>)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(io::Error::other)?;
        let [a, b, c] = parsed[..] else {
            return Err(io::Error::other("expected three handoff descriptors"));
        };
        if a < 3 || b < 3 || c < 3 || a == b || a == c || b == c {
            return Err(io::Error::other("invalid handoff descriptors"));
        }
        let directory = PathBuf::from(
            std::env::var_os("RIVET_HANDOFF_DIR")
                .ok_or_else(|| io::Error::other("missing handoff directory"))?,
        );
        let millis = std::env::var("RIVET_HANDOFF_DRAIN_MS")
            .unwrap_or_else(|_| "1000".into())
            .parse::<u64>()
            .map_err(io::Error::other)?;
        if !(1..=60_000).contains(&millis) {
            return Err(io::Error::other("invalid handoff drain timeout"));
        }
        let redis = listener(a, cfg.redis_bind)?;
        let native = listener(b, cfg.native_bind)?;
        let socket = std::os::unix::net::UnixStream::from(owned(c)?);
        socket.set_nonblocking(true)?;
        if std::env::var_os("RIVET_HANDOFF_RESTORE").is_some() {
            transfer(router, &directory, true)?;
        }
        Ok((
            Listener::inherited(redis, cfg.uring_network).await?,
            Listener::inherited(native, cfg.uring_network).await?,
            Control {
                links: Some(sessions::Links::new(directory.clone())),
                channel: Some(Channel {
                    socket: tokio::net::UnixStream::from_std(socket)?,
                    directory,
                    grace: Duration::from_millis(millis),
                    deadline: None,
                }),
            },
        ))
    }
    const CACHE_HEADER: &[u8] = b"RIVET-HANDOFF-1";
    fn cache(engine: &mut Engine, path: &Path, restore: bool) -> io::Result<()> {
        let codec = persist::codec().with_limit(10 * 1024 * 1024);
        if restore {
            let file = File::open(path)?;
            let mut input: Box<dyn Read> = if let Some(key) = &engine.storage_key {
                let len = file.metadata()?.len();
                Box::new(encryption::Decoder::new(file, len, key, CACHE_HEADER)?)
            } else {
                Box::new(file)
            };
            let records: Vec<Bytes> = codec
                .deserialize_from(&mut input)
                .map_err(io::Error::other)?;
            if input.read(&mut [0])? != 0 || records.len() > 4096 {
                return Err(io::Error::other("invalid handoff script cache"));
            }
            for source in records {
                engine.cache_script(&source).map_err(io::Error::other)?;
            }
        } else {
            let records: Vec<_> = engine.scripts.values().collect();
            let mut temp = tempfile::NamedTempFile::new_in(persist::parent(path))?;
            if let Some(key) = &engine.storage_key {
                let mut out = encryption::Encoder::new(&mut temp, key, CACHE_HEADER)?;
                codec
                    .serialize_into(&mut out, &records)
                    .map_err(io::Error::other)?;
                out.finish()?;
            } else {
                codec
                    .serialize_into(&mut temp, &records)
                    .map_err(io::Error::other)?;
            }
            temp.flush()?;
            temp.as_file().sync_all()?;
            temp.persist(path).map_err(|e| e.error)?;
        }
        Ok(())
    }
    pub(super) fn transfer(router: &Router, dir: &Path, restore: bool) -> io::Result<()> {
        for endpoint in router.endpoints() {
            let mut e = endpoint.engine.lock();
            if !restore && e.replication.upstream.is_some() {
                return Err(io::Error::other(
                    "following replicas require promotion or detachment before handoff",
                ));
            }
            let name = endpoint.name.as_ref().map_or_else(
                || "root".into(),
                |n| format!("tenant-{}", String::from_utf8_lossy(n)),
            );
            let base = dir.join(name);
            let store = base.with_extension("rvt");
            e.acl.transfer(&base.with_extension("acl"), restore)?;
            e.admin
                .transfer(&base.with_extension("conf"), restore, None)?;
            if restore {
                let mut dirty = Vec::new();
                for db in &mut e.dbs {
                    dirty.push((db.journal_keys.is_some(), db.replica_keys.is_some()));
                    let tier = db.tier.take();
                    *db = Db::new(db.data.capacity, db.epoch().clone());
                    db.tier = tier;
                }
                e.apply_runtime_settings();
                persist::load(&store, &mut e)?;
                for (db, (log, replica)) in e.dbs.iter_mut().zip(dirty) {
                    db.journal_keys = log.then(Default::default);
                    db.replica_keys = replica.then(Default::default);
                }
                e.functions = functions::Catalog::recover(&e.dbs[functions::CATALOG_DB])
                    .map_err(io::Error::other)?;
                e.functions.publish_counts(&e.running);
                e.wasm
                    .validate_catalog(&e.dbs[wasm::PROGRAM_DB])
                    .map_err(io::Error::other)?;
                triggers::validate_catalog(&e.dbs[triggers::TRIGGER_DB])?;
                e.reset_trigger_heads();
                e.replication.upstream = None;
                let budget = e.admin.memory_limit().0;
                e.track_memory(budget > 0);
                cache(&mut e, &base.with_extension("scripts"), true)?;
                if endpoint.rate.is_some() && e.live_bytes() > budget {
                    return Err(io::Error::other("restored tenant exceeds quota"));
                }
                e.saved_changes = e.total_changes();
            } else {
                e.commit_journal()?;
                e.sync_journal()?;
                let now = e.now();
                persist::write_snapshot(&store, &mut e, now, true)?;
                cache(&mut e, &base.with_extension("scripts"), false)?;
            }
        }
        Ok(())
    }
}
