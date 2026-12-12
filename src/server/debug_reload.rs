use super::{Config, Engine, Reply, db, functions, search};
use bytes::Bytes;

impl Engine {
    pub(super) fn debug_reload(&mut self, args: &[Bytes]) -> Result<Reply, &'static str> {
        const LOAD: &str = "ERR Error trying to load the RDB";
        let (mut no_flush, mut no_save, mut merge) = (false, false, false);
        for arg in args {
            if db::eq(arg, b"NOFLUSH") {
                no_flush = true;
            } else if db::eq(arg, b"NOSAVE") {
                no_save = true;
            } else if db::eq(arg, b"MERGE") {
                merge = true;
            } else {
                return Err("ERR DEBUG RELOAD accepts MERGE, NOFLUSH and NOSAVE options");
            }
        }
        let now = self.now();
        let disk = self
            .admin
            .rdb_directory
            .as_ref()
            .map(|dir| dir.join("dump.rdb"));
        if let Some(path) = &disk {
            if !no_save {
                let dir = super::persist::parent(path);
                let mut file = tempfile::NamedTempFile::new_in(dir).map_err(|_| LOAD)?;
                {
                    let mut output = std::io::BufWriter::new(file.as_file_mut());
                    db::rdb::write_dataset(&mut output, self, now).map_err(|_| LOAD)?;
                }
                file.as_file().sync_all().map_err(|_| LOAD)?;
                file.persist(path).map_err(|_| LOAD)?;
                super::persist::sync_directory(dir).map_err(|_| LOAD)?;
            }
            let file = std::fs::File::open(path).map_err(|_| LOAD)?;
            let mut incoming = self.reload_target().map_err(|_| LOAD)?;
            db::rdb::read_dataset(std::io::BufReader::new(file), &mut incoming)
                .map_err(|_| LOAD)?;
            return self
                .replace_dataset(incoming, no_flush, merge, now, false)
                .map_err(|_| LOAD);
        }
        if !no_save {
            let mut image = Vec::new();
            db::rdb::write_dataset(&mut image, self, now)
                .map_err(|_| "ERR Error trying to save the RDB")?;
            self.debug_rdb = Some(image.into());
        }
        let image = self.debug_rdb.as_ref().ok_or(LOAD)?;
        let mut incoming = self.reload_target().map_err(|_| LOAD)?;
        db::rdb::read_dataset(image.as_ref(), &mut incoming).map_err(|_| LOAD)?;

        self.replace_dataset(incoming, no_flush, merge, now, false)
            .map_err(|_| LOAD)
    }

    pub(super) fn debug_loadaof(&mut self) -> Result<Reply, &'static str> {
        if self.cluster.is_some()
            || self.replication.upstream.is_some()
            || self.dbs.iter().any(|db| db.in_transaction())
        {
            return Err("ERR DEBUG LOADAOF requires a standalone primary outside a transaction");
        }
        if self.rewrite.in_progress() || self.rewrite.scheduled() {
            return Err("ERR Background append only file rewriting in progress");
        }
        let mut incoming = self
            .reload_target()
            .map_err(|_| "ERR unable to initialize journal reader")?;
        self.replay_debug_log(&mut incoming)
            .map_err(|_| "ERR unable to load appendonly journal")?;
        self.replace_dataset(incoming, false, false, self.now(), true)
    }

    fn reload_target(&self) -> std::io::Result<Engine> {
        let mut target = Engine::new(&Config::default())?;
        target.admin.copy_load_delay(&self.admin);
        for (live, restored) in self.dbs.iter().zip(&mut target.dbs) {
            restored.list_limits = live.list_limits;
            restored.collection_limits = live.collection_limits;
            restored.zset_limits = live.zset_limits;
            restored.stream_node_entries = live.stream_node_entries;
        }
        Ok(target)
    }

    fn replace_dataset(
        &mut self,
        mut incoming: Engine,
        no_flush: bool,
        merge: bool,
        now: i64,
        full_journal: bool,
    ) -> Result<Reply, &'static str> {
        const LOAD: &str = "ERR Error trying to load the dataset";
        let catalog = functions::CATALOG_DB;
        let index = search::CATALOG_DB;
        if no_flush {
            for (id, (live, restored)) in self.dbs.iter().zip(&mut incoming.dbs).enumerate() {
                for (key, entry) in &live.data.entries {
                    if live.deadlines.get(key).is_some_and(|at| *at <= now) {
                        continue;
                    }
                    if restored.data.entries.contains_key(key) {
                        if !merge {
                            return Err(LOAD);
                        }
                    } else if id == catalog || id == index {
                        restored.store(key, entry.value.clone(), None);
                    }
                }
            }
        }
        let libraries = functions::Catalog::recover(&incoming.dbs[catalog]).map_err(|_| LOAD)?;
        let indexes = search::validate(&incoming.dbs[index]).map_err(|_| LOAD)?;
        let metadata = [super::wasm::PROGRAM_DB, super::triggers::TRIGGER_DB];
        if full_journal {
            self.wasm
                .validate_catalog(&incoming.dbs[metadata[0]])
                .map_err(|_| LOAD)?;
            super::triggers::validate_catalog(&incoming.dbs[metadata[1]]).map_err(|_| LOAD)?;
        }
        for id in (0..=catalog)
            .chain(std::iter::once(index))
            .chain(metadata.into_iter().filter(|_| full_journal))
        {
            let restored = &incoming.dbs[id];
            let live = &mut self.dbs[id];
            if !no_flush {
                let remove: Vec<_> = live.data.entries.keys().cloned().collect();
                for key in remove {
                    live.delete(&key);
                }
            }
            for (key, entry) in &restored.data.entries {
                live.store(
                    key,
                    entry.value.clone(),
                    restored.deadlines.get(key).copied(),
                );
            }
        }
        if full_journal {
            self.reset_trigger_heads();
        }
        self.functions = libraries;
        self.functions.publish_counts(&self.running);
        search::rebuild(&mut self.dbs, indexes);
        Ok(Reply::ok())
    }
}
