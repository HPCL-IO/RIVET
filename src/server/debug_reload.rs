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
        if !no_save {
            let mut image = Vec::new();
            db::rdb::write_dataset(&mut image, self, now)
                .map_err(|_| "ERR Error trying to save the RDB")?;
            self.debug_rdb = Some(image.into());
        }
        let image = self.debug_rdb.as_ref().ok_or(LOAD)?;
        let mut incoming = Engine::new(&Config::default()).map_err(|_| LOAD)?;
        db::rdb::read_dataset(image.as_ref(), &mut incoming).map_err(|_| LOAD)?;

        self.replace_dataset(incoming, no_flush, merge, now)
    }

    pub(super) fn debug_loadaof(&mut self) -> Result<Reply, &'static str> {
        let mut incoming = Engine::new(&Config::default())
            .map_err(|_| "ERR unable to initialize journal reader")?;
        self.replay_debug_log(&mut incoming)
            .map_err(|_| "ERR unable to load appendonly journal")?;
        self.replace_dataset(incoming, false, false, self.now())
    }

    fn replace_dataset(
        &mut self,
        mut incoming: Engine,
        no_flush: bool,
        merge: bool,
        now: i64,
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
        for id in (0..=catalog).chain(std::iter::once(index)) {
            let restored = &incoming.dbs[id];
            let live = &mut self.dbs[id];
            if !no_flush {
                let remove: Vec<_> = live
                    .data
                    .entries
                    .keys()
                    .filter(|k| !restored.data.entries.contains_key(*k))
                    .cloned()
                    .collect();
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
        self.functions = libraries;
        self.functions.publish_counts(&self.running);
        search::rebuild(&mut self.dbs, indexes);
        Ok(Reply::ok())
    }
}
