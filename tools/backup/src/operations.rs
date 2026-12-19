use crate::{
    Error,
    manifest::{BLOCK_SIZE, Manifest, block_ranges, digest},
    repository::{ObjectStore, Repository},
    source::JournalSource,
};
use std::{io::Write, path::Path};

#[derive(Debug, PartialEq, Eq)]
pub struct Pushed {
    pub identifier: String,
    pub revision: u64,
    pub sent: u64,
}

pub async fn push<S: ObjectStore, J: JournalSource>(
    repository: &Repository<S>,
    source: &mut J,
    base: Option<&str>,
) -> Result<Pushed, Error> {
    let status = source.status().await?;
    let source_id = std::str::from_utf8(&status.token)
        .ok()
        .filter(|token| token.is_ascii())
        .ok_or("journal source token is not ASCII")?
        .to_owned();
    let previous = match base.filter(|base| !base.is_empty()) {
        Some(base) => Some(repository.manifest(base).await?),
        None => None,
    };
    let reusable = previous.as_ref().map_or(&[][..], |previous| {
        previous.reusable_for(&source_id, status.revision, status.size)
    });
    let mut blocks = Vec::new();
    let mut sent = 0;
    for (index, (start, count)) in block_ranges(status.size).enumerate() {
        if let Some(identifier) = reusable.get(index)
            && repository
                .store
                .length(&repository.object_key("blocks", identifier)?)
                .await?
                == Some(count)
        {
            blocks.push(identifier.clone());
            continue;
        }
        let data = source.read(&status.token, start, count).await?;
        if data.len() as u64 != count {
            return Err("incomplete journal read".into());
        }
        let identifier = digest(&data);
        let key = repository.object_key("blocks", &identifier)?;
        match repository.store.length(&key).await? {
            None => {
                repository.store.put(&key, data).await?;
                sent += count;
            }
            Some(stored) if stored != count => {
                return Err("stored block has an invalid length".into());
            }
            Some(_) => {}
        }
        blocks.push(identifier);
    }
    let manifest = Manifest {
        source: source_id,
        revision: status.revision,
        bytes: status.size,
        blocks,
    };
    let raw = manifest.encode();
    let identifier = digest(&raw);
    repository
        .store
        .put(&repository.object_key("manifests", &identifier)?, raw)
        .await?;
    Ok(Pushed {
        identifier,
        revision: status.revision,
        sent,
    })
}

pub async fn restore<S: ObjectStore>(
    repository: &Repository<S>,
    identifier: &str,
    output: &Path,
) -> Result<u64, Error> {
    let manifest = repository.manifest(identifier).await?;
    if output.symlink_metadata().is_ok() {
        return Err(format!("{} already exists", output.display()).into());
    }
    let parent = match output.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    let mut remaining = manifest.bytes;
    for block in &manifest.blocks {
        let count = remaining.min(BLOCK_SIZE);
        let data = repository
            .store
            .read(&repository.object_key("blocks", block)?, count)
            .await?;
        if data.len() as u64 != count || digest(&data) != *block {
            return Err("invalid journal block".into());
        }
        temporary.write_all(&data)?;
        remaining -= count;
    }
    temporary.flush()?;
    temporary.as_file().sync_all()?;
    let temporary = temporary.into_temp_path();
    std::fs::hard_link(&temporary, output)?;
    #[cfg(unix)]
    std::fs::File::open(parent)?.sync_all()?;
    temporary.close()?;
    Ok(manifest.revision)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::JournalStatus;
    use std::{cell::RefCell, collections::BTreeMap};

    #[derive(Default)]
    struct MemoryStore {
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        puts: RefCell<usize>,
    }

    impl ObjectStore for MemoryStore {
        async fn length(&self, key: &str) -> Result<Option<u64>, Error> {
            Ok(self.objects.borrow().get(key).map(|v| v.len() as u64))
        }

        async fn put(&self, key: &str, data: Vec<u8>) -> Result<(), Error> {
            *self.puts.borrow_mut() += 1;
            let mut objects = self.objects.borrow_mut();
            match objects.get(key) {
                Some(existing) if existing.len() == data.len() => Ok(()),
                Some(_) => Err("precondition failed".into()),
                None => {
                    objects.insert(key.to_owned(), data);
                    Ok(())
                }
            }
        }

        async fn read(&self, key: &str, limit: u64) -> Result<Vec<u8>, Error> {
            let data = self.objects.borrow().get(key).cloned().ok_or("NoSuchKey")?;
            if data.len() as u64 > limit {
                return Err("backup object exceeds its size limit".into());
            }
            Ok(data)
        }
    }

    struct Journal {
        token: Vec<u8>,
        revision: u64,
        data: Vec<u8>,
        reads: usize,
    }

    impl JournalSource for Journal {
        async fn status(&mut self) -> Result<JournalStatus, Error> {
            Ok(JournalStatus {
                token: self.token.clone(),
                revision: self.revision,
                size: self.data.len() as u64,
            })
        }

        async fn read(&mut self, token: &[u8], start: u64, count: u64) -> Result<Vec<u8>, Error> {
            assert_eq!(token, self.token);
            assert!(count <= BLOCK_SIZE);
            self.reads += 1;
            let start = start as usize;
            Ok(self.data[start..start + count as usize].to_vec())
        }
    }

    fn run<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
    }

    fn pattern(length: usize, seed: u8) -> Vec<u8> {
        (0..length)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    #[test]
    fn incremental_push_and_restore() {
        run(async {
            let repository = Repository::new(MemoryStore::default(), "prefix");
            let mut journal = Journal {
                token: b"epoch-1".to_vec(),
                revision: 5,
                data: pattern(BLOCK_SIZE as usize + 65_536, 1),
                reads: 0,
            };
            let first = push(&repository, &mut journal, None).await.unwrap();
            assert_eq!(first.sent, BLOCK_SIZE + 65_536);
            assert_eq!(first.revision, 5);
            assert_eq!(journal.reads, 2);

            journal.data.extend_from_slice(b"appended");
            journal.revision = 6;
            journal.reads = 0;
            let second = push(&repository, &mut journal, Some(&first.identifier))
                .await
                .unwrap();
            assert_ne!(second.identifier, first.identifier);
            assert_eq!(second.sent, 65_536 + 8);
            assert_eq!(journal.reads, 1);

            journal.reads = 0;
            let repeat = push(&repository, &mut journal, Some(&second.identifier))
                .await
                .unwrap();
            assert_eq!(repeat.identifier, second.identifier);
            assert_eq!(repeat.sent, 0);
            assert_eq!(journal.reads, 1);

            let manifest = repository.manifest(&second.identifier).await.unwrap();
            assert_eq!(manifest.blocks.len(), 2);
            assert_eq!(manifest.source, "epoch-1");
            let key = repository
                .object_key("manifests", &second.identifier)
                .unwrap();
            assert_eq!(repository.store.objects.borrow()[&key], manifest.encode());

            let directory = tempfile::tempdir().unwrap();
            let output = directory.path().join("restored.rvlog");
            assert_eq!(
                restore(&repository, &second.identifier, &output)
                    .await
                    .unwrap(),
                6
            );
            assert_eq!(std::fs::read(&output).unwrap(), journal.data);
            assert!(
                restore(&repository, &first.identifier, &output)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("already exists")
            );
            assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
        });
    }

    #[test]
    fn changed_source_uploads_everything_again() {
        run(async {
            let repository = Repository::new(MemoryStore::default(), "");
            let mut journal = Journal {
                token: b"a".to_vec(),
                revision: 1,
                data: pattern(BLOCK_SIZE as usize * 2, 3),
                reads: 0,
            };
            let first = push(&repository, &mut journal, None).await.unwrap();
            journal.token = b"b".to_vec();
            journal.reads = 0;
            let second = push(&repository, &mut journal, Some(&first.identifier))
                .await
                .unwrap();
            assert_eq!(journal.reads, 2);
            assert_eq!(second.sent, 0);
            assert!(
                push(&repository, &mut journal, Some("not-a-hash"))
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("invalid SHA-256 identifier")
            );
        });
    }

    #[test]
    fn corrupt_blocks_are_rejected_without_output() {
        run(async {
            let repository = Repository::new(MemoryStore::default(), "p");
            let mut journal = Journal {
                token: b"t".to_vec(),
                revision: 2,
                data: pattern(1000, 9),
                reads: 0,
            };
            let pushed = push(&repository, &mut journal, None).await.unwrap();
            let manifest = repository.manifest(&pushed.identifier).await.unwrap();
            let key = repository
                .object_key("blocks", &manifest.blocks[0])
                .unwrap();
            repository
                .store
                .objects
                .borrow_mut()
                .insert(key, vec![b'x'; 1000]);
            let directory = tempfile::tempdir().unwrap();
            let output = directory.path().join("corrupt.rvlog");
            let error = restore(&repository, &pushed.identifier, &output)
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), "invalid journal block");
            assert!(!output.exists());
            assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
        });
    }
}
