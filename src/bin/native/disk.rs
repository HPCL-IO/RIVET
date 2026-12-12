use super::checkpoint;
use bytes::{Bytes, BytesMut};
use ring::digest::{Context, SHA256};
use rivet_kv::{
    kernel::{Fault, MAX_FRAME, Outcome, Store},
    rvt2::{self, Command, Request},
};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Seek, SeekFrom, Write},
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::Arc,
};

const RECORD: &[u8; 4] = b"TXN1";
const HEADER: usize = 4 + 8 + 8 + 4;
const HASH: usize = 32;

pub fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub struct Directory {
    path: PathBuf,
    threshold: u64,
    _lock: File,
}

fn open_new(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create_new(true).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

#[cfg(unix)]
fn sync_parent(path: &Path) -> io::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| invalid("missing parent directory"))?;
    File::open(dir)?.sync_all()
}

fn make_directory(path: &Path) -> io::Result<()> {
    if path.is_dir() {
        return Ok(());
    }
    let parent = path
        .parent()
        .ok_or_else(|| invalid("missing storage directory parent"))?;
    make_directory(parent)?;
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => {}
        Err(e) => return Err(e),
    }
    #[cfg(unix)]
    sync_parent(path)?;
    Ok(())
}

#[cfg(not(windows))]
fn publish(from: &Path, to: &Path) -> io::Result<()> {
    fs::rename(from, to)?;
    #[cfg(unix)]
    sync_parent(to)?;
    Ok(())
}

#[cfg(windows)]
fn publish(from: &Path, to: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn MoveFileExW(existing: *const u16, new: *const u16, flags: u32) -> i32;
    }
    let wide = |path: &Path| -> io::Result<Vec<u16>> {
        let mut name: Vec<_> = path.as_os_str().encode_wide().collect();
        if name.contains(&0) {
            return Err(invalid("invalid checkpoint name"));
        }
        name.push(0);
        Ok(name)
    };
    let (from, to) = (wide(from)?, wide(to)?);
    // Both buffers are NUL-terminated and live through the synchronous call.
    if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), 0x1 | 0x8) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

impl Directory {
    pub fn open(path: &Path, threshold: u64) -> io::Result<(Arc<Self>, Vec<u16>)> {
        let path = std::path::absolute(path)?;
        make_directory(&path)?;
        let path = fs::canonicalize(path)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.join("native.lock"))?;
        lock.try_lock()
            .map_err(|error| io::Error::other(format!("native storage lock: {error}")))?;
        let mut ids = Vec::new();
        for entry in fs::read_dir(&path)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if let Some(digits) = name
                .strip_prefix("db-")
                .and_then(|s| s.strip_suffix(".rvn"))
            {
                let id = digits
                    .parse::<u16>()
                    .map_err(|_| invalid("invalid database filename"))?;
                if name != format!("db-{id:05}.rvn") || !entry.file_type()?.is_file() {
                    return Err(invalid("invalid database file"));
                }
                ids.push(id);
            }
        }
        ids.sort_unstable();
        Ok((
            Arc::new(Self {
                path,
                threshold,
                _lock: lock,
            }),
            ids,
        ))
    }

    fn filename(&self, id: u16) -> PathBuf {
        self.path.join(format!("db-{id:05}.rvn"))
    }

    fn snapshot(&self, id: u16, store: &Store, ring: NonZeroUsize) -> io::Result<File> {
        let staging = self.path.join(format!("db-{id:05}.pending"));
        match fs::remove_file(&staging) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let mut file = open_new(&staging)?;
        checkpoint::write(&mut file, id, store, ring)?;
        file.sync_all()?;
        publish(&staging, &self.filename(id))?;
        Ok(file)
    }

    pub fn create(
        self: &Arc<Self>,
        id: u16,
        store: &Store,
        ring: NonZeroUsize,
    ) -> io::Result<Journal> {
        if self.filename(id).try_exists()? {
            return Err(invalid("database file already exists; restart to recover"));
        }
        let file = self.snapshot(id, store, ring)?;
        Ok(Journal {
            file: Some(file),
            dir: self.clone(),
            id,
            epoch: store.epoch().clone(),
            ring,
            tail: 0,
        })
    }

    pub fn recover(self: &Arc<Self>, id: u16, ring: NonZeroUsize) -> io::Result<(Store, Journal)> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.filename(id))?;
        let mut input = BufReader::new(&file);
        let (mut store, previous_ring) = checkpoint::read(&mut input, id)?;
        let start = input.stream_position()?;
        let mut end = start;
        let size = file.metadata()?.len();
        while end < size {
            let Some(bytes) = replay(&mut input, id, &mut store, size - end)? else {
                break;
            };
            end += bytes;
        }
        drop(input);
        if end != size {
            file.set_len(end)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(end))?;
        let mut tail = end - start;
        if ring != previous_ring {
            drop(file);
            store.set_history_capacity(ring);
            file = self.snapshot(id, &store, ring)?;
            tail = 0;
        }
        let epoch = store.epoch().clone();
        Ok((
            store,
            Journal {
                file: Some(file),
                dir: self.clone(),
                id,
                epoch,
                ring,
                tail,
            },
        ))
    }
}

pub struct Journal {
    file: Option<File>,
    dir: Arc<Directory>,
    id: u16,
    epoch: Bytes,
    ring: NonZeroUsize,
    tail: u64,
}

impl Journal {
    pub fn execute(
        &mut self,
        store: &mut Store,
        request: &Request,
    ) -> io::Result<Result<Vec<Outcome>, rivet_kv::kernel::Failure>> {
        use rivet_kv::kernel::Failure;
        if self.file.is_none() {
            return Ok(Err(Failure::global(Fault::Unavailable)));
        }
        let Command::Batch { epoch, items } = &request.command else {
            return Err(invalid("unexpected journal command"));
        };
        if !items.iter().any(|item| item.op.writes()) {
            return Ok(store.execute(epoch, items));
        }
        if self.tail >= self.dir.threshold {
            // Windows cannot replace an open destination. The directory lock
            // stays held. A failed replacement leaves this journal unavailable.
            self.file = None;
            self.file = Some(self.dir.snapshot(self.id, store, self.ring)?);
            self.tail = 0;
        }
        let mut error = None;
        let result = store.execute_with_commit(epoch, items, |before, after| {
            self.append(request, before, after).map_err(|e| {
                error = Some(e);
                Fault::Unavailable
            })
        });
        if let Some(e) = error {
            self.file = None;
            return Err(e);
        }
        Ok(result)
    }

    fn append(&mut self, request: &Request, before: u64, after: u64) -> io::Result<()> {
        let mut payload = Vec::new();
        rvt2::encode_request(request, &mut payload)?;
        let mut header = [0; HEADER];
        header[..4].copy_from_slice(RECORD);
        header[4..12].copy_from_slice(&before.to_be_bytes());
        header[12..20].copy_from_slice(&after.to_be_bytes());
        header[20..24].copy_from_slice(&(payload.len() as u32).to_be_bytes());
        let mut digest = Context::new(&SHA256);
        digest.update(&self.epoch);
        digest.update(&header);
        let head_hash = digest.clone().finish();
        digest.update(&payload);
        let trailer = digest.finish();
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("journal closed"))?;
        file.write_all(&header)?;
        file.write_all(head_hash.as_ref())?;
        file.write_all(&payload)?;
        file.write_all(trailer.as_ref())?;
        file.sync_all()?;
        self.tail += (HEADER + 2 * HASH + payload.len()) as u64;
        Ok(())
    }
}

fn replay(
    input: &mut impl BufRead,
    id: u16,
    store: &mut Store,
    remaining: u64,
) -> io::Result<Option<u64>> {
    let mut header = [0; HEADER + HASH];
    let available = (remaining.min(header.len() as u64)) as usize;
    input.read_exact(&mut header[..available])?;
    let prefix = available.min(RECORD.len());
    if header[..prefix] != RECORD[..prefix] {
        return Err(invalid("invalid journal record marker"));
    }
    if available < header.len() {
        return Ok(None);
    }
    let (bytes, check) = header.split_at(HEADER);
    let mut digest = Context::new(&SHA256);
    digest.update(store.epoch());
    digest.update(bytes);
    if digest.clone().finish().as_ref() != check {
        return Err(invalid("corrupt journal header"));
    }
    let before = u64::from_be_bytes(bytes[4..12].try_into().unwrap());
    let after = u64::from_be_bytes(bytes[12..20].try_into().unwrap());
    let length = u32::from_be_bytes(bytes[20..24].try_into().unwrap()) as usize;
    if before != store.revision() || after <= before || !(20..=MAX_FRAME).contains(&length) {
        return Err(invalid("invalid journal sequence or frame size"));
    }
    let record = (HEADER + HASH * 2 + length) as u64;
    if remaining < record {
        return Ok(None);
    }
    let mut payload = BytesMut::zeroed(length);
    input.read_exact(&mut payload)?;
    let mut trailer = [0; HASH];
    input.read_exact(&mut trailer)?;
    digest.update(&payload);
    if digest.finish().as_ref() != trailer {
        return Err(invalid("corrupt journal payload"));
    }
    let request =
        rvt2::decode(&mut payload)?.ok_or_else(|| invalid("incomplete stored request"))?;
    let Command::Batch { epoch, items } = request.command else {
        return Err(invalid("unexpected journal command"));
    };
    if request.database != id || !payload.is_empty() {
        return Err(invalid("invalid stored database or trailing bytes"));
    }
    store.execute(&epoch, &items).map_err(io::Error::other)?;
    if store.revision() != after {
        return Err(invalid("journal revision diverged"));
    }
    Ok(Some(record))
}
