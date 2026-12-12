use super::disk::invalid;
use bytes::Bytes;
use ring::digest::{self, Context, SHA256};
use rivet_kv::{
    Change, Entry,
    kernel::{MAX_FRAME, Store},
};
use std::{
    collections::{HashMap, VecDeque},
    fs::File,
    io::{self, BufWriter, Read, Write},
    num::NonZeroUsize,
};

const MAGIC: &[u8; 8] = b"RVNDB\x01\r\n";
const HEADER: usize = 8 + 2 + 16 + 8 + 8 + 8 + 4;
const HASH: usize = 32;

struct Checked<S> {
    io: S,
    digest: Context,
}
impl<S> Checked<S> {
    fn new(io: S, header: &[u8]) -> Self {
        let mut digest = Context::new(&SHA256);
        digest.update(header);
        Self { io, digest }
    }
}
impl<S: Write> Write for Checked<S> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.io.write(bytes)?;
        self.digest.update(&bytes[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.io.flush()
    }
}
impl<S: Read> Read for Checked<S> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let n = self.io.read(bytes)?;
        self.digest.update(&bytes[..n]);
        Ok(n)
    }
}

fn write_row(
    out: &mut impl Write,
    revision: u64,
    key: &[u8],
    value: Option<&Bytes>,
) -> io::Result<()> {
    out.write_all(&revision.to_be_bytes())?;
    out.write_all(&(key.len() as u32).to_be_bytes())?;
    out.write_all(&value.map_or(u32::MAX, |v| v.len() as u32).to_be_bytes())?;
    out.write_all(key)?;
    if let Some(value) = value {
        out.write_all(value)?;
    }
    Ok(())
}

pub fn write(file: &mut File, id: u16, store: &Store, ring: NonZeroUsize) -> io::Result<()> {
    let mut out = BufWriter::new(file);
    let mut header = [0; HEADER];
    header[..8].copy_from_slice(MAGIC);
    header[8..10].copy_from_slice(&id.to_be_bytes());
    header[10..26].copy_from_slice(store.epoch());
    header[26..34].copy_from_slice(&store.revision().to_be_bytes());
    header[34..42].copy_from_slice(&(store.entries().len() as u64).to_be_bytes());
    header[42..50].copy_from_slice(&(store.events().len() as u64).to_be_bytes());
    header[50..54].copy_from_slice(&(ring.get() as u32).to_be_bytes());
    out.write_all(&header)?;
    out.write_all(digest::digest(&SHA256, &header).as_ref())?;
    let mut body = Checked::new(out, &header);
    for (key, entry) in store.entries() {
        write_row(&mut body, entry.revision, key, Some(&entry.value))?;
    }
    for event in store.events() {
        write_row(&mut body, event.revision, &event.key, event.value.as_ref())?;
    }
    body.io.write_all(body.digest.finish().as_ref())?;
    body.io.flush()
}

fn read_row(input: &mut impl Read, maximum: u64) -> io::Result<Change<Bytes>> {
    let mut row = [0; 16];
    input.read_exact(&mut row)?;
    let revision = u64::from_be_bytes(row[..8].try_into().unwrap());
    let key = u32::from_be_bytes(row[8..12].try_into().unwrap()) as usize;
    let value = u32::from_be_bytes(row[12..].try_into().unwrap());
    let live = value != u32::MAX;
    let value = if live { value as usize } else { 0 };
    if revision == 0 || revision > maximum || key.saturating_add(value) > MAX_FRAME {
        return Err(invalid("invalid checkpoint entry"));
    }
    fn bytes(reader: &mut impl Read, n: usize) -> io::Result<Bytes> {
        let mut b = vec![0; n];
        reader.read_exact(&mut b)?;
        Ok(b.into())
    }
    Ok(Change {
        revision,
        key: bytes(input, key)?,
        value: if live {
            Some(bytes(input, value)?)
        } else {
            None
        },
    })
}

pub fn read(input: &mut impl Read, id: u16) -> io::Result<(Store, NonZeroUsize)> {
    let mut header = [0; HEADER];
    let mut hash = [0; HASH];
    input.read_exact(&mut header)?;
    input.read_exact(&mut hash)?;
    if &header[..8] != MAGIC
        || header[8..10] != id.to_be_bytes()
        || digest::digest(&SHA256, &header).as_ref() != hash
    {
        return Err(invalid("invalid native checkpoint header or database"));
    }
    let epoch = Bytes::copy_from_slice(&header[10..26]);
    let revision = u64::from_be_bytes(header[26..34].try_into().unwrap());
    let rows = u64::from_be_bytes(header[34..42].try_into().unwrap());
    let count = u64::from_be_bytes(header[42..50].try_into().unwrap());
    let cap = u32::from_be_bytes(header[50..54].try_into().unwrap()) as usize;
    let ring = NonZeroUsize::new(cap).ok_or_else(|| invalid("zero checkpoint ring capacity"))?;
    if rows > revision || count > revision || cap > 1 << 20 || count > cap as u64 {
        return Err(invalid("invalid checkpoint counts"));
    }
    let mut body = Checked::new(input, &header);
    let mut entries = HashMap::new();
    for _ in 0..rows {
        let row = read_row(&mut body, revision)?;
        let value = row
            .value
            .ok_or_else(|| invalid("deleted checkpoint entry"))?;
        if entries
            .insert(
                row.key,
                Entry {
                    revision: row.revision,
                    value,
                },
            )
            .is_some()
        {
            return Err(invalid("duplicate checkpoint key"));
        }
    }
    let mut events = VecDeque::new();
    for offset in 0..count {
        let row = read_row(&mut body, revision)?;
        if row.revision != revision - count + offset + 1 {
            return Err(invalid("invalid checkpoint history sequence"));
        }
        events.push_back(row);
    }
    body.io.read_exact(&mut hash)?;
    if body.digest.finish().as_ref() != hash {
        return Err(invalid("corrupt checkpoint contents"));
    }
    Store::from_snapshot(ring, epoch, revision, entries, events)
        .map(|store| (store, ring))
        .map_err(|_| invalid("invalid checkpoint state"))
}
