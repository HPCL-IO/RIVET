use chacha20poly1305::{
    XChaCha20Poly1305,
    aead::stream::{DecryptorBE32, EncryptorBE32},
};
use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
    sync::Arc,
};
use zeroize::Zeroizing;

const BLOCK: usize = 64 * 1024;
const TAG: usize = 16;
const NONCE: usize = 19;

#[derive(Clone)]
pub(super) struct Key(Arc<Zeroizing<[u8; 32]>>);

impl Key {
    pub fn load(path: &Path) -> io::Result<Self> {
        let mut file = File::open(path)?;
        let mut bytes = Zeroizing::new([0u8; 32]);
        file.read_exact(bytes.as_mut())?;
        if file.read(&mut [0u8; 1])? != 0 {
            return Err(io::Error::other(
                "storage key must contain exactly 32 raw bytes",
            ));
        }
        Ok(Self(Arc::new(bytes)))
    }
}

pub(super) fn ciphertext_size(plain: u64) -> io::Result<u64> {
    let full = plain / BLOCK as u64;
    if full > u32::MAX as u64 {
        return Err(io::Error::other("encrypted stream exceeds block limit"));
    }
    plain
        .checked_add((full + 1) * TAG as u64 + NONCE as u64)
        .ok_or_else(|| io::Error::other("encrypted stream too large"))
}

pub(super) struct Encoder<'a, W> {
    sink: W,
    cipher: EncryptorBE32<XChaCha20Poly1305>,
    aad: &'a [u8],
    buffer: Zeroizing<Vec<u8>>,
}

impl<'a, W: Write> Encoder<'a, W> {
    pub fn new(mut sink: W, key: &Key, aad: &'a [u8]) -> io::Result<Self> {
        let mut nonce = [0u8; NONCE];
        getrandom::fill(&mut nonce).map_err(io::Error::other)?;
        sink.write_all(&nonce)?;
        Ok(Self {
            sink,
            cipher: EncryptorBE32::new((&**key.0).into(), (&nonce).into()),
            aad,
            buffer: Zeroizing::new(Vec::with_capacity(BLOCK + TAG)),
        })
    }
    pub fn finish(mut self) -> io::Result<()> {
        self.cipher
            .encrypt_last_in_place(self.aad, &mut *self.buffer)
            .map_err(|_| io::Error::other("stream encryption failed"))?;
        self.sink.write_all(&self.buffer)?;
        self.sink.flush()
    }
}

impl<W: Write> Write for Encoder<'_, W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let n = data.len().min(BLOCK - self.buffer.len());
        self.buffer.extend_from_slice(&data[..n]);
        if self.buffer.len() == BLOCK {
            self.cipher
                .encrypt_next_in_place(self.aad, &mut *self.buffer)
                .map_err(|_| io::Error::other("stream encryption failed"))?;
            self.sink.write_all(&self.buffer)?;
            self.buffer.clear();
        }
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.sink.flush()
    }
}

pub(super) struct Decoder<'a, R> {
    source: R,
    cipher: Option<DecryptorBE32<XChaCha20Poly1305>>,
    aad: &'a [u8],
    buffer: Zeroizing<Vec<u8>>,
    index: usize,
    remaining: u64,
}

impl<'a, R: Read> Decoder<'a, R> {
    pub fn new(mut source: R, size: u64, key: &Key, aad: &'a [u8]) -> io::Result<Self> {
        let remaining = size
            .checked_sub(NONCE as u64)
            .filter(|n| *n >= TAG as u64)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "truncated encrypted stream")
            })?;
        let mut nonce = [0u8; NONCE];
        source.read_exact(&mut nonce)?;
        Ok(Self {
            source,
            cipher: Some(DecryptorBE32::new((&**key.0).into(), (&nonce).into())),
            aad,
            buffer: Zeroizing::new(Vec::with_capacity(BLOCK + TAG)),
            index: 0,
            remaining,
        })
    }
}

impl<R: Read> Read for Decoder<'_, R> {
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        if self.index == self.buffer.len() {
            let Some(cipher) = self.cipher.as_mut() else {
                return Ok(0);
            };
            let size = self.remaining.min((BLOCK + TAG) as u64) as usize;
            self.buffer.resize(size, 0);
            self.source.read_exact(&mut self.buffer)?;
            self.remaining -= size as u64;
            let result = if self.remaining == 0 {
                self.cipher
                    .take()
                    .unwrap()
                    .decrypt_last_in_place(self.aad, &mut *self.buffer)
            } else {
                cipher.decrypt_next_in_place(self.aad, &mut *self.buffer)
            };
            result.map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "storage authentication failed")
            })?;
            self.index = 0;
        }
        let n = data.len().min(self.buffer.len() - self.index);
        data[..n].copy_from_slice(&self.buffer[self.index..self.index + n]);
        self.index += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authenticated_stream_boundaries_and_context() {
        let mut bytes = Zeroizing::new([0u8; 32]);
        getrandom::fill(bytes.as_mut()).unwrap();
        let key = Key(Arc::new(bytes));
        for size in [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 2 * BLOCK + 20] {
            let payload = vec![0xac; size];
            let mut encrypted = vec![];
            let mut encoder = Encoder::new(&mut encrypted, &key, b"snapshot").unwrap();
            encoder.write_all(&payload).unwrap();
            encoder.finish().unwrap();
            assert_eq!(
                ciphertext_size(size as u64).unwrap(),
                encrypted.len() as u64
            );
            let read = |data: &[u8], aad: &[u8]| -> io::Result<Vec<u8>> {
                let mut decoder = Decoder::new(data, data.len() as u64, &key, aad)?;
                let mut decoded = Vec::new();
                decoder.read_to_end(&mut decoded)?;
                Ok(decoded)
            };
            assert_eq!(read(&encrypted, b"snapshot").unwrap(), payload);
            assert!(read(&encrypted, b"journal").is_err());
            assert!(read(&encrypted[..encrypted.len() - 1], b"snapshot").is_err());
            encrypted[NONCE] ^= 1;
            assert!(read(&encrypted, b"snapshot").is_err());
        }
    }
}
