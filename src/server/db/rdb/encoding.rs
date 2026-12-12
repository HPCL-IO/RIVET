use super::invalid;
use bytes::Bytes;
use std::io::{self, Read, Write};

const fn crc_table() -> [u64; 256] {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut n = i as u64;
        let mut j = 0;
        while j < 8 {
            n = (n >> 1) ^ if n & 1 != 0 { 0x95ac9329ac4bc9b5 } else { 0 };
            j += 1;
        }
        table[i] = n;
        i += 1;
    }
    table
}

const CRC: [u64; 256] = crc_table();

pub(super) fn crc64(mut crc: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        crc = CRC[usize::from(crc as u8 ^ byte)] ^ (crc >> 8);
    }
    crc
}

pub(super) struct CheckedIo<T> {
    pub io: T,
    pub crc: u64,
}

impl<T> CheckedIo<T> {
    pub fn new(io: T) -> Self {
        Self { io, crc: 0 }
    }
}

impl<T: Read> Read for CheckedIo<T> {
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        let n = self.io.read(data)?;
        self.crc = crc64(self.crc, &data[..n]);
        Ok(n)
    }
}

impl<T: Write> Write for CheckedIo<T> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let n = self.io.write(data)?;
        self.crc = crc64(self.crc, &data[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.io.flush()
    }
}

pub(in crate::server::db) fn write_len(w: &mut impl Write, len: usize) -> io::Result<()> {
    write_number(w, len as u64)
}

pub(in crate::server::db) fn write_number(w: &mut impl Write, len: u64) -> io::Result<()> {
    match len {
        0..64 => w.write_all(&[len as u8]),
        64..16384 => w.write_all(&((len as u16) | 0x4000).to_be_bytes()),
        _ if u32::try_from(len).is_ok() => {
            w.write_all(&[0x80])?;
            w.write_all(&(len as u32).to_be_bytes())
        }
        _ => {
            w.write_all(&[0x81])?;
            w.write_all(&len.to_be_bytes())
        }
    }
}

pub(in crate::server::db) fn write_string(w: &mut impl Write, value: &[u8]) -> io::Result<()> {
    write_len(w, value.len())?;
    w.write_all(value)
}

pub(in crate::server::db) struct Reader<R> {
    pub io: R,
    pub budget: usize,
}

impl<R: Read> Reader<R> {
    pub fn new(io: R, budget: usize) -> Self {
        Self { io, budget }
    }
    pub fn charge(&mut self, bytes: usize) -> io::Result<()> {
        self.budget = self
            .budget
            .checked_sub(bytes)
            .ok_or_else(|| invalid("RDB object exceeds allocation limit"))?;
        Ok(())
    }
    pub fn fixed<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        let mut buf = [0; N];
        self.io.read_exact(&mut buf)?;
        Ok(buf)
    }
    pub fn byte(&mut self) -> io::Result<u8> {
        Ok(self.fixed::<1>()?[0])
    }
    fn number_from(&mut self, first: u8) -> io::Result<u64> {
        match first {
            0..64 => Ok(u64::from(first)),
            64..128 => Ok((u64::from(first & 63) << 8) | u64::from(self.byte()?)),
            128 => Ok(u64::from(u32::from_be_bytes(self.fixed()?))),
            129 => Ok(u64::from_be_bytes(self.fixed()?)),
            _ => Err(invalid("invalid RDB length")),
        }
    }
    pub fn number(&mut self) -> io::Result<u64> {
        let first = self.byte()?;
        self.number_from(first)
    }
    pub fn len(&mut self) -> io::Result<usize> {
        self.number()?.try_into().map_err(invalid)
    }
    pub fn count(&mut self, overhead: usize) -> io::Result<usize> {
        let n = self.len()?;
        self.charge(
            n.checked_mul(overhead)
                .ok_or_else(|| invalid("invalid RDB element count"))?,
        )?;
        Ok(n)
    }
    pub fn bytes(&mut self, n: usize) -> io::Result<Bytes> {
        self.charge(n)?;
        let mut buf = Vec::new();
        (&mut self.io).take(n as u64).read_to_end(&mut buf)?;
        if buf.len() != n {
            return Err(invalid("truncated RDB string"));
        }
        Ok(buf.into())
    }
    pub fn string(&mut self) -> io::Result<Bytes> {
        let prefix = self.byte()?;
        match prefix {
            192 => Ok((self.byte()? as i8).to_string().into()),
            193 => Ok(i16::from_le_bytes(self.fixed()?).to_string().into()),
            194 => Ok(i32::from_le_bytes(self.fixed()?).to_string().into()),
            195 => {
                let compressed = self.len()?;
                let size = self.len()?;
                let input = self.bytes(compressed)?;
                self.charge(size)?;
                decompress(&input, size)
            }
            _ => {
                let n = self.number_from(prefix)?.try_into().map_err(invalid)?;
                self.bytes(n)
            }
        }
    }
}

fn decompress(data: &[u8], size: usize) -> io::Result<Bytes> {
    let mut out = Vec::new();
    let mut bytes = data.iter().copied();
    while let Some(control) = bytes.next() {
        if control < 32 {
            let n = usize::from(control) + 1;
            if n > bytes.len() || n > size - out.len() {
                return Err(invalid("invalid RDB LZF literal"));
            }
            out.extend((&mut bytes).take(n));
        } else {
            let mut n = usize::from(control >> 5);
            if n == 7 {
                n += usize::from(
                    bytes
                        .next()
                        .ok_or_else(|| invalid("truncated LZF length"))?,
                );
            }
            n += 2;
            let distance = ((usize::from(control) & 31) << 8)
                + usize::from(
                    bytes
                        .next()
                        .ok_or_else(|| invalid("truncated LZF distance"))?,
                )
                + 1;
            if distance > out.len() || n > size - out.len() {
                return Err(invalid("invalid RDB LZF reference"));
            }
            for _ in 0..n {
                out.push(out[out.len() - distance]);
            }
        }
    }
    if out.len() != size {
        return Err(invalid("incorrect LZF output length"));
    }
    Ok(out.into())
}
