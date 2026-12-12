use std::io;
pub(super) struct Builder {
    bytes: Vec<u8>,
    elements: usize,
}

impl Builder {
    pub(super) fn new() -> Self {
        Self {
            bytes: vec![0; 6],
            elements: 0,
        }
    }

    fn back(&mut self, start: usize) {
        let len = self.bytes.len() - start;
        let n = match len {
            0..=127 => 1,
            128..16383 => 2,
            16383..2097151 => 3,
            2097151..268435455 => 4,
            _ => 5,
        };
        for i in 0..n {
            let v = ((len >> (7 * (n - 1 - i))) & 127) as u8;
            self.bytes.push(if i == 0 { v } else { v | 128 });
        }
        self.elements += 1;
    }

    pub(super) fn number(&mut self, value: usize) -> io::Result<()> {
        let start = self.bytes.len();
        if value < 128 {
            self.bytes.push(value as u8);
        } else {
            self.bytes.push(244);
            self.bytes.extend_from_slice(
                &i64::try_from(value)
                    .map_err(io::Error::other)?
                    .to_le_bytes(),
            );
        }
        self.back(start);
        Ok(())
    }

    pub(super) fn integer(&mut self, value: i64) {
        let start = self.bytes.len();
        match value {
            0..=127 => self.bytes.push(value as u8),
            -4096..=4095 => self
                .bytes
                .extend_from_slice(&(0xc000 | (value as u16 & 0x1fff)).to_be_bytes()),
            _ => {
                let width = if i16::try_from(value).is_ok() {
                    2
                } else if (-8388608..=8388607).contains(&value) {
                    3
                } else if i32::try_from(value).is_ok() {
                    4
                } else {
                    8
                };
                self.bytes.push(match width {
                    2 => 241,
                    3 => 242,
                    4 => 243,
                    _ => 244,
                });
                self.bytes.extend_from_slice(&value.to_le_bytes()[..width]);
            }
        }
        self.back(start);
    }
    pub(super) fn string(&mut self, data: &[u8]) -> io::Result<()> {
        self.string_range(data).map(drop)
    }

    pub(super) fn string_range(&mut self, data: &[u8]) -> io::Result<std::ops::Range<usize>> {
        let start = self.bytes.len();
        match data.len() {
            n @ 0..64 => self.bytes.push(128 | n as u8),
            n @ 64..4096 => self
                .bytes
                .extend_from_slice(&(0xe000 | n as u16).to_be_bytes()),
            n => {
                self.bytes.push(240);
                self.bytes
                    .extend_from_slice(&u32::try_from(n).map_err(io::Error::other)?.to_le_bytes());
            }
        }
        let offset = self.bytes.len();
        self.bytes.extend_from_slice(data);
        self.back(start);
        Ok(offset..offset + data.len())
    }
    pub(super) fn finish(mut self) -> io::Result<Vec<u8>> {
        self.bytes.push(255);
        let len = u32::try_from(self.bytes.len()).map_err(io::Error::other)?;
        self.bytes[..4].copy_from_slice(&len.to_le_bytes());
        self.bytes[4..6].copy_from_slice(
            &u16::try_from(self.elements)
                .unwrap_or(u16::MAX)
                .to_le_bytes(),
        );
        Ok(self.bytes)
    }
}
