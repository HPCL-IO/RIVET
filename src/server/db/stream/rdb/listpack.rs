use super::{Fields, Id, Reader, Stream, ZERO, invalid};
use bytes::Bytes;
use std::io::{self, Read};

struct Packed {
    bytes: Vec<u8>,
    elements: usize,
}

impl Packed {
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

    fn number(&mut self, value: usize) -> io::Result<()> {
        let start = self.bytes.len();
        if value < 128 {
            self.bytes.push(value as u8);
        } else {
            self.bytes.push(244);
            self.bytes
                .extend_from_slice(&i64::try_from(value).map_err(invalid)?.to_le_bytes());
        }
        self.back(start);
        Ok(())
    }

    fn string(&mut self, data: &[u8]) -> io::Result<()> {
        let start = self.bytes.len();
        match data.len() {
            n @ 0..64 => self.bytes.push(128 | n as u8),
            n @ 64..4096 => self
                .bytes
                .extend_from_slice(&(0xe000 | n as u16).to_be_bytes()),
            n => {
                self.bytes.push(240);
                self.bytes
                    .extend_from_slice(&u32::try_from(n).map_err(invalid)?.to_le_bytes());
            }
        }
        self.bytes.extend_from_slice(data);
        self.back(start);
        Ok(())
    }
}

pub(super) fn one(fields: &Fields) -> io::Result<Vec<u8>> {
    let n = fields.len() / 2;
    let mut lp = Packed {
        bytes: vec![0; 6],
        elements: 0,
    };
    for number in [1, 0, n] {
        lp.number(number)?;
    }
    for field in fields.iter().step_by(2) {
        lp.string(field)?;
    }
    for number in [0, 2, 0, 0] {
        lp.number(number)?;
    }
    for value in fields.iter().skip(1).step_by(2) {
        lp.string(value)?;
    }
    lp.number(n + 3)?;
    lp.bytes.push(255);
    let len = u32::try_from(lp.bytes.len()).map_err(invalid)?;
    lp.bytes[..4].copy_from_slice(&len.to_le_bytes());
    lp.bytes[4..6].copy_from_slice(&u16::try_from(lp.elements).unwrap_or(u16::MAX).to_le_bytes());
    Ok(lp.bytes)
}

fn take<'a>(items: &mut &'a [Bytes], n: usize) -> io::Result<&'a [Bytes]> {
    let (head, tail) = items
        .split_at_checked(n)
        .ok_or_else(|| invalid("short stream listpack"))?;
    *items = tail;
    Ok(head)
}
fn number(items: &mut &[Bytes]) -> io::Result<i64> {
    crate::server::db::integer(&take(items, 1)?[0]).map_err(invalid)
}
fn count(items: &mut &[Bytes]) -> io::Result<usize> {
    number(items)?.try_into().map_err(invalid)
}

pub(super) fn read(
    s: &mut Stream,
    master: Id,
    mut items: &[Bytes],
    r: &mut Reader<impl Read>,
) -> io::Result<()> {
    let live = count(&mut items)?;
    let removed = count(&mut items)?;
    let n = count(&mut items)?;
    let names = take(&mut items, n)?;
    if n == 0 || live == 0 || number(&mut items)? != 0 {
        return Err(invalid("invalid stream listpack header"));
    }
    let mut deleted = 0;
    let mut seen = 0;
    let mut previous = s.entries.get_max().map_or(ZERO, |(id, _)| *id);
    while !items.is_empty() {
        let start = items.len();
        let flags = number(&mut items)?;
        let id = Id(
            master.0.wrapping_add_signed(number(&mut items)?),
            master.1.wrapping_add_signed(number(&mut items)?),
        );
        if !(0..=3).contains(&flags) || id <= previous {
            return Err(invalid("invalid stream listpack entry"));
        }
        previous = id;
        let mut fields = Fields::new();
        if flags & 2 != 0 {
            let values = take(&mut items, n)?;
            if flags & 1 == 0 {
                r.charge(
                    n.checked_mul(64)
                        .ok_or_else(|| invalid("too many stream fields"))?,
                )?;
                for (key, value) in names.iter().zip(values) {
                    fields.push_back(key.clone());
                    fields.push_back(value.clone());
                }
            }
        } else {
            let n = count(&mut items)?;
            if n == 0 {
                return Err(invalid("stream entry has no fields"));
            }
            let data = take(
                &mut items,
                n.checked_mul(2)
                    .ok_or_else(|| invalid("too many stream fields"))?,
            )?;
            if flags & 1 == 0 {
                fields.extend(data.iter().cloned());
            }
        }
        let size = start - items.len();
        if count(&mut items)? != size {
            return Err(invalid("invalid stream listpack back count"));
        }
        if flags & 1 == 0 {
            s.entries.insert(id, fields);
            seen += 1;
        } else {
            deleted += 1;
        }
    }
    if seen != live || deleted != removed {
        return Err(invalid("invalid stream listpack totals"));
    }
    Ok(())
}
