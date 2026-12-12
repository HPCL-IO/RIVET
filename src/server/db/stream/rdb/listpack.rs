use super::{Fields, Id, Reader, Stream, ZERO, invalid};
use bytes::Bytes;
use std::io::{self, Read};

use crate::server::db::listpack::Builder;

pub(super) fn one(fields: &Fields) -> io::Result<Vec<u8>> {
    let n = fields.len() / 2;
    let mut lp = Builder::new();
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
    lp.finish()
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
