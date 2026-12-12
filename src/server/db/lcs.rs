use super::{Reply, Result, SYNTAX, eq, integer};
use bytes::Bytes;

pub(super) fn run(a: Bytes, b: Bytes, opts: &[Bytes]) -> Result<Reply> {
    let (mut len_only, mut indices, mut with_len, mut min_len) = (false, false, false, 0);
    let mut opts = opts.iter();
    while let Some(o) = opts.next() {
        if eq(o, b"LEN") {
            len_only = true;
        } else if eq(o, b"IDX") {
            indices = true;
        } else if eq(o, b"WITHMATCHLEN") {
            with_len = true;
        } else if eq(o, b"MINMATCHLEN") {
            min_len = integer(opts.next().ok_or(SYNTAX)?)?.max(0) as usize;
        } else {
            return Err(SYNTAX);
        }
    }
    if indices && len_only {
        return Err(SYNTAX);
    }
    let cols = b.len() + 1;
    let cells = (a.len() + 1)
        .checked_mul(cols)
        .filter(|n| *n <= 16 * 1024 * 1024)
        .ok_or("ERR insufficient resources for LCS table")?;
    let mut table = vec![0u32; cells];
    for (i, x) in a.iter().enumerate() {
        for (j, y) in b.iter().enumerate() {
            let p = i * cols + j;
            table[p + cols + 1] = if x == y {
                table[p] + 1
            } else {
                table[p + 1].max(table[p + cols])
            };
        }
    }
    let len = i64::from(table[cells - 1]);
    if len_only {
        return Ok(Reply::Int(len));
    }
    let (mut i, mut j) = (a.len(), b.len());
    let mut sequence = Vec::new();
    let mut matches = Vec::new();
    while i > 0 && j > 0 {
        if a[i - 1] == b[j - 1] {
            let ends = (i, j);
            while i > 0 && j > 0 && a[i - 1] == b[j - 1] {
                i -= 1;
                j -= 1;
                if !indices {
                    sequence.push(a[i]);
                }
            }
            if indices && ends.0 - i >= min_len {
                let span = |start: usize, end: usize| {
                    Reply::Array(vec![Reply::Int(start as i64), Reply::Int(end as i64 - 1)])
                };
                let mut m = vec![span(i, ends.0), span(j, ends.1)];
                if with_len {
                    m.push(Reply::Int((ends.0 - i) as i64));
                }
                matches.push(Reply::Array(m));
            }
        } else if table[(i - 1) * cols + j] > table[i * cols + j - 1] {
            i -= 1;
        } else {
            j -= 1;
        }
    }
    if indices {
        Ok(Reply::Map(vec![
            (Reply::text("matches"), Reply::Array(matches)),
            (Reply::text("len"), Reply::Int(len)),
        ]))
    } else {
        sequence.reverse();
        Ok(Reply::Bulk(sequence.into()))
    }
}
