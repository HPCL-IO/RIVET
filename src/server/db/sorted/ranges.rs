use super::{Op, Result, Row, SYNTAX, SortedSet, eq, integer, score};
use bytes::Bytes;
use std::{cmp::Ordering, ops::Range};

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Rank,
    Score,
    Lex,
}

pub(super) struct Selection {
    pub span: Range<usize>,
    pub rev: bool,
    pub scores: bool,
}

fn boundary(z: &SortedSet, before: impl Fn(&Row) -> bool) -> usize {
    z.order
        .binary_search_by(|row| {
            if before(row) {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        })
        .unwrap_err()
}

fn score_boundary(z: &SortedSet, raw: &[u8], upper: bool) -> Result<usize> {
    let exclusive = raw.starts_with(b"(");
    let value =
        score(&raw[usize::from(exclusive)..]).map_err(|_| "ERR min or max is not a float")?;
    Ok(boundary(z, |row| {
        row.1 < value || row.1 == value && upper != exclusive
    }))
}

fn lex_boundary(z: &SortedSet, raw: &[u8], upper: bool) -> Result<usize> {
    match raw {
        b"-" => Ok(0),
        b"+" => Ok(z.order.len()),
        [bracket @ (b'[' | b'('), member @ ..] => Ok(boundary(z, |row| {
            let cmp = row.0.as_ref().cmp(member);
            cmp == Ordering::Less || cmp == Ordering::Equal && upper != (*bracket == b'(')
        })),
        _ => Err("ERR min or max not valid string range item"),
    }
}

pub(super) fn selection(op: Op, args: &[Bytes], z: &SortedSet) -> Result<Selection> {
    use Op::*;
    let modern = matches!(op, Zrange | Zrangestore);
    let mut mode = match op {
        Zcount | Zrangebyscore | Zrevrangebyscore | Zremrangebyscore => Mode::Score,
        Zlexcount | Zrangebylex | Zrevrangebylex | Zremrangebylex => Mode::Lex,
        _ => Mode::Rank,
    };
    let mut rev = matches!(op, Zrevrange | Zrevrangebyscore | Zrevrangebylex);
    let mut scores = false;
    let mut limit = None;
    let mut options = args[2..].iter();
    while let Some(opt) = options.next() {
        if modern && mode == Mode::Rank && eq(opt, b"BYSCORE") {
            mode = Mode::Score;
        } else if modern && mode == Mode::Rank && eq(opt, b"BYLEX") {
            mode = Mode::Lex;
        } else if modern && !rev && eq(opt, b"REV") {
            rev = true;
        } else if op != Zrangestore && eq(opt, b"WITHSCORES") {
            scores = true;
        } else if eq(opt, b"LIMIT") {
            let offset = integer(options.next().ok_or(SYNTAX)?)?;
            let count = integer(options.next().ok_or(SYNTAX)?)?;
            limit = Some((offset, count));
        } else {
            return Err(SYNTAX);
        }
    }
    let len = z.order.len();
    let span = if mode == Mode::Rank {
        if limit.is_some_and(|(_, n)| n != -1) {
            return Err(
                "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
            );
        }
        let span = super::super::list::range(integer(&args[0])?, integer(&args[1])?, len);
        if rev {
            len - span.end..len - span.start
        } else {
            span
        }
    } else {
        if mode == Mode::Lex && scores {
            return Err("ERR syntax error, WITHSCORES not supported in combination with BYLEX");
        }
        let bound = if mode == Mode::Score {
            score_boundary
        } else {
            lex_boundary
        };
        let lower = bound(z, &args[usize::from(rev)], false)?;
        let upper = bound(z, &args[usize::from(!rev)], true)?.max(lower);
        let (offset, count) = limit.unwrap_or((0, -1));
        let offset = usize::try_from(offset)
            .unwrap_or(usize::MAX)
            .min(upper - lower);
        let count = usize::try_from(count)
            .unwrap_or(usize::MAX)
            .min(upper - lower - offset);
        if rev {
            upper - offset - count..upper - offset
        } else {
            lower + offset..lower + offset + count
        }
    };
    Ok(Selection { span, rev, scores })
}
