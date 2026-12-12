use super::{ARITY, Op, Reply, Result, SYNTAX, eq, integer, list::End};
use bytes::Bytes;
use std::time::{Duration, Instant};

pub(in crate::server) enum Take {
    Streams(Box<super::stream::read::ReadRequest>),
    Sorted { maximum: bool, count: Option<usize> },
    Single(End),
    Multiple(End, usize),
    Move { target: Bytes, from: End, to: End },
}

pub(in crate::server) struct PopRequest<'a> {
    pub keys: &'a [Bytes],
    pub take: Take,
    pub deadline: Option<Instant>,
}

impl Take {
    pub(in crate::server) fn empty(&self) -> Reply {
        match self {
            Self::Move { .. } => Reply::Null,
            _ => Reply::NullArray,
        }
    }
}

pub(in crate::server) fn blocking(op: Op) -> bool {
    matches!(
        op,
        Op::Blpop
            | Op::Brpop
            | Op::Blmove
            | Op::Brpoplpush
            | Op::Blmpop
            | Op::Bzpopmin
            | Op::Bzpopmax
            | Op::Bzmpop
    )
}

fn deadline(raw: &[u8]) -> Result<Option<Instant>> {
    let seconds: f64 = std::str::from_utf8(raw)
        .ok()
        .and_then(
            |s| match s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
                Some(hex) => u64::from_str_radix(hex, 16).ok().map(|v| v as f64),
                None => s.parse().ok(),
            },
        )
        .filter(|s: &f64| s.is_finite())
        .ok_or("ERR timeout is not a float or out of range")?;
    if seconds >= (i64::MAX / 1000) as f64 {
        return Err("ERR timeout is out of range");
    }
    if seconds < 0.0 {
        return Err("ERR timeout is negative");
    }
    if seconds == 0.0 {
        return Ok(None);
    }
    let duration =
        Duration::try_from_secs_f64(seconds).map_err(|_| "ERR timeout is out of range")?;
    Instant::now()
        .checked_add(duration)
        .map(Some)
        .ok_or("ERR timeout is out of range")
}

pub(in crate::server) fn request(op: Op, a: &[Bytes]) -> Result<PopRequest<'_>> {
    use Op::*;
    if !super::super::arity(op, a.len()) {
        return Err(ARITY);
    }
    let (args, timeout) = match op {
        Blmpop | Bzmpop => (&a[1..], deadline(&a[0])?),
        _ if blocking(op) => (&a[..a.len() - 1], deadline(&a[a.len() - 1])?),
        _ => (a, None),
    };
    let (keys, take) = match op {
        Bzpopmin | Bzpopmax => (
            args,
            Take::Sorted {
                maximum: op == Bzpopmax,
                count: None,
            },
        ),
        Blpop | Brpop => (
            args,
            Take::Single(if op == Blpop { End::Left } else { End::Right }),
        ),
        Lmove | Blmove | Rpoplpush | Brpoplpush => {
            let (from, to) = if args.len() == 4 {
                (End::parse(&args[2])?, End::parse(&args[3])?)
            } else {
                (End::Right, End::Left)
            };
            (
                &args[..1],
                Take::Move {
                    target: args[1].clone(),
                    from,
                    to,
                },
            )
        }
        Lmpop | Blmpop | Zmpop | Bzmpop => {
            let n = integer(&args[0])
                .ok()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|n| *n > 0)
                .ok_or("ERR numkeys should be greater than 0")?;
            if n >= args.len() - 1 {
                return Err(SYNTAX);
            }
            let keys = &args[1..=n];
            let end = &args[1 + n];
            let count = match &args[2 + n..] {
                [] => 1,
                [c, value] if eq(c, b"COUNT") => integer(value)
                    .ok()
                    .and_then(|n| usize::try_from(n).ok())
                    .filter(|n| *n > 0)
                    .ok_or("ERR count should be greater than 0")?,
                _ => return Err(SYNTAX),
            };
            let take = if matches!(op, Zmpop | Bzmpop) {
                let maximum = if eq(end, b"MAX") {
                    true
                } else if eq(end, b"MIN") {
                    false
                } else {
                    return Err(SYNTAX);
                };
                Take::Sorted {
                    maximum,
                    count: Some(count),
                }
            } else {
                Take::Multiple(End::parse(end)?, count)
            };
            (keys, take)
        }
        _ => return Err(SYNTAX),
    };
    Ok(PopRequest {
        keys,
        take,
        deadline: timeout,
    })
}
