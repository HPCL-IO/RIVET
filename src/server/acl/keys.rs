use super::metadata;
use crate::server::{db::integer, wire::Op};
use bytes::Bytes;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::server) enum Access {
    Read,
    Write,
    Both,
}

#[derive(Clone, Copy)]
pub(in crate::server) enum Begin {
    Index(usize),
    Keyword(&'static [u8], isize),
}
#[derive(Clone, Copy)]
pub(in crate::server) enum Find {
    Range(isize, usize, usize),
    Count(usize, usize, usize),
}

#[derive(Default)]
pub(in crate::server) struct Targets<'a> {
    pub keys: Vec<(&'a Bytes, Access)>,
    pub all_read: bool,
    pub all_write: bool,
}

pub(in crate::server) fn legacy(op: Op, name: &str) -> (bool, i64, i64, i64, Vec<&'static str>) {
    let categories = metadata::categories(name).to_vec();
    let specs = metadata::specs(name);
    if op == Op::Migrate {
        return (true, 3, 3, 1, categories);
    }
    if matches!(op, Op::Sort | Op::SortRo) {
        return (true, 1, 1, 1, categories);
    }
    if specs.len() > 1
        && specs
            .iter()
            .enumerate()
            .all(|(i, s)| matches!(s, (Begin::Index(n), Find::Range(0, 1, 0), _) if *n == i+1))
    {
        return (false, 1, specs.len() as i64, 1, categories);
    }
    match specs {
        [(Begin::Index(first), Find::Range(last, step, 0), _)] => {
            let first = *first as i64;
            (
                false,
                first,
                if *last >= 0 {
                    first + *last as i64
                } else {
                    *last as i64
                },
                *step as i64,
                categories,
            )
        }
        [] if !matches!(op, Op::Rvcas | Op::Rvext | Op::RvextRo) => (false, 0, 0, 0, categories),
        _ => (true, 0, 0, 0, categories),
    }
}

pub(in crate::server) fn command_flags(
    op: Op,
    name: &str,
    args: &[Bytes],
    key: &Bytes,
    access: Access,
) -> &'static [&'static str] {
    if op == Op::Migrate {
        return &["RW", "access", "delete"];
    }
    if op == Op::Bitfield {
        return if args
            .iter()
            .skip(1)
            .any(|a| a.eq_ignore_ascii_case(b"SET") || a.eq_ignore_ascii_case(b"INCRBY"))
        {
            &["RW", "access", "update"]
        } else {
            &["RO", "access"]
        };
    }
    if op == Op::Set {
        return if access == Access::Write {
            &["OW", "update"]
        } else {
            &["RW", "access", "update"]
        };
    }
    if op == Op::Sort || op == Op::SortRo {
        return if access == Access::Write {
            &["OW", "update"]
        } else {
            &["RO", "access"]
        };
    }
    let flags = super::key_flags::spec_flags(name);
    if flags.len() == 1 {
        return flags[0];
    }
    if flags.len() > 1 {
        let at =
            (std::ptr::from_ref(key).addr() - args.as_ptr().addr()) / std::mem::size_of::<Bytes>();
        for ((begin, find, _), flags) in metadata::specs(name).iter().zip(flags) {
            if let Some(first) = start(args, *begin)
                && let Ok((from, to, step)) = key_range(args, first, *find)
                && (from..to).contains(&at)
                && (at - from).is_multiple_of(step)
            {
                return flags;
            }
        }
    }
    match access {
        Access::Read => &["RO", "access"],
        Access::Write => &["OW", "update"],
        Access::Both => &["RW", "access", "update"],
    }
}

fn start(args: &[Bytes], begin: Begin) -> Option<usize> {
    match begin {
        Begin::Index(i) => i.checked_sub(1),
        Begin::Keyword(name, from) => {
            if from > 0 {
                let i = from as usize - 1;
                let offset = args
                    .get(i..)?
                    .iter()
                    .position(|a| a.eq_ignore_ascii_case(name))?;
                Some(i + offset + 1)
            } else {
                let end = args.len().checked_add_signed(from)?.checked_add(1)?;
                Some(
                    args[..end]
                        .iter()
                        .rposition(|a| a.eq_ignore_ascii_case(name))?
                        + 1,
                )
            }
        }
    }
}

fn key_range(args: &[Bytes], first: usize, find: Find) -> Result<(usize, usize, usize), ()> {
    Ok(match find {
        Find::Range(last, step, limit) => {
            let to = if last >= 0 {
                first
                    .checked_add(last as usize)
                    .and_then(|v| v.checked_add(1))
                    .ok_or(())?
            } else if let Some(count) = args.len().saturating_sub(first).checked_div(limit) {
                first + count
            } else {
                args.len().checked_add_signed(last + 1).ok_or(())?
            };
            (first, to, step)
        }
        Find::Count(index, offset, step) => {
            let n = args
                .get(first + index)
                .and_then(|a| integer(a).ok())
                .and_then(|v| usize::try_from(v).ok())
                .ok_or(())?;
            let from = first + offset;
            let to = n
                .checked_mul(step)
                .and_then(|v| from.checked_add(v))
                .ok_or(())?;
            (from, to, step)
        }
    })
}

pub(in crate::server) fn targets<'a>(
    op: Op,
    command: &str,
    args: &'a [Bytes],
) -> Result<Targets<'a>, ()> {
    let mut out = Targets {
        all_read: matches!(command, "rvhotkeys" | "rvbigkeys"),
        ..Default::default()
    };
    match op {
        Op::Migrate => {
            let request = crate::server::migration::Plan::parse(args).map_err(|_| ())?;
            let access = if request.copy {
                Access::Read
            } else {
                Access::Both
            };
            out.keys
                .extend(request.keys.iter().map(|key| (key, access)));
        }
        Op::Rvcluster
            if args
                .first()
                .is_some_and(|s| s.eq_ignore_ascii_case(b"MOVE")) =>
        {
            out.all_write = true;
            out.all_read = true;
        }
        Op::Rvcluster if args.len() == 2 && args[0].eq_ignore_ascii_case(b"GET") => {
            out.keys.push((&args[1], Access::Read));
        }
        Op::Rvcluster => out.all_read = true,
        Op::Cluster
            if args.first().is_some_and(|s| {
                s.eq_ignore_ascii_case(b"SETSLOT") || crate::server::cluster::reconfigures(s)
            }) =>
        {
            out.all_read = true;
            out.all_write = true;
        }
        Op::Cluster
            if args.first().is_some_and(|s| {
                s.eq_ignore_ascii_case(b"GETKEYSINSLOT")
                    || s.eq_ignore_ascii_case(b"COUNTKEYSINSLOT")
            }) =>
        {
            out.all_read = true
        }
        Op::Tsqueryindex | Op::Tsmrange | Op::Tsmrevrange | Op::Tsmget => out.all_read = true,
        Op::Jsondebug
            if args
                .first()
                .is_some_and(|w| w.eq_ignore_ascii_case(b"MEMORY")) =>
        {
            out.keys.push((args.get(1).ok_or(())?, Access::Read));
        }
        Op::Keys
        | Op::Scan
        | Op::Randomkey
        | Op::Dbsize
        | Op::Rvchanges
        | Op::Rvcrdtpage
        | Op::Rvsnapshot
        | Op::Rvbackup
        | Op::Rvrepl
        | Op::Monitor => out.all_read = true,
        Op::Swapdb => {
            out.all_read = true;
            out.all_write = true;
        }
        Op::Flushdb | Op::Flushall | Op::Replicaof => out.all_write = true,
        Op::Rvcas => {
            let n = args
                .get(1)
                .and_then(|a| integer(a).ok())
                .and_then(|v| usize::try_from(v).ok())
                .ok_or(())?;
            let end = n.checked_mul(2).and_then(|v| v.checked_add(2)).ok_or(())?;
            for pair in args.get(2..end).ok_or(())?.chunks_exact(2) {
                out.keys.push((&pair[0], Access::Read));
            }
            return Ok(out);
        }
        _ => {}
    }
    for &(begin, find, mut access) in metadata::specs(command) {
        let Some(first) = start(args, begin) else {
            continue;
        };
        match op {
            Op::Set if !args.iter().skip(2).any(|a| a.eq_ignore_ascii_case(b"GET")) => {
                access = Access::Write
            }
            Op::EvalRo | Op::EvalshaRo | Op::FcallRo => access = Access::Read,
            _ => {}
        }
        let (from, to, step) = key_range(args, first, find)?;
        for key in args.get(from..to).ok_or(())?.iter().step_by(step) {
            out.keys.push((key, access));
        }
    }
    if matches!(command, "sort" | "sort_ro") {
        let mut store = None;
        let mut opts = args.iter().skip(1);
        while let Some(opt) = opts.next() {
            if opt.eq_ignore_ascii_case(b"BY") || opt.eq_ignore_ascii_case(b"GET") {
                let val = opts.next().ok_or(())?;
                if !(opt.eq_ignore_ascii_case(b"BY") && val.eq_ignore_ascii_case(b"nosort")
                    || opt.eq_ignore_ascii_case(b"GET") && val.as_ref() == b"#")
                {
                    out.all_read = true;
                }
            } else if opt.eq_ignore_ascii_case(b"STORE") {
                store = Some(opts.next().ok_or(())?);
            } else if opt.eq_ignore_ascii_case(b"LIMIT") {
                opts.next().ok_or(())?;
                opts.next().ok_or(())?;
            }
        }
        if let Some(destination) = store {
            out.keys.push((destination, Access::Write));
        }
    }
    Ok(out)
}
