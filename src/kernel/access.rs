use super::{Failure, Fault, Item, Operation};
use bytes::Bytes;
use parking_lot::RwLock;
use std::{
    collections::HashMap,
    fs::File,
    io::{self, Read},
    ops::RangeInclusive,
    path::Path,
    sync::Arc,
    thread,
    time::Duration,
};

const MAX_FILE: usize = 1 << 20;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    Read,
    Write,
    Delete,
    Add,
    Dot,
    Select,
}

impl Action {
    pub(crate) const ALL: [Self; 6] = [
        Self::Read,
        Self::Write,
        Self::Delete,
        Self::Add,
        Self::Dot,
        Self::Select,
    ];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Delete => "delete",
            Self::Add => "add",
            Self::Dot => "dot",
            Self::Select => "select",
        }
    }
    pub(crate) fn operation(op: &Operation) -> Self {
        match op {
            Operation::Get => Self::Read,
            Operation::Put(_) => Self::Write,
            Operation::Delete => Self::Delete,
            Operation::Add(_) => Self::Add,
            Operation::Dot(_) => Self::Dot,
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Rights(u8);

impl Rights {
    pub(crate) fn add(&mut self, action: Action) {
        self.0 |= 1 << action as u8;
    }
    pub(crate) fn contains(self, action: Action) -> bool {
        self.0 & (1 << action as u8) != 0
    }
}

pub(crate) fn check_items(
    from: usize,
    database: usize,
    items: &[Item],
    allows: impl Fn(Action, Option<&Bytes>) -> bool,
) -> Result<(), Failure> {
    if from != database && !allows(Action::Select, None) {
        return Err(Failure::global(Fault::Denied));
    }
    for (index, item) in items.iter().enumerate() {
        let action = Action::operation(&item.op);
        let key = Some(&item.key);
        if !allows(action, key)
            || (item.expected.is_some() && action != Action::Read && !allows(Action::Read, key))
        {
            return Err(Failure {
                index,
                fault: Fault::Denied,
            });
        }
    }
    Ok(())
}

enum Scope {
    All,
    Exact(Vec<u8>),
    Prefix(Vec<u8>),
}

impl Scope {
    fn matches(&self, key: &[u8]) -> bool {
        match self {
            Self::All => true,
            Self::Exact(pattern) => key == pattern,
            Self::Prefix(prefix) => key.starts_with(prefix),
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        if raw == "*" {
            return Some(Self::All);
        }
        let (kind, arg) = raw.split_once(':')?;
        let bytes = match kind {
            "key" | "prefix" => arg.as_bytes().to_owned(),
            "key-hex" | "prefix-hex"
                if arg.len().is_multiple_of(2) && arg.bytes().all(|c| c.is_ascii_hexdigit()) =>
            {
                (0..arg.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&arg[i..i + 2], 16).ok())
                    .collect::<Option<_>>()?
            }
            _ => return None,
        };
        match kind {
            "key" | "key-hex" => Some(Self::Exact(bytes)),
            _ if bytes.is_empty() => None,
            _ => Some(Self::Prefix(bytes)),
        }
    }
}

struct Grant {
    databases: Vec<RangeInclusive<u16>>,
    actions: Rights,
    scope: Scope,
}

impl Grant {
    fn parse(dbs: &str, actions: &str, scope: &str) -> Option<Self> {
        let databases = if dbs == "*" {
            vec![0..=u16::MAX]
        } else {
            let mut ranges = Vec::new();
            for range in dbs.split(',') {
                let (first, last) = range.split_once('-').unwrap_or((range, range));
                if ![first, last]
                    .iter()
                    .all(|s| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()))
                {
                    return None;
                }
                let (first, last) = (first.parse().ok()?, last.parse().ok()?);
                if first > last || ranges.len() >= 128 {
                    return None;
                }
                ranges.push(first..=last);
            }
            ranges
        };
        let mut rights = Rights::default();
        for name in actions.split(',') {
            let action = Action::ALL
                .into_iter()
                .find(|action| action.name() == name)?;
            if rights.contains(action) {
                return None;
            }
            rights.add(action);
        }
        let scope = Scope::parse(scope)?;
        if rights.contains(Action::Select) && !matches!(scope, Scope::All) {
            return None;
        }
        Some(Self {
            databases,
            actions: rights,
            scope,
        })
    }

    fn in_database(&self, db: u16) -> bool {
        self.databases.iter().any(|r| r.contains(&db))
    }
}

/// An immutable table of native grants. Evaluation does not read or mutate stored data.
#[derive(Default)]
pub struct Policy {
    users: HashMap<Bytes, Vec<Grant>>,
}

impl Policy {
    pub fn parse(source: &[u8]) -> io::Result<Self> {
        let invalid = |line| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid native access policy at line {line}"),
            )
        };
        if source.len() > MAX_FILE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "native access file exceeds 1 MiB",
            ));
        }
        let text = std::str::from_utf8(source).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "native access file must be UTF-8",
            )
        })?;
        let mut lines = text
            .lines()
            .enumerate()
            .map(|(n, line)| (n + 1, line.trim()))
            .filter(|(_, line)| !line.is_empty() && !line.starts_with('#'));
        if lines
            .next()
            .is_none_or(|(_, header)| header != "rivet-access 1")
        {
            return Err(invalid(1));
        }
        let mut policy = Policy::default();
        for (n, line) in lines {
            let mut words = line.split_ascii_whitespace();
            let (Some("grant"), Some(user), Some(dbs), Some(actions), Some(scope), None) = (
                words.next(),
                words.next(),
                words.next(),
                words.next(),
                words.next(),
                words.next(),
            ) else {
                return Err(invalid(n));
            };
            if user.len() > 512 || user.bytes().any(|b| !b.is_ascii_graphic() || b == b'/') {
                return Err(invalid(n));
            }
            let grant = Grant::parse(dbs, actions, scope).ok_or_else(|| invalid(n))?;
            let grants = policy
                .users
                .entry(Bytes::copy_from_slice(user.as_bytes()))
                .or_default();
            if grants.len() >= 256 {
                return Err(invalid(n));
            }
            grants.push(grant);
        }
        Ok(policy)
    }

    pub fn check(
        &self,
        user: &[u8],
        from: usize,
        database: usize,
        items: &[Item],
    ) -> Result<(), Failure> {
        let denied = || Failure::global(Fault::Denied);
        let database_id = u16::try_from(database).map_err(|_| denied())?;
        let grants = self.users.get(user).ok_or_else(denied)?;
        if !grants.iter().any(|g| g.in_database(database_id)) {
            return Err(denied());
        }
        check_items(from, database, items, |action, key| {
            grants.iter().any(|g| {
                g.actions.contains(action)
                    && g.in_database(database_id)
                    && key.is_none_or(|k| g.scope.matches(k))
            })
        })
    }
}

fn contents(path: &Path) -> io::Result<Vec<u8>> {
    if !std::fs::metadata(path)?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "native access path must be a regular file",
        ));
    }
    let mut source = Vec::new();
    File::open(path)?
        .take(MAX_FILE as u64 + 1)
        .read_to_end(&mut source)?;
    if source.len() > MAX_FILE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "native access file exceeds 1 MiB",
        ));
    }
    Ok(source)
}

/// A reloadable policy shared by workers. After a failed reload, every request is denied
/// until a valid replacement has been read. Clones share one watcher.
#[derive(Clone)]
pub struct AccessFile(Arc<RwLock<Policy>>);

impl AccessFile {
    pub fn load(path: &Path) -> io::Result<Self> {
        let path = path.to_owned();
        let source = contents(&path)?;
        let current = Arc::new(RwLock::new(Policy::parse(&source)?));
        let state = Arc::downgrade(&current);
        thread::Builder::new()
            .name("native-access".into())
            .spawn(move || {
                let mut previous = Some(source);
                loop {
                    thread::sleep(Duration::from_millis(250));
                    let Some(state) = state.upgrade() else { return };
                    let next = contents(&path);
                    if previous.as_deref() == next.as_ref().ok().map(Vec::as_slice) {
                        continue;
                    }
                    let policy = match next {
                        Ok(raw) => {
                            let result = Policy::parse(&raw);
                            previous = Some(raw);
                            result
                        }
                        Err(e) => {
                            previous = None;
                            Err(e)
                        }
                    };
                    *state.write() = policy.unwrap_or_else(|e| {
                        eprintln!(
                            "native access policy unavailable at {}: {e}",
                            path.display()
                        );
                        Policy::default()
                    });
                }
            })?;
        Ok(Self(current))
    }

    pub fn check(
        &self,
        user: &[u8],
        from: usize,
        database: usize,
        items: &[Item],
    ) -> Result<(), Failure> {
        self.0.read().check(user, from, database, items)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_grants_reject_the_entire_policy() {
        let valid = "rivet-access 1\ngrant guest 0 read key:ok\n";
        for line in [
            "grant guest 65536 read *",
            "grant guest 11-2 read *",
            "grant tenant/guest 1 read *",
            "grant guest 0 unknown *",
            "grant guest 0 read,read *",
            "grant guest 0 read prefix-hex:",
            "grant guest 0 read key-hex:+F",
            "grant guest 0 read key-hex:a",
            "grant guest 0 select key:x",
            "grant guest 0 read * ignored",
        ] {
            assert!(
                Policy::parse(format!("{valid}{line}").as_bytes()).is_err(),
                "{line}"
            );
        }
        assert!(Policy::parse(b"rivet-access 2\n").is_err());
        assert!(Policy::parse(&vec![b'x'; MAX_FILE + 1]).is_err());
    }

    #[test]
    fn grants_do_not_combine_key_database_or_action_across_rules() {
        let p = Policy::parse(b"rivet-access 1\ngrant app 65530-65535 select *\ngrant app 65535 read key-hex:\ngrant app 0 write key-hex:ff\n").unwrap();
        let read = Item::new("", Operation::Get);
        assert!(
            p.check(b"app", 0, 65535, std::slice::from_ref(&read))
                .is_ok()
        );
        assert!(p.check(b"app", 65534, 65534, &[read]).is_err());
        assert!(p.check(b"app", 65529, 65529, &[]).is_err());
        let write = Item::new(Bytes::from_static(b"\xff"), Operation::Put(Bytes::new()));
        assert!(p.check(b"app", 0, 0, std::slice::from_ref(&write)).is_ok());
        assert_eq!(
            p.check(b"app", 0, 0, &[write.at(0)]),
            Err(Failure {
                index: 0,
                fault: Fault::Denied
            })
        );
        assert_eq!(
            p.check(b"other", 0, 0, &[]),
            Err(Failure::global(Fault::Denied))
        );
    }
}
