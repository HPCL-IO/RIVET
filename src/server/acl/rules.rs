use super::{
    keys::{Access, Targets},
    metadata,
};
use crate::kernel::access::{Action, Rights};
use crate::server::db::glob;
use bytes::Bytes;
use ring::digest::{SHA256, digest};
use std::collections::BTreeSet;

pub(super) fn hash(value: &[u8]) -> String {
    digest(&SHA256, value)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[derive(Default, Clone, PartialEq)]
pub(super) struct Selector {
    pub native: Rights,
    pub commands: Vec<(bool, String)>,
    pub keys: Vec<(Access, Bytes)>,
    pub channels: Vec<Bytes>,
}
impl Selector {
    pub(super) fn has_native_grant(&self) -> bool {
        let read = self.keys.iter().any(|(mode, _)| *mode != Access::Write);
        let write = self.keys.iter().any(|(mode, _)| *mode != Access::Read);
        self.native.contains(Action::Select)
            || read && (self.native.contains(Action::Read) || self.native.contains(Action::Dot))
            || write
                && (self.native.contains(Action::Write) || self.native.contains(Action::Delete))
            || read && write && self.native.contains(Action::Add)
    }
    fn project_native(&mut self) {
        let mut rights = Rights::default();
        for action in Action::ALL {
            let command = match action {
                Action::Read | Action::Dot => "get",
                Action::Write => "set",
                Action::Delete => "del",
                Action::Add => "incrby",
                Action::Select => "select",
            };
            if self.allows(command) {
                rights.add(action);
            }
        }
        self.native = rights;
    }
    fn rule(&mut self, r: &Bytes) -> Result<(), String> {
        let lower = r.to_ascii_lowercase();
        match lower.as_slice() {
            b"allkeys" => {
                self.keys = vec![(Access::Both, Bytes::from_static(b"*"))];
            }
            b"resetkeys" => self.keys.clear(),
            b"allchannels" => self.channels = vec![Bytes::from_static(b"*")],
            b"resetchannels" => self.channels.clear(),
            b"allcommands" | b"nocommands" => {
                self.commands = vec![(lower == b"allcommands", "@all".into())];
            }
            [b'+' | b'-', name @ ..] => {
                let name = std::str::from_utf8(name).map_err(|_| "ERR Invalid ACL command")?;
                if let Some(cat) = name.strip_prefix('@') {
                    if cat != "all"
                        && !metadata::NAMES
                            .iter()
                            .any(|command| metadata::categories(command).contains(&cat))
                    {
                        return Err("ERR Unknown ACL category".into());
                    }
                } else if !super::known(name) {
                    return Err("ERR Unknown ACL command or subcommand".into());
                }
                let name = if name == "slaveof" { "replicaof" } else { name };
                let allow = r[0] == b'+';
                if name == "@all" {
                    self.commands.clear();
                }
                self.commands.retain(|(_, n)| n != name);
                self.commands.push((allow, name.into()));
            }
            [b'~', ..] | [b'%', b'r' | b'w', b'~', ..] | [b'%', b'r', b'w', b'~', ..] => {
                let pos = lower.iter().position(|b| *b == b'~').unwrap();
                let access = match &lower[..pos] {
                    b"%r" => Access::Read,
                    b"%w" => Access::Write,
                    _ => Access::Both,
                };
                let pat = r.slice(pos + 1..);
                if self
                    .keys
                    .iter()
                    .any(|(a, p)| *a == Access::Both && p.as_ref() == b"*")
                    && pat.as_ref() != b"*"
                {
                    return Err("ERR resetkeys before adding a pattern to allkeys".into());
                }
                if let Some((a, _)) = self.keys.iter_mut().find(|(_, p)| *p == pat) {
                    if *a != access {
                        *a = Access::Both;
                    }
                } else {
                    self.keys.push((access, pat));
                }
            }
            [b'&', ..] => {
                let pat = r.slice(1..);
                if self.channels.iter().any(|p| p.as_ref() == b"*") && pat.as_ref() != b"*" {
                    return Err("ERR resetchannels before adding a channel to allchannels".into());
                }
                if !self.channels.contains(&pat) {
                    self.channels.push(pat);
                }
            }
            _ => return Err("ERR Unknown ACL rule".into()),
        }
        Ok(())
    }
    pub fn commands(&self) -> String {
        let mut text = if self.commands.first().is_some_and(|(_, c)| c == "@all") {
            String::new()
        } else {
            "-@all".into()
        };
        for (allow, cmd) in &self.commands {
            if !text.is_empty() {
                text.push(' ');
            }
            text.push(if *allow { '+' } else { '-' });
            text.push_str(cmd);
        }
        text
    }
    pub fn key_rules(&self) -> Vec<Bytes> {
        self.keys
            .iter()
            .map(|(m, p)| {
                let prefix = match m {
                    Access::Read => b"%R~".as_slice(),
                    Access::Write => b"%W~",
                    Access::Both => b"~",
                };
                [prefix, p.as_ref()].concat().into()
            })
            .collect()
    }
    pub fn channel_rules(&self) -> Vec<Bytes> {
        self.channels
            .iter()
            .map(|p| [b"&".as_slice(), p.as_ref()].concat().into())
            .collect()
    }
    pub fn allows(&self, cmd: &str) -> bool {
        let category = metadata::categories(cmd);
        self.commands
            .iter()
            .rev()
            .find_map(|(allow, rule)| {
                let applies = rule == "@all"
                    || rule == cmd
                    || cmd.split_once('|').is_some_and(|(name, _)| name == rule)
                    || rule
                        .strip_prefix('@')
                        .is_some_and(|c| category.contains(&c));
                applies.then_some(*allow)
            })
            .unwrap_or(false)
    }
    pub(super) fn key(&self, key: &Bytes, mode: Access) -> bool {
        let mut read = false;
        let mut write = false;
        for (m, pattern) in &self.keys {
            if glob(pattern, key) {
                read |= *m != Access::Write;
                write |= *m != Access::Read;
            }
        }
        (mode == Access::Write || read) && (mode == Access::Read || write)
    }
    pub fn denied_key<'a>(&self, targets: &Targets<'a>) -> Option<Bytes> {
        if targets.all_read
            && !self
                .keys
                .iter()
                .any(|(m, p)| p.as_ref() == b"*" && *m != Access::Write)
            || targets.all_write
                && !self
                    .keys
                    .iter()
                    .any(|(m, p)| p.as_ref() == b"*" && *m != Access::Read)
        {
            return Some(Bytes::from_static(b"*"));
        }
        targets
            .keys
            .iter()
            .find(|(k, m)| !self.key(k, *m))
            .map(|(k, _)| (*k).clone())
    }
    pub fn channel(&self, channel: &[u8], pattern: bool) -> bool {
        self.channels.iter().any(|p| {
            p.as_ref() == b"*"
                || if pattern {
                    p.as_ref() == channel
                } else {
                    glob(p, channel)
                }
        })
    }
}

#[derive(Clone, Default, PartialEq)]
pub(super) struct User {
    pub on: bool,
    pub nopass: bool,
    pub skip_sanitize: bool,
    pub passwords: BTreeSet<String>,
    pub main: Selector,
    pub selectors: Vec<Selector>,
}
impl User {
    pub fn initial(password: Option<&Bytes>) -> Self {
        let mut user = Self {
            on: true,
            nopass: password.is_none(),
            ..Self::default()
        };
        if let Some(p) = password {
            user.passwords.insert(hash(p));
        }
        user.main.commands.push((true, "@all".into()));
        user.main
            .keys
            .push((Access::Both, Bytes::from_static(b"*")));
        user.main.channels.push(Bytes::from_static(b"*"));
        user.main.project_native();
        user
    }
    pub fn accepts(&self, password: &[u8]) -> bool {
        if !self.on {
            return false;
        }
        if self.nopass {
            return true;
        }
        let candidate = hash(password);
        self.passwords.iter().fold(false, |ok, h| {
            ok | (h
                .as_bytes()
                .iter()
                .zip(candidate.bytes())
                .fold(0u8, |diff, (a, b)| diff | (a ^ b))
                == 0)
        })
    }
    pub fn apply(&mut self, rules: &[Bytes]) -> Result<(), String> {
        let mut group = None;
        for raw in rules {
            let mut rules = raw.clone();
            if group.is_none() && rules.starts_with(b"(") {
                group = Some(Selector::default());
                rules = rules.slice(1..);
            }
            if let Some(s) = &mut group {
                let end = rules.ends_with(b")");
                if end {
                    rules = rules.slice(..rules.len() - 1);
                }
                for token in rules
                    .split(u8::is_ascii_whitespace)
                    .filter(|t| !t.is_empty())
                {
                    s.rule(&Bytes::copy_from_slice(token))?;
                }
                if end {
                    self.selectors.push(group.take().unwrap());
                }
                continue;
            }
            let low = rules.to_ascii_lowercase();
            match low.as_slice() {
                b"on" => self.on = true,
                b"off" => self.on = false,
                b"reset" => *self = Self::default(),
                b"nopass" => {
                    self.nopass = true;
                    self.passwords.clear();
                }
                b"resetpass" => {
                    self.nopass = false;
                    self.passwords.clear();
                }
                b"clearselectors" => self.selectors.clear(),
                b"sanitize-payload" => self.skip_sanitize = false,
                b"skip-sanitize-payload" => self.skip_sanitize = true,
                [b'>' | b'<' | b'#' | b'!', ..] => {
                    let password = if matches!(rules[0], b'>' | b'<') {
                        hash(&rules[1..])
                    } else if rules.len() == 65 && rules[1..].iter().all(u8::is_ascii_hexdigit) {
                        String::from_utf8(low[1..].to_vec()).unwrap()
                    } else {
                        return Err("ERR Invalid SHA-256 password hash".into());
                    };
                    if matches!(rules[0], b'>' | b'#') {
                        self.nopass = false;
                        self.passwords.insert(password);
                    } else if !self.passwords.remove(&password) {
                        return Err("ERR Password does not exist".into());
                    }
                }
                _ => self.main.rule(&rules)?,
            }
        }
        if group.is_some() {
            return Err("ERR Unmatched ACL selector".into());
        }
        self.main.project_native();
        for selector in &mut self.selectors {
            selector.project_native();
        }
        Ok(())
    }
}
