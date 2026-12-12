use super::{Registry, rules::User};
use bytes::Bytes;
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Write},
    path::Path,
    sync::Arc,
};

pub(super) fn join(items: &[Bytes]) -> Bytes {
    let mut out = Vec::new();
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(b' ');
        }
        if !item.is_empty()
            && item
                .iter()
                .all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b'\'' | b'\\'))
        {
            out.extend_from_slice(item);
            continue;
        }
        out.push(b'"');
        for b in item {
            if b.is_ascii_graphic() && !matches!(b, b'"' | b'\\') {
                out.push(*b);
            } else {
                out.extend_from_slice(format!("\\x{b:02x}").as_bytes());
            }
        }
        out.push(b'"');
    }
    out.into()
}
fn split(line: &[u8]) -> Result<Vec<Bytes>, String> {
    let mut words = Vec::new();
    let mut pos = 0;
    while pos < line.len() {
        while pos < line.len() && line[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos == line.len() {
            break;
        }
        let mut word = Vec::new();
        let mut quote = None;
        while pos < line.len() {
            let b = line[pos];
            pos += 1;
            if let Some(q) = quote {
                if q == b {
                    quote = None;
                    continue;
                }
                if b == b'\\' {
                    let escape = *line.get(pos).ok_or("ERR Invalid ACL escape")?;
                    pos += 1;
                    if escape == b'x' {
                        let digits = line.get(pos..pos + 2).ok_or("ERR Invalid ACL hex escape")?;
                        pos += 2;
                        word.push(
                            u8::from_str_radix(
                                std::str::from_utf8(digits)
                                    .map_err(|_| "ERR Invalid ACL escape")?,
                                16,
                            )
                            .map_err(|_| "ERR Invalid ACL escape")?,
                        );
                    } else {
                        word.push(match escape {
                            b'n' => b'\n',
                            b'r' => b'\r',
                            b't' => b'\t',
                            other => other,
                        });
                    }
                } else {
                    word.push(b);
                }
            } else if b.is_ascii_whitespace() {
                break;
            } else if matches!(b, b'"' | b'\'') {
                quote = Some(b);
            } else {
                word.push(b);
            }
        }
        if quote.is_some() {
            return Err("ERR Unclosed ACL quote".into());
        }
        words.push(word.into());
    }
    Ok(words)
}
pub(super) fn line(name: &Bytes, user: &User) -> Bytes {
    let mut tokens = vec![
        Bytes::from_static(b"user"),
        name.clone(),
        Bytes::from_static(if user.on { b"on" } else { b"off" }),
    ];
    if user.nopass {
        tokens.push(Bytes::from_static(b"nopass"));
    }
    if user.skip_sanitize {
        tokens.push(Bytes::from_static(b"skip-sanitize-payload"));
    }
    tokens.extend(user.passwords.iter().map(|h| format!("#{h}").into()));
    tokens.extend(user.main.key_rules());
    tokens.extend(user.main.channel_rules());
    tokens.extend(
        user.main
            .commands()
            .split(' ')
            .map(|v| Bytes::copy_from_slice(v.as_bytes())),
    );
    for s in &user.selectors {
        tokens.push(Bytes::from_static(b"("));
        tokens.extend(s.key_rules());
        tokens.extend(s.channel_rules());
        tokens.extend(
            s.commands()
                .split(' ')
                .map(|v| Bytes::copy_from_slice(v.as_bytes())),
        );
        tokens.push(Bytes::from_static(b")"));
    }
    join(&tokens)
}
pub(super) fn load(path: &Path) -> Result<BTreeMap<Bytes, Arc<User>>, String> {
    let data = fs::read(path).map_err(|e| format!("ERR ACL file: {e}"))?;
    if data.len() > 16 * 1024 * 1024 {
        return Err("ERR ACL file too large".into());
    }
    let mut users = BTreeMap::new();
    for line in data.split(|b| *b == b'\n') {
        let line = line.trim_ascii();
        if line.is_empty() || line.starts_with(b"#") {
            continue;
        }
        let words = split(line)?;
        let [keyword, name, rules @ ..] = words.as_slice() else {
            return Err("ERR Invalid ACL file entry".into());
        };
        if !keyword.eq_ignore_ascii_case(b"user")
            || !Registry::valid_name(name)
            || users.contains_key(name)
        {
            return Err("ERR Invalid or duplicate user in ACL file".into());
        }
        let mut user = User::default();
        user.apply(rules)?;
        users.insert(name.clone(), Arc::new(user));
    }
    if !users.contains_key(b"default".as_slice()) {
        return Err("ERR ACL file must define default".into());
    }
    Ok(users)
}
pub(super) fn save(path: &Path, users: &BTreeMap<Bytes, Arc<User>>) -> io::Result<()> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    for (name, user) in users {
        temp.write_all(&line(name, user))?;
        temp.write_all(b"\n")?;
    }
    temp.as_file().sync_all()?;
    temp.persist(path).map_err(|e| e.error)?;
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    Ok(())
}
