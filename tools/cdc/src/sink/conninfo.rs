use anyhow::{Result, anyhow, bail};

const KNOWN: &[&str] = &[
    "service",
    "user",
    "password",
    "passfile",
    "channel_binding",
    "connect_timeout",
    "dbname",
    "host",
    "hostaddr",
    "port",
    "client_encoding",
    "options",
    "application_name",
    "fallback_application_name",
    "keepalives",
    "keepalives_idle",
    "keepalives_interval",
    "keepalives_count",
    "tcp_user_timeout",
    "sslmode",
    "sslnegotiation",
    "sslcompression",
    "sslcert",
    "sslkey",
    "sslcertmode",
    "sslpassword",
    "sslrootcert",
    "sslcrl",
    "sslcrldir",
    "sslsni",
    "sslkeylogfile",
    "requirepeer",
    "require_auth",
    "min_protocol_version",
    "max_protocol_version",
    "ssl_min_protocol_version",
    "ssl_max_protocol_version",
    "gssencmode",
    "krbsrvname",
    "gsslib",
    "gssdelegation",
    "replication",
    "target_session_attrs",
    "load_balance_hosts",
    "scram_client_key",
    "scram_server_key",
    "oauth_issuer",
    "oauth_client_id",
    "oauth_client_secret",
    "oauth_scope",
];

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Conninfo {
    entries: Vec<(String, String)>,
}

impl Conninfo {
    pub fn parse(text: &str) -> Result<Self> {
        let mut info = Self::default();
        match text
            .strip_prefix("postgresql://")
            .or_else(|| text.strip_prefix("postgres://"))
        {
            Some(rest) => info.uri(rest)?,
            None => info.pairs(text)?,
        }
        Ok(info)
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_str())
    }

    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.entries.iter().map(|(name, _)| name.as_str())
    }

    pub fn set(&mut self, key: &str, value: impl Into<String>) -> Result<()> {
        if !KNOWN.contains(&key) {
            bail!("invalid connection option \"{key}\"");
        }
        let value = value.into();
        match self.entries.iter_mut().find(|(name, _)| name == key) {
            Some(entry) => entry.1 = value,
            None => self.entries.push((key.to_owned(), value)),
        }
        Ok(())
    }

    pub fn set_default(&mut self, key: &str, value: impl Into<String>) -> Result<()> {
        if self.get(key).is_none() {
            self.set(key, value)?;
        }
        Ok(())
    }

    pub fn render(&self, keys: &[&str]) -> String {
        let mut text = String::new();
        for (name, value) in &self.entries {
            let Some(name) = keys.iter().find(|key| *key == name) else {
                continue;
            };
            let name = if *name == "keepalives_count" {
                "keepalives_retries"
            } else {
                name
            };
            if !text.is_empty() {
                text.push(' ');
            }
            text.push_str(name);
            text.push_str("='");
            for character in value.chars() {
                if matches!(character, '\\' | '\'') {
                    text.push('\\');
                }
                text.push(character);
            }
            text.push('\'');
        }
        text
    }

    fn pairs(&mut self, text: &str) -> Result<()> {
        let mut characters = text.chars().peekable();
        loop {
            while characters.next_if(|c| c.is_whitespace()).is_some() {}
            if characters.peek().is_none() {
                return Ok(());
            }
            let mut keyword = String::new();
            while let Some(character) = characters.next_if(|c| !c.is_whitespace() && *c != '=') {
                keyword.push(character);
            }
            while characters.next_if(|c| c.is_whitespace()).is_some() {}
            if characters.next() != Some('=') {
                bail!("missing \"=\" after \"{keyword}\" in connection info string");
            }
            while characters.next_if(|c| c.is_whitespace()).is_some() {}
            let mut value = String::new();
            if characters.next_if_eq(&'\'').is_some() {
                loop {
                    match characters.next() {
                        Some('\'') => break,
                        Some('\\') => value.extend(characters.next()),
                        Some(character) => value.push(character),
                        None => bail!("unterminated quoted string in connection info string"),
                    }
                }
            } else {
                while let Some(character) = characters.next_if(|c| !c.is_whitespace()) {
                    if character == '\\' {
                        value.extend(characters.next());
                    } else {
                        value.push(character);
                    }
                }
            }
            self.set(&keyword, value)?;
        }
    }

    fn uri(&mut self, rest: &str) -> Result<()> {
        let mut cursor = rest;
        if let Some(position) = rest.find(['@', '/'])
            && rest.as_bytes()[position] == b'@'
        {
            let credentials = &rest[..position];
            let (user, password) = match credentials.split_once(':') {
                Some((user, password)) => (user, Some(password)),
                None => (credentials, None),
            };
            if !user.is_empty() {
                self.set("user", decode(user)?)?;
            }
            if let Some(password) = password
                && !password.is_empty()
            {
                self.set("password", decode(password)?)?;
            }
            cursor = &rest[position + 1..];
        }
        let mut hosts = Vec::new();
        let mut ports = Vec::new();
        loop {
            let host;
            if let Some(inner) = cursor.strip_prefix('[') {
                let close = inner.find(']').ok_or_else(|| {
                    anyhow!("end of string reached when looking for matching \"]\" in IPv6 host address in URI")
                })?;
                host = &inner[..close];
                if host.is_empty() {
                    bail!("IPv6 host address may not be empty in URI");
                }
                cursor = &inner[close + 1..];
                if let Some(character) = cursor.chars().next()
                    && !matches!(character, ':' | '/' | '?' | ',')
                {
                    bail!("unexpected character \"{character}\" in URI (expected \":\" or \"/\")");
                }
            } else {
                let end = cursor.find([':', '/', '?', ',']).unwrap_or(cursor.len());
                host = &cursor[..end];
                cursor = &cursor[end..];
            }
            let mut port = "";
            if let Some(after) = cursor.strip_prefix(':') {
                let end = after.find(['/', '?', ',']).unwrap_or(after.len());
                port = &after[..end];
                cursor = &after[end..];
            }
            hosts.push(decode(host)?);
            ports.push(decode(port)?);
            match cursor.strip_prefix(',') {
                Some(after) => cursor = after,
                None => break,
            }
        }
        let hosts = hosts.join(",");
        let ports = ports.join(",");
        if !hosts.is_empty() {
            self.set("host", hosts)?;
        }
        if !ports.is_empty() {
            self.set("port", ports)?;
        }
        if let Some(after) = cursor.strip_prefix('/') {
            let end = after.find('?').unwrap_or(after.len());
            if end > 0 {
                self.set("dbname", decode(&after[..end])?)?;
            }
            cursor = &after[end..];
        }
        if let Some(parameters) = cursor.strip_prefix('?') {
            for parameter in parameters.split('&') {
                let (keyword, value) = parameter.split_once('=').ok_or_else(|| {
                    anyhow!(
                        "missing key/value separator \"=\" in URI query parameter: \"{parameter}\""
                    )
                })?;
                if value.contains('=') {
                    bail!(
                        "extra key/value separator \"=\" in URI query parameter: \"{parameter}\""
                    );
                }
                let (keyword, value) = (decode(keyword)?, decode(value)?);
                if keyword == "ssl" && value == "true" {
                    self.set("sslmode", "require")?;
                } else if KNOWN.contains(&keyword.as_str()) {
                    self.set(&keyword, value)?;
                } else {
                    bail!("invalid URI query parameter: \"{keyword}\"");
                }
            }
        } else if !cursor.is_empty() {
            bail!("unexpected text \"{cursor}\" in URI");
        }
        Ok(())
    }
}

fn decode(text: &str) -> Result<String> {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let digits = bytes
                .get(index + 1..index + 3)
                .and_then(|pair| std::str::from_utf8(pair).ok())
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| anyhow!("invalid percent-encoded token: \"{text}\""))?;
            if digits == 0 {
                bail!("forbidden value %00 in percent-encoded value: \"{text}\"");
            }
            decoded.push(digits);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded)
        .map_err(|_| anyhow!("percent-encoded value is not UTF-8: \"{text}\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries(text: &str) -> Vec<(String, String)> {
        Conninfo::parse(text).unwrap().entries
    }

    fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn parses_uris_like_libpq() {
        assert_eq!(
            entries("postgresql://postgres@127.0.0.1:5433/postgres"),
            pairs(&[
                ("user", "postgres"),
                ("host", "127.0.0.1"),
                ("port", "5433"),
                ("dbname", "postgres")
            ])
        );
        assert_eq!(
            entries(
                "postgres://u%40x:p%3Aw@[::1]:5432,h2/db?sslmode=verify-full&ssl=true&application_name=a%20b"
            ),
            pairs(&[
                ("user", "u@x"),
                ("password", "p:w"),
                ("host", "::1,h2"),
                ("port", "5432,"),
                ("dbname", "db"),
                ("sslmode", "require"),
                ("application_name", "a b")
            ])
        );
        assert_eq!(
            entries("postgresql:///db?host=%2Fvar%2Frun%2Fpostgresql"),
            pairs(&[("dbname", "db"), ("host", "/var/run/postgresql")])
        );
        assert!(Conninfo::parse("postgresql://h/db?unknown=1").is_err());
        assert!(Conninfo::parse("postgresql://h/db?sslmode").is_err());
        assert!(Conninfo::parse("postgresql://h/%00").is_err());
        assert!(Conninfo::parse("postgresql://[::1/db").is_err());
    }

    #[test]
    fn parses_keyword_values_like_libpq() {
        assert_eq!(
            entries(
                " host = localhost  password='it\\'s a \\\\ secret' dbname=d\\ b user=a user=b"
            ),
            pairs(&[
                ("host", "localhost"),
                ("password", "it's a \\ secret"),
                ("dbname", "d b"),
                ("user", "b")
            ])
        );
        assert!(Conninfo::parse("host").is_err());
        assert!(Conninfo::parse("host='open").is_err());
        assert!(Conninfo::parse("bogus=1").is_err());
    }

    #[test]
    fn renders_selected_keys_for_tokio_postgres() {
        let info =
            Conninfo::parse("host=h password='a\\'b\\\\c' sslmode=require keepalives_count=3")
                .unwrap();
        let text = info.render(&["host", "password", "keepalives_count"]);
        assert_eq!(text, r"host='h' password='a\'b\\c' keepalives_retries='3'");
        let config: tokio_postgres::Config = text.parse().unwrap();
        assert_eq!(config.get_password(), Some(&b"a'b\\c"[..]));
    }
}
