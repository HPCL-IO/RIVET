use crate::{
    command,
    database::{Database, Scan},
    error::{Error, Result, invalid},
    record::{self, Content, Record, read},
    reply::{Command, bytes_repr},
    search,
    stream::copy_stream,
    token::staging_key,
};
use bytes::Bytes;
use std::collections::BTreeSet;

const HASH_CHUNK: usize = 512;
const COLLECTION_CHUNK: usize = 1024;

const MODULE_QUERIES: [(&[u8], &str); 6] = [
    (record::COUNT_MIN, "CMS.QUERY"),
    (record::BLOOM, "BF.EXISTS"),
    (record::CUCKOO, "CF.EXISTS"),
    (record::TOP_K, "TOPK.QUERY"),
    (record::DIGEST, "TDIGEST.RANK"),
    (record::VECTOR_SET, "VGETATTR"),
];

#[derive(Default)]
struct Capabilities {
    modules: BTreeSet<Bytes>,
    series: bool,
    json: bool,
    field_expiration: bool,
}

fn server_error(outcome: Result<crate::reply::Reply>) -> Result<Option<String>> {
    match outcome {
        Ok(_) => Ok(None),
        Err(Error::Server(message)) => Ok(Some(message)),
        Err(error) => Err(error),
    }
}

impl Capabilities {
    async fn check(&mut self, target: &mut Database, record: &Record) -> Result<()> {
        let kind = &record.kind;
        if let Some((_, query)) = MODULE_QUERIES
            .iter()
            .find(|(name, _)| kind.as_ref() == *name)
            && !self.modules.contains(kind)
        {
            let probe = staging_key()?;
            let outcome = target.call(command![*query, probe, "1"]).await;
            if let Some(message) = server_error(outcome)? {
                let lowered = message.to_lowercase();
                if !["key does not exist", "not found"]
                    .iter()
                    .any(|reason| lowered.contains(reason))
                {
                    return Err(invalid(format!(
                        "destination requires {} support",
                        String::from_utf8_lossy(kind)
                    )));
                }
            }
            self.modules.insert(kind.clone());
        }
        if kind.as_ref() == record::SERIES && !self.series {
            let mut filter = b"migration=".to_vec();
            filter.extend(staging_key()?);
            if server_error(target.call(command!["TS.QUERYINDEX", filter]).await)?.is_some() {
                return Err(invalid("destination requires time-series support"));
            }
            self.series = true;
        }
        if kind.as_ref() == record::JSON && !self.json {
            if server_error(target.call(command!["JSON.GET", staging_key()?]).await)?.is_some() {
                return Err(invalid("destination requires JSON support"));
            }
            self.json = true;
        }
        if let Content::Hash { deadlines, .. } = &record.content
            && kind.as_ref() == record::HASH
            && !deadlines.is_empty()
            && !self.field_expiration
        {
            let probe = staging_key()?;
            let outcome = target
                .call(command!["HPEXPIRETIME", probe, "FIELDS", 1i64, "probe"])
                .await;
            if server_error(outcome)?.is_some() {
                return Err(invalid(
                    "destination requires hash field expiration support",
                ));
            }
            self.field_expiration = true;
        }
        Ok(())
    }
}

fn restore_commands(record: &Record, key: &[u8], payload: Option<Bytes>) -> Result<Vec<Command>> {
    let mut commands = Vec::new();
    let kind = record.kind.as_ref();
    match &record.content {
        _ if record::DUMPED_KINDS.contains(&kind) => {
            let payload = payload
                .ok_or_else(|| invalid(format!("source changed for {}", bytes_repr(key))))?;
            commands.push(command!["RESTORE", key, 0i64, payload]);
        }
        Content::Raw(value) if kind == record::STRING => {
            let mut frame = command!["SET", key];
            frame.push(value.to_argument()?);
            commands.push(frame);
        }
        Content::Json(text) => commands.push(command!["JSON.SET", key, "$", text]),
        Content::Hash { entries, deadlines } => {
            let items: Vec<_> = entries.iter().collect();
            for chunk in items.chunks(HASH_CHUNK) {
                let mut frame = command!["HSET", key];
                for (field, value) in chunk {
                    frame.push(field.to_argument()?);
                    frame.push(value.to_argument()?);
                }
                commands.push(frame);
            }
            for (field, deadline) in deadlines.iter() {
                let mut frame = command!["HPEXPIREAT", key];
                frame.push(deadline.to_argument()?);
                frame.extend([b"FIELDS".to_vec(), b"1".to_vec()]);
                frame.push(field.to_argument()?);
                commands.push(frame);
            }
        }
        Content::Set(members) => {
            let mut frame = command!["SADD", key];
            for member in members {
                frame.push(member.to_argument()?);
            }
            commands.push(frame);
        }
        Content::Raw(value) if kind == record::LIST => {
            let items = value.expect_list("LRANGE")?;
            for chunk in items.chunks(COLLECTION_CHUNK) {
                let mut frame = command!["RPUSH", key];
                for item in chunk {
                    frame.push(item.to_argument()?);
                }
                commands.push(frame);
            }
        }
        Content::Sorted(pairs) => {
            for chunk in pairs.chunks(COLLECTION_CHUNK) {
                let mut frame = command!["ZADD", key];
                for (member, score) in chunk {
                    frame.push(crate::reply::Arg::to_arg(&score.0));
                    frame.push(member.to_argument()?);
                }
                commands.push(frame);
            }
        }
        _ => {}
    }
    if record.expires >= 0 {
        commands.push(command!["PEXPIREAT", key, record.expires]);
    }
    Ok(commands)
}

async fn copy_key(
    source: &mut Database,
    target: &mut Database,
    key: &[u8],
    record: &Record,
) -> Result<u64> {
    if let Some(existing) = read(target, key).await? {
        if existing != *record {
            return Err(invalid(format!(
                "destination changed for {}",
                bytes_repr(key)
            )));
        }
        return Ok(0);
    }
    let payload = if record::DUMPED_KINDS.contains(&record.kind.as_ref()) {
        source.call(command!["DUMP", key]).await?.data().cloned()
    } else {
        None
    };
    let commands = restore_commands(record, key, payload)?;
    target.execute(commands).await?;
    Ok(1)
}

async fn verify(left: &mut Database, right: &mut Database) -> Result<()> {
    let mut scan = Scan::default();
    while let Some(keys) = scan.page(left).await? {
        for key in keys {
            let first = read(left, &key).await? != read(right, &key).await?;
            if first && read(left, &key).await? != read(right, &key).await? {
                return Err(invalid(format!(
                    "verification failed for {}",
                    bytes_repr(&key)
                )));
            }
        }
    }
    Ok(())
}

pub async fn copy(
    source: &mut Database,
    target: &mut Database,
    include_indexes: bool,
) -> Result<u64> {
    let indexes = if include_indexes {
        search::plan(source, target).await?
    } else {
        Vec::new()
    };
    let mut count = 0;
    let mut capabilities = Capabilities::default();
    let mut scan = Scan::default();
    while let Some(keys) = scan.page(source).await? {
        for key in keys {
            if let Some(record) = read(source, &key).await? {
                capabilities.check(target, &record).await?;
            }
        }
    }
    let mut scan = Scan::default();
    while let Some(keys) = scan.page(target).await? {
        for key in keys {
            if let Some(current) = read(target, &key).await?
                && Some(current) != read(source, &key).await?
            {
                return Err(invalid(format!(
                    "destination has a conflicting key {}",
                    bytes_repr(&key)
                )));
            }
        }
    }
    let mut scan = Scan::default();
    while let Some(keys) = scan.page(source).await? {
        for key in keys {
            let Some(record) = read(source, &key).await? else {
                continue;
            };
            if record.kind.as_ref() == record::STREAM {
                count += copy_stream(target, &key, &record).await?;
                continue;
            }
            target.watch(&[&key]).await?;
            let outcome = copy_key(source, target, &key, &record).await;
            let released = target.release().await;
            count += outcome?;
            released?;
        }
    }
    verify(source, target).await?;
    verify(target, source).await?;
    search::apply(target, &indexes).await?;
    Ok(count)
}
