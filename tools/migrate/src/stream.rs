use crate::{
    command,
    database::Database,
    error::{Error, Result, invalid},
    record::{Content, Record, read},
    reply::{Command, Properties, Reply, bytes_repr},
};
use std::collections::{BTreeMap, BTreeSet};

const STAGE_LIFETIME_MS: i64 = 24 * 60 * 60 * 1000;
const BATCH: usize = 256;

#[derive(Clone, Debug, PartialEq)]
pub struct Delivery {
    pub owner: Reply,
    pub time: Reply,
    pub count: Reply,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Group {
    pub cursor: Reply,
    pub entries_read: Reply,
    pub consumers: BTreeSet<Reply>,
    pub pending: BTreeMap<Reply, Delivery>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StreamState {
    pub last_id: Reply,
    pub entries_added: Reply,
    pub max_deleted_id: Reply,
    pub entries: BTreeMap<Reply, Reply>,
    pub groups: BTreeMap<Reply, Group>,
}

fn pairs_to_map(items: &[Reply], context: &str) -> Result<BTreeMap<Reply, Reply>> {
    items
        .iter()
        .map(|item| match item.expect_list(context)? {
            [name, value] => Ok((name.clone(), value.clone())),
            _ => Err(invalid(format!(
                "{context}: dictionary update sequence element has the wrong length"
            ))),
        })
        .collect()
}

impl StreamState {
    pub fn from_info(value: &Reply) -> Result<Self> {
        let info = Properties::from_reply(value, "XINFO STREAM")?;
        if info.get(b"iids-tracked").is_some_and(Reply::is_truthy) {
            return Err(invalid("stream contains producer deduplication records"));
        }
        let mut groups = BTreeMap::new();
        for group in info.require(b"groups")?.expect_list("XINFO groups")? {
            let group = Properties::from_reply(group, "XINFO group")?;
            if group.get(b"nacked-count").is_some_and(Reply::is_truthy) {
                return Err(invalid("stream contains unowned pending messages"));
            }
            let consumers = group
                .require(b"consumers")?
                .expect_list("XINFO consumers")?
                .iter()
                .map(|consumer| {
                    Properties::from_reply(consumer, "XINFO consumer")?
                        .require(b"name")
                        .cloned()
                })
                .collect::<Result<_>>()?;
            let pending = group
                .require(b"pending")?
                .expect_list("XINFO pending")?
                .iter()
                .map(|entry| match entry.expect_list("XINFO pending")? {
                    [id, owner, time, count] => Ok((
                        id.clone(),
                        Delivery {
                            owner: owner.clone(),
                            time: time.clone(),
                            count: count.clone(),
                        },
                    )),
                    _ => Err(invalid("XINFO pending entry has an unexpected length")),
                })
                .collect::<Result<_>>()?;
            groups.insert(
                group.require(b"name")?.clone(),
                Group {
                    cursor: group.require(b"last-delivered-id")?.clone(),
                    entries_read: group.require(b"entries-read")?.clone(),
                    consumers,
                    pending,
                },
            );
        }
        Ok(Self {
            last_id: info.require(b"last-generated-id")?.clone(),
            entries_added: info.require(b"entries-added")?.clone(),
            max_deleted_id: info.require(b"max-deleted-entry-id")?.clone(),
            entries: pairs_to_map(
                info.require(b"entries")?.expect_list("XINFO entries")?,
                "XINFO entries",
            )?,
            groups,
        })
    }
}

fn id_order(id: &Reply) -> Result<Vec<u64>> {
    let raw = id.expect_data("stream ID")?;
    raw.split(|byte| *byte == b'-')
        .map(|part| {
            crate::reply::python_int(part)
                .and_then(|number| u64::try_from(number).ok())
                .ok_or_else(|| {
                    invalid(format!(
                        "invalid literal for int() with base 10: {}",
                        bytes_repr(part)
                    ))
                })
        })
        .collect()
}

fn argument(reply: &Reply) -> Result<Vec<u8>> {
    reply.to_argument()
}

pub fn stream_commands(key: &[u8], state: &StreamState, marker: &[u8]) -> Result<Vec<Command>> {
    let mut commands = vec![
        command!["XGROUP", "CREATE", key, marker, "0", "MKSTREAM"],
        command!["XGROUP", "DESTROY", key, marker],
    ];
    let pending: BTreeSet<&Reply> = state
        .groups
        .values()
        .flat_map(|group| group.pending.keys())
        .collect();
    let phantoms: BTreeSet<&Reply> = pending
        .into_iter()
        .filter(|id| !state.entries.contains_key(*id))
        .collect();
    let mut ordered = Vec::with_capacity(state.entries.len() + phantoms.len());
    for id in state.entries.keys().chain(phantoms.iter().copied()) {
        ordered.push((id_order(id)?, id));
    }
    ordered.sort();
    let placeholder = Reply::List(vec![
        Reply::Data(bytes::Bytes::from_static(b"_")),
        Reply::Data(bytes::Bytes::from_static(b"_")),
    ]);
    for (_, id) in &ordered {
        let fields = state.entries.get(*id).unwrap_or(&placeholder);
        let mut frame = command!["XADD", key];
        frame.push(argument(id)?);
        for field in fields.expect_list("stream entry")? {
            frame.push(argument(field)?);
        }
        commands.push(frame);
    }
    for (name, group) in &state.groups {
        let mut create = command!["XGROUP", "CREATE", key];
        create.push(argument(name)?);
        create.push(argument(&group.cursor)?);
        if !matches!(group.entries_read, Reply::Nil) {
            create.push(b"ENTRIESREAD".to_vec());
            create.push(argument(&group.entries_read)?);
        }
        commands.push(create);
        for consumer in &group.consumers {
            let mut frame = command!["XGROUP", "CREATECONSUMER", key];
            frame.push(argument(name)?);
            frame.push(argument(consumer)?);
            commands.push(frame);
        }
        for (id, delivery) in &group.pending {
            let mut frame = command!["XCLAIM", key];
            frame.push(argument(name)?);
            frame.push(argument(&delivery.owner)?);
            frame.push(b"0".to_vec());
            frame.push(argument(id)?);
            frame.push(b"TIME".to_vec());
            frame.push(argument(&delivery.time)?);
            frame.push(b"RETRYCOUNT".to_vec());
            frame.push(argument(&delivery.count)?);
            frame.push(b"FORCE".to_vec());
            frame.push(b"JUSTID".to_vec());
            commands.push(frame);
        }
    }
    if !phantoms.is_empty() {
        let mut first: Option<(Vec<u64>, &Reply)> = None;
        for id in state.entries.keys() {
            let order = id_order(id)?;
            if first.as_ref().is_none_or(|(known, _)| order < *known) {
                first = Some((order, id));
            }
        }
        match first {
            None => commands.push(command!["XTRIM", key, "MAXLEN", 0i64]),
            Some((first_order, first_id)) => {
                let mut trim = command!["XTRIM", key, "MINID"];
                trim.push(argument(first_id)?);
                commands.push(trim);
                for id in &phantoms {
                    if id_order(id)? >= first_order {
                        let mut delete = command!["XDEL", key];
                        delete.push(argument(id)?);
                        commands.push(delete);
                    }
                }
            }
        }
    }
    let mut finish = command!["XSETID", key];
    finish.push(argument(&state.last_id)?);
    finish.push(b"ENTRIESADDED".to_vec());
    finish.push(argument(&state.entries_added)?);
    finish.push(b"MAXDELETEDID".to_vec());
    finish.push(argument(&state.max_deleted_id)?);
    commands.push(finish);
    Ok(commands)
}

fn changed(key: &[u8]) -> Error {
    invalid(format!("destination changed for {}", bytes_repr(key)))
}

async fn open_stage(
    target: &mut Database,
    key: &[u8],
    stage: &[u8],
    record: &Record,
    state: &StreamState,
) -> Result<Option<Vec<Command>>> {
    let current = read(target, key).await?;
    if current.as_ref() == Some(record) {
        return Ok(None);
    }
    if current.is_some() || target.call(command!["EXISTS", stage]).await?.is_truthy() {
        return Err(changed(key));
    }
    let marker = crate::token::random_bytes::<16>()?;
    let mut commands = stream_commands(stage, state, &marker)?.into_iter();
    let first = commands
        .next()
        .ok_or_else(|| invalid("empty stream recreation plan"))?;
    target
        .execute(vec![first, command!["PEXPIRE", stage, STAGE_LIFETIME_MS]])
        .await?;
    Ok(Some(commands.collect()))
}

async fn publish_stage(
    target: &mut Database,
    key: &[u8],
    stage: &[u8],
    record: &Record,
) -> Result<u64> {
    let current = read(target, key).await?;
    if current.as_ref() == Some(record) {
        return Ok(0);
    }
    let staged = read(target, stage).await?;
    let Some(staged) = staged.filter(|_| current.is_none()) else {
        return Err(changed(key));
    };
    if staged.content != record.content {
        return Err(invalid(format!(
            "stream recreation failed for {}",
            bytes_repr(key)
        )));
    }
    let lifetime = if record.expires < 0 {
        command!["PERSIST", key]
    } else {
        command!["PEXPIREAT", key, record.expires]
    };
    target
        .execute(vec![command!["RENAME", stage, key], lifetime])
        .await?;
    Ok(1)
}

async fn fill_stage(
    target: &mut Database,
    key: &[u8],
    stage: &[u8],
    record: &Record,
    commands: Vec<Command>,
) -> Result<u64> {
    for chunk in commands.chunks(BATCH) {
        target.batch(chunk).await?;
    }
    target.watch(&[key, stage]).await?;
    let outcome = publish_stage(target, key, stage, record).await;
    let released = target.release().await;
    let count = outcome?;
    released?;
    Ok(count)
}

pub async fn copy_stream(target: &mut Database, key: &[u8], record: &Record) -> Result<u64> {
    let Content::Stream(state) = &record.content else {
        return Err(invalid("expected a stream record"));
    };
    let stage = crate::token::staging_key()?;
    target.watch(&[key, &stage]).await?;
    let opened = open_stage(target, key, &stage, record, state).await;
    let released = target.release().await;
    let Some(commands) = opened? else {
        released?;
        return Ok(0);
    };
    released?;
    let outcome = fill_stage(target, key, &stage, record, commands).await;
    let cleanup = target.call(command!["DEL", &stage]).await;
    let count = outcome?;
    cleanup?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn data(text: &str) -> Reply {
        Reply::Data(Bytes::copy_from_slice(text.as_bytes()))
    }

    fn info(entries: Vec<(&str, Vec<&str>)>, pending: Vec<&str>) -> Reply {
        let entries = entries
            .into_iter()
            .map(|(id, fields)| {
                Reply::List(vec![
                    data(id),
                    Reply::List(fields.into_iter().map(data).collect()),
                ])
            })
            .collect();
        let pending = pending
            .into_iter()
            .map(|id| {
                Reply::List(vec![
                    data(id),
                    data("reader"),
                    Reply::Int(77),
                    Reply::Int(2),
                ])
            })
            .collect();
        Reply::List(vec![
            data("length"),
            Reply::Int(1),
            data("last-generated-id"),
            data("2-0"),
            data("max-deleted-entry-id"),
            data("1-0"),
            data("entries-added"),
            Reply::Int(2),
            data("entries"),
            Reply::List(entries),
            data("groups"),
            Reply::List(vec![Reply::List(vec![
                data("name"),
                data("workers"),
                data("last-delivered-id"),
                data("2-0"),
                data("entries-read"),
                Reply::Int(2),
                data("pending"),
                Reply::List(pending),
                data("consumers"),
                Reply::List(vec![
                    Reply::List(vec![data("name"), data("reader")]),
                    Reply::List(vec![data("name"), data("idle")]),
                ]),
            ])]),
        ])
    }

    fn render(commands: &[Command]) -> Vec<String> {
        commands
            .iter()
            .map(|frame| {
                frame
                    .iter()
                    .map(|part| String::from_utf8_lossy(part).into_owned())
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect()
    }

    #[test]
    fn recreates_trimmed_entries_with_pending_phantoms() {
        let state = StreamState::from_info(&info(
            vec![("2-0", vec!["k", "second", "k", "duplicate"])],
            vec!["1-0", "2-0"],
        ))
        .unwrap();
        let commands = render(&stream_commands(b"s", &state, b"m").unwrap());
        assert_eq!(
            commands,
            vec![
                "XGROUP CREATE s m 0 MKSTREAM",
                "XGROUP DESTROY s m",
                "XADD s 1-0 _ _",
                "XADD s 2-0 k second k duplicate",
                "XGROUP CREATE s workers 2-0 ENTRIESREAD 2",
                "XGROUP CREATECONSUMER s workers idle",
                "XGROUP CREATECONSUMER s workers reader",
                "XCLAIM s workers reader 0 1-0 TIME 77 RETRYCOUNT 2 FORCE JUSTID",
                "XCLAIM s workers reader 0 2-0 TIME 77 RETRYCOUNT 2 FORCE JUSTID",
                "XTRIM s MINID 2-0",
                "XSETID s 2-0 ENTRIESADDED 2 MAXDELETEDID 1-0",
            ]
        );
    }

    #[test]
    fn orders_identifiers_numerically_and_clears_empty_streams() {
        let state = StreamState::from_info(&info(
            vec![("10-0", vec!["a", "1"]), ("9-5", vec!["b", "2"])],
            vec![],
        ))
        .unwrap();
        let commands = render(&stream_commands(b"s", &state, b"m").unwrap());
        assert_eq!(commands[2], "XADD s 9-5 b 2");
        assert_eq!(commands[3], "XADD s 10-0 a 1");
        let empty = StreamState::from_info(&info(vec![], vec!["3-0"])).unwrap();
        let commands = render(&stream_commands(b"s", &empty, b"m").unwrap());
        assert!(commands.contains(&"XTRIM s MAXLEN 0".to_owned()));
        assert!(commands.contains(&"XADD s 3-0 _ _".to_owned()));
    }

    #[test]
    fn rejects_unsupported_stream_metadata() {
        let mut tracked = info(vec![], vec![]);
        if let Reply::List(items) = &mut tracked {
            items.push(data("iids-tracked"));
            items.push(Reply::Int(1));
        }
        assert_eq!(
            StreamState::from_info(&tracked).unwrap_err().to_string(),
            "stream contains producer deduplication records"
        );
        let mut untracked = info(vec![], vec![]);
        if let Reply::List(items) = &mut untracked {
            items.push(data("iids-tracked"));
            items.push(Reply::Int(0));
        }
        assert!(StreamState::from_info(&untracked).is_ok());
    }
}
