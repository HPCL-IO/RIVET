use super::{
    Delivery, Entry, Shards, State, cut_changed, is_cut_changed, is_digits,
    node::{ATTEMPTS, command_keys, view},
    now_ms, parse_int,
    peers::PARALLEL,
    sha256_hex, slot,
};
use crate::{
    Error, Result,
    quorum::decode_plan,
    session::{Mode, request_frame},
    token_hex,
};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use rivet_wire::{resp::Resp, rvt1::Value};
use std::collections::HashSet;

const READ_KEYS: usize = 64;
const READ_BYTES: usize = 1 << 20;
const GET_ATTEMPTS: usize = 16;

pub fn entries_reply(entries: &[Entry]) -> Vec<u8> {
    Resp::Array(
        entries
            .iter()
            .map(|entry| {
                Resp::Array(vec![
                    Resp::Bulk(entry.key.clone()),
                    Resp::from(entry.image.clone()),
                    Resp::Int(entry.revision),
                    Resp::from(entry.deadline),
                ])
            })
            .collect(),
    )
    .to_vec()
}

fn decode_entries(reply: Value) -> Result<Vec<Entry>> {
    let invalid = || Error::unavailable("unexpected distributed read set");
    reply
        .into_items()
        .ok_or_else(invalid)?
        .into_iter()
        .map(|row| match row.into_items().as_deref() {
            Some([Value::Bulk(key), image, Value::Int(revision), deadline]) => Ok(Entry {
                key: key.clone(),
                image: match image {
                    Value::Null => None,
                    Value::Bulk(image) => Some(image.clone()),
                    _ => return Err(invalid()),
                },
                revision: *revision,
                deadline: match deadline {
                    Value::Null => None,
                    Value::Int(at) => Some(*at),
                    _ => return Err(invalid()),
                },
            }),
            _ => Err(invalid()),
        })
        .collect()
}

fn group_by_owner(state: &State, keys: &[Bytes]) -> Vec<(usize, Vec<Bytes>)> {
    let mut owners: Vec<(usize, Vec<Bytes>)> = Vec::new();
    for key in keys {
        let owner = state.owner(slot(key));
        match owners.iter_mut().find(|(member, _)| *member == owner) {
            Some((_, group)) => group.push(key.clone()),
            None => owners.push((owner, vec![key.clone()])),
        }
    }
    owners
}

struct Guarded {
    epoch: Option<Bytes>,
    guards: Vec<(Bytes, i128)>,
    commands: Vec<Vec<Bytes>>,
}

fn is_rvcas(command: &[Bytes]) -> bool {
    command
        .first()
        .is_some_and(|name| name.eq_ignore_ascii_case(b"RVCAS"))
}

fn guarded(mut commands: Vec<Vec<Bytes>>, mode: Mode) -> Result<Guarded> {
    let mut epoch = None;
    let mut guards = Vec::new();
    if mode == Mode::One && commands.first().is_some_and(|command| is_rvcas(command)) {
        let args = commands.swap_remove(0);
        if args.len() < 6 || !is_digits(&args[2]) {
            return Err(Error::invalid("invalid RVCAS request"));
        }
        let count = parse_int(&args[2])?;
        let end = usize::try_from(count)
            .ok()
            .filter(|count| (1..=READ_KEYS).contains(count))
            .map(|count| 3 + 2 * count)
            .filter(|end| *end < args.len())
            .ok_or_else(|| Error::invalid("invalid RVCAS guard count"))?;
        epoch = Some(args[1].clone());
        for pair in args[3..end].chunks_exact(2) {
            if !is_digits(&pair[1]) {
                return Err(Error::invalid("invalid key revision"));
            }
            guards.push((pair[0].clone(), parse_int(&pair[1])?));
        }
        commands = vec![args[end..].to_vec()];
    }
    if commands.iter().any(|command| is_rvcas(command)) {
        return Err(Error::invalid("nested RVCAS is unavailable"));
    }
    Ok(Guarded {
        epoch,
        guards,
        commands,
    })
}

impl Shards {
    pub async fn fetch(&self, stamp: &[u8], now: i128, keys: &[Bytes]) -> Result<Vec<Entry>> {
        let now = i64::try_from(now)
            .ok()
            .filter(|now| *now > 0 && (1..=READ_KEYS).contains(&keys.len()))
            .ok_or_else(|| Error::invalid("invalid distributed read set"))?;
        let mut local = self.local.lock().await;
        let cut = self.cut(&mut local).await?;
        if sha256_hex(&cut.head).as_bytes() != stamp {
            return Err(cut_changed());
        }
        let mut rows = Vec::with_capacity(keys.len());
        let mut total = 0usize;
        for key in keys {
            let number = slot(key);
            if cut.state.owner(number) != self.member {
                return Err(cut_changed());
            }
            if let Some(transfer) = cut.state.transfer()
                && transfer.slot == number
                && transfer.phase != "cleanup"
            {
                return Err(Error::unavailable("slot transfer in progress"));
            }
            let entry = local.volume.lookup(key, now)?;
            total += key.len() + entry.image.as_ref().map_or(0, Bytes::len);
            if total > READ_BYTES {
                return Err(Error::invalid("distributed read set exceeds 1 MiB"));
            }
            rows.push(entry);
        }
        Ok(rows)
    }

    async fn fetch_group(
        &self,
        member: usize,
        stamp: &str,
        now: i64,
        group: Vec<Bytes>,
    ) -> Result<Vec<Entry>> {
        if member == self.member {
            return self.fetch(stamp.as_bytes(), i128::from(now), &group).await;
        }
        let moment = now.to_string();
        let mut args: Vec<&[u8]> = vec![stamp.as_bytes(), moment.as_bytes()];
        args.extend(group.iter().map(Bytes::as_ref));
        decode_entries(self.peers.call(member, "FETCH", &args).await?)
    }

    pub async fn gather(
        &self,
        state: &State,
        stamp: &str,
        now: i64,
        keys: &[Bytes],
    ) -> Result<Vec<Entry>> {
        let groups = stream::iter(
            group_by_owner(state, keys)
                .into_iter()
                .map(|(member, group)| self.fetch_group(member, stamp, now, group)),
        )
        .buffered(PARALLEL)
        .try_collect::<Vec<_>>()
        .await?;
        let mut result: Vec<Entry> = Vec::with_capacity(keys.len());
        let mut size = 0usize;
        for entry in groups.into_iter().flatten() {
            if result.iter().any(|seen| seen.key == entry.key) || !keys.contains(&entry.key) {
                return Err(Error::unavailable("unexpected distributed read set"));
            }
            size += entry.key.len() + entry.image.as_ref().map_or(0, Bytes::len);
            if size > READ_BYTES {
                return Err(Error::invalid("distributed read set exceeds 1 MiB"));
            }
            result.push(entry);
        }
        if result.len() != keys.len() {
            return Err(Error::unavailable("incomplete distributed read set"));
        }
        Ok(result)
    }

    pub async fn get_key(&self, key: &Bytes) -> Result<Vec<u8>> {
        for _ in 0..GET_ATTEMPTS {
            let cut = {
                let mut local = self.local.lock().await;
                self.cut(&mut local).await?
            };
            let entry = match self
                .gather(
                    &cut.state,
                    &sha256_hex(&cut.head),
                    now_ms(),
                    std::slice::from_ref(key),
                )
                .await
            {
                Err(error) if is_cut_changed(&error) => continue,
                other => other?,
            };
            let Some(entry) = entry.into_iter().next() else {
                return Err(Error::unavailable("incomplete distributed read set"));
            };
            let mut local = self.local.lock().await;
            self.cut(&mut local).await?;
            let value = match &entry.image {
                Some(image) => view(&mut local.worker, image).await?,
                None => Resp::Nil,
            };
            return Ok(Resp::Array(vec![
                Resp::from(cut.state.epoch()),
                Resp::Int(entry.revision),
                value,
            ])
            .to_vec());
        }
        Err(Error::unavailable("concurrent cluster writes"))
    }

    async fn declared_keys(
        &self,
        guards: &[(Bytes, i128)],
        commands: &[Vec<Bytes>],
    ) -> Result<Vec<Bytes>> {
        let mut declared: Vec<Bytes> = Vec::new();
        let mut seen: HashSet<Bytes> = HashSet::new();
        let mut include = |key: &Bytes| {
            if seen.len() <= READ_KEYS && seen.insert(key.clone()) {
                declared.push(key.clone());
            }
        };
        for (key, _) in guards {
            include(key);
        }
        let mut local = self.local.lock().await;
        self.cut(&mut local).await?;
        for command in commands {
            let keys = command_keys(&mut local.worker, command).await?;
            if keys.is_empty() {
                return Err(Error::invalid(
                    "distributed data commands require declared keys",
                ));
            }
            keys.iter().for_each(&mut include);
        }
        drop(local);
        if !(1..=READ_KEYS).contains(&declared.len()) {
            return Err(Error::invalid("distributed transaction exceeds 64 keys"));
        }
        Ok(declared)
    }

    pub async fn joint(&self, commands: Vec<Vec<Bytes>>, mode: Mode) -> Result<Vec<u8>> {
        let nonce = token_hex();
        let Guarded {
            epoch,
            guards,
            commands,
        } = guarded(commands, mode)?;
        let frames: Vec<u8> = commands.iter().flat_map(|c| request_frame(c)).collect();
        let declared = self.declared_keys(&guards, &commands).await?;
        for _ in 0..ATTEMPTS {
            let cut = {
                let mut local = self.local.lock().await;
                self.cut(&mut local).await?
            };
            let values = match self
                .gather(&cut.state, &sha256_hex(&cut.head), now_ms(), &declared)
                .await
            {
                Err(error) if is_cut_changed(&error) => continue,
                other => other?,
            };
            let revision_of = |key: &Bytes| {
                values
                    .iter()
                    .find(|entry| entry.key == *key)
                    .map(|entry| i128::from(entry.revision))
            };
            if let Some(epoch) = &epoch
                && (epoch.as_ref() != cut.state.epoch().as_bytes()
                    || guards
                        .iter()
                        .any(|(key, rev)| revision_of(key) != Some(*rev)))
            {
                return Ok(b"-STALE revision or epoch changed\r\n".to_vec());
            }
            let mut stage: Vec<&[u8]> = vec![b"STAGE", mode.name().as_bytes(), &frames];
            for entry in &values {
                stage.push(&entry.key);
                stage.push(entry.image.as_deref().unwrap_or_default());
            }
            let valid_until = values.iter().filter_map(|entry| entry.deadline).min();
            let mut local = self.local.lock().await;
            if self.cut(&mut local).await?.head != cut.head {
                continue;
            }
            let (reply, images) = decode_plan(local.worker.call("RVREPL", &stage).await?)?;
            if valid_until.is_some_and(|until| until <= now_ms()) {
                continue;
            }
            if images.is_empty() {
                return Ok(reply.to_vec());
            }
            let mut deliveries: Vec<Delivery> = Vec::new();
            for image in images {
                if !declared.contains(&image.0) {
                    return Err(Error::invalid(
                        "distributed plan modified an undeclared key",
                    ));
                }
                let owner = cut.state.owner(slot(&image.0));
                match deliveries.iter_mut().find(|(member, _)| *member == owner) {
                    Some((_, rows)) => rows.push(image),
                    None => deliveries.push((owner, vec![image])),
                }
            }
            if self
                .store
                .store_joint(&cut.head, &cut.state, &deliveries, &nonce)
                .await?
            {
                return Ok(reply.to_vec());
            }
        }
        Err(Error::unavailable("concurrent cluster writes"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::etcd::pack;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|part| Bytes::copy_from_slice(part.as_bytes()))
            .collect()
    }

    fn message(result: Result<Guarded>) -> Vec<u8> {
        result.err().unwrap().reply()
    }

    #[test]
    fn parses_rvcas_guards() {
        let parsed = guarded(
            vec![args(&[
                "rvcas", "ep", "2", "a", "3", "b", "0", "MSET", "a", "1", "b", "2",
            ])],
            Mode::One,
        )
        .unwrap();
        assert_eq!(parsed.epoch.as_deref(), Some(b"ep".as_slice()));
        assert_eq!(
            parsed.guards,
            vec![(Bytes::from_static(b"a"), 3), (Bytes::from_static(b"b"), 0)]
        );
        assert_eq!(parsed.commands, vec![args(&["MSET", "a", "1", "b", "2"])]);
        assert_eq!(
            message(guarded(
                vec![args(&["RVCAS", "e", "1", "a", "1"])],
                Mode::One
            )),
            b"-ERR invalid RVCAS request\r\n"
        );
        assert_eq!(
            message(guarded(
                vec![args(&["RVCAS", "e", "x1", "a", "1", "GET", "a"])],
                Mode::One
            )),
            b"-ERR invalid RVCAS request\r\n"
        );
        assert_eq!(
            message(guarded(
                vec![args(&["RVCAS", "e", "0", "a", "1", "GET", "a"])],
                Mode::One
            )),
            b"-ERR invalid RVCAS guard count\r\n"
        );
        assert_eq!(
            message(guarded(
                vec![args(&["RVCAS", "e", "2", "a", "1", "b", "2"])],
                Mode::One
            )),
            b"-ERR invalid RVCAS guard count\r\n"
        );
        assert_eq!(
            message(guarded(
                vec![args(&["RVCAS", "e", "1", "a", "-1", "GET", "a"])],
                Mode::One
            )),
            b"-ERR invalid key revision\r\n"
        );
        assert_eq!(
            message(guarded(
                vec![args(&["RVCAS", "e", "1", "a", "1", "RVCAS", "x"])],
                Mode::One
            )),
            b"-ERR nested RVCAS is unavailable\r\n"
        );
        assert_eq!(
            message(guarded(
                vec![args(&["RVCAS", "e", "1", "a", "1", "GET", "a"])],
                Mode::Multi
            )),
            b"-ERR nested RVCAS is unavailable\r\n"
        );
        let plain = guarded(
            vec![args(&["SET", "a", "1"]), args(&["GET", "a"])],
            Mode::Multi,
        )
        .unwrap();
        assert!(plain.epoch.is_none() && plain.guards.is_empty());
        assert_eq!(plain.commands.len(), 2);
    }

    #[test]
    fn groups_keys_by_owner_in_encounter_order() {
        let state = State::parse(&pack(&State::fresh("e", 3, "c"))).unwrap();
        let keys = args(&["{slot-0}:value", "bar", "foo", "z"]);
        let groups = group_by_owner(&state, &keys);
        let owners: Vec<usize> = groups.iter().map(|(owner, _)| *owner).collect();
        assert_eq!(owners, vec![1, 0, 2]);
        assert_eq!(groups[0].1, args(&["{slot-0}:value", "z"]));
    }

    #[test]
    fn encodes_and_decodes_read_sets() {
        let entries = vec![
            Entry {
                key: Bytes::from_static(b"k"),
                image: Some(Bytes::from_static(b"i")),
                revision: 3,
                deadline: Some(9),
            },
            Entry::absent(b"z"),
        ];
        let encoded = entries_reply(&entries);
        assert_eq!(
            encoded,
            b"*2\r\n*4\r\n$1\r\nk\r\n$1\r\ni\r\n:3\r\n:9\r\n*4\r\n$1\r\nz\r\n$-1\r\n:0\r\n$-1\r\n"
        );
        let reply = Value::Array(vec![
            Value::Array(vec![
                Value::Bulk(Bytes::from_static(b"k")),
                Value::Bulk(Bytes::from_static(b"i")),
                Value::Int(3),
                Value::Int(9),
            ]),
            Value::Array(vec![
                Value::Bulk(Bytes::from_static(b"z")),
                Value::Null,
                Value::Int(0),
                Value::Null,
            ]),
        ]);
        assert_eq!(decode_entries(reply).unwrap(), entries);
        assert!(decode_entries(Value::Array(vec![Value::Int(1)])).is_err());
        assert!(decode_entries(Value::Null).is_err());
    }
}
