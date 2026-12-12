use super::{Db, Object, Op, Reply, Result, SYNTAX, WRONG, eq, integer};
use bincode::Options;
use bytes::Bytes;
use imbl::OrdMap;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    sync::atomic::{AtomicU64, Ordering},
};

const FORMAT: &[u8] = b"RVC1";
const LIMIT: u64 = 12 << 20;
const INVALID: &str = "ERR invalid CRDT state";
static CLOCK: AtomicU64 = AtomicU64::new(0);

fn tick(observed: u64) -> Result<u64> {
    let prior = CLOCK
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |local| {
            local.max(observed).checked_add(1)
        })
        .map_err(|_| "ERR logical clock exhausted")?;
    Ok(prior.max(observed) + 1)
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Register {
    time: u64,
    actor: Bytes,
    value: Option<Bytes>,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Component {
    positive: u64,
    negative: u64,
}

type Dots = OrdMap<Bytes, u64>;

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::server) struct Document {
    register: Option<Register>,
    counters: OrdMap<Bytes, Component>,
    context: Dots,
    members: OrdMap<Bytes, Dots>,
}

fn high(map: &Dots, node: &Bytes) -> u64 {
    map.get(node).copied().unwrap_or(0)
}

impl Document {
    fn count(&self) -> Reply {
        let total: i128 = self
            .counters
            .values()
            .map(|p| i128::from(p.positive) - i128::from(p.negative))
            .sum();
        i64::try_from(total).map_or_else(|_| Reply::BigNumber(total.to_string().into()), Reply::Int)
    }
    fn member_reply(&self) -> Reply {
        Reply::Set(self.members.keys().cloned().map(Reply::Bulk).collect())
    }
    fn register_reply(&self) -> Reply {
        self.register
            .as_ref()
            .and_then(|r| r.value.clone())
            .map_or(Reply::Null, Reply::Bulk)
    }
    pub(super) fn reply(&self) -> Reply {
        Reply::Map(vec![
            (Reply::text("register"), self.register_reply()),
            (Reply::text("counter"), self.count()),
            (Reply::text("members"), self.member_reply()),
        ])
    }

    fn merge(&mut self, other: &Self) {
        if other.register > self.register {
            self.register = other.register.clone();
        }
        for (id, remote) in &other.counters {
            let mut local = self.counters.get(id).cloned().unwrap_or_default();
            local.positive = local.positive.max(remote.positive);
            local.negative = local.negative.max(remote.negative);
            self.counters.insert(id.clone(), local);
        }
        let mut joined = OrdMap::new();
        let names: BTreeSet<_> = self.members.keys().chain(other.members.keys()).collect();
        for name in names {
            let mut dots = Dots::new();
            let left = self.members.get(name);
            let right = other.members.get(name);
            for (source, opposite, clock) in
                [(left, right, &other.context), (right, left, &self.context)]
            {
                if let Some(members) = source {
                    for (actor, n) in members {
                        if opposite.and_then(|d| d.get(actor)) == Some(n) || *n > high(clock, actor)
                        {
                            dots.insert(actor.clone(), *n);
                        }
                    }
                }
            }
            if !dots.is_empty() {
                joined.insert(name.clone(), dots);
            }
        }
        self.members = joined;
        for (actor, n) in &other.context {
            if *n > high(&self.context, actor) {
                self.context.insert(actor.clone(), *n);
            }
        }
    }

    fn valid(&self) -> bool {
        let actor = |id: &Bytes| {
            !id.is_empty() && id.len() <= 64 && id.iter().all(|c| c.is_ascii_graphic())
        };
        if self
            .register
            .as_ref()
            .is_some_and(|r| r.time == 0 || !actor(&r.actor))
            || self.counters.keys().any(|id| !actor(id))
            || self.context.iter().any(|(id, n)| !actor(id) || *n == 0)
        {
            return false;
        }
        let mut seen = BTreeSet::new();
        self.members.values().all(|dots| {
            !dots.is_empty()
                && dots
                    .iter()
                    .all(|(id, n)| *n > 0 && *n <= high(&self.context, id) && seen.insert((id, *n)))
        })
    }

    fn load(data: &Bytes) -> Result<Self> {
        let raw = data
            .strip_prefix(FORMAT)
            .filter(|s| s.len() as u64 <= LIMIT)
            .ok_or(INVALID)?;
        let state: Self = crate::server::persist::codec()
            .with_limit(LIMIT)
            .deserialize(raw)
            .map_err(|_| INVALID)?;
        if !state.valid() {
            return Err(INVALID);
        }
        Ok(state)
    }
    fn payload(&self) -> Result<Bytes> {
        let mut bytes = FORMAT.to_vec();
        crate::server::persist::codec()
            .with_limit(LIMIT)
            .serialize_into(&mut bytes, self)
            .map_err(|_| "ERR CRDT state too large to transfer")?;
        Ok(bytes.into())
    }
}

impl Db {
    pub(super) fn crdt_page(&self, args: &[Bytes]) -> Result<Reply> {
        use std::ops::Bound::{Excluded, Unbounded};
        let limit = usize::try_from(integer(&args[0])?)
            .ok()
            .filter(|n| (1..=4096).contains(n))
            .ok_or(SYNTAX)?;
        let start = args.get(1).map_or(Unbounded, |key| Excluded(key.clone()));
        let mut keys = self.crdt_keys.range((start, Unbounded));
        let page = keys.by_ref().take(limit).collect::<Vec<_>>();
        let next = if keys.next().is_some() {
            Reply::Bulk((*page.last().unwrap()).clone())
        } else {
            Reply::Null
        };
        let rows = page
            .into_iter()
            .map(|key| {
                Reply::Array(vec![
                    Reply::Bulk(key.clone()),
                    Reply::Int(self.key_revision(key) as i64),
                ])
            })
            .collect();
        Ok(Reply::Array(vec![next, Reply::Array(rows)]))
    }
    pub(super) fn crdt(&mut self, op: Op, a: &[Bytes]) -> Result<Reply> {
        let [key, action, tail @ ..] = a else {
            return Err(super::ARITY);
        };
        let previous = match self.get(key) {
            Some(Object::Crdt(d)) => Some(d.as_ref()),
            None => None,
            _ => return Err(WRONG),
        };
        let original = previous.cloned().unwrap_or_default();
        let mut state = original.clone();
        if op == Op::Rvcrdtread {
            if !tail.is_empty() {
                return Err(SYNTAX);
            }
            return if eq(action, b"GET") {
                Ok(state.register_reply())
            } else if eq(action, b"COUNT") {
                Ok(state.count())
            } else if eq(action, b"MEMBERS") {
                Ok(state.member_reply())
            } else if eq(action, b"EXPORT") {
                if previous.is_none() {
                    Ok(Reply::Null)
                } else {
                    state.payload().map(Reply::Bulk)
                }
            } else {
                Err(SYNTAX)
            };
        }
        let id = self.epoch().clone();
        let reply = match tail {
            _ if eq(action, b"PUT") && tail.len() == 1
                || eq(action, b"CLEAR") && tail.is_empty() =>
            {
                let time = tick(state.register.as_ref().map_or(0, |r| r.time))?;
                state.register = Some(Register {
                    actor: id,
                    time,
                    value: tail.first().cloned(),
                });
                Reply::ok()
            }
            [delta] if eq(action, b"INCR") => {
                let delta = integer(delta)?;
                if delta != 0 {
                    let mut component = state.counters.get(&id).cloned().unwrap_or_default();
                    let slot = if delta < 0 {
                        &mut component.negative
                    } else {
                        &mut component.positive
                    };
                    *slot = slot
                        .checked_add(delta.unsigned_abs())
                        .ok_or("ERR CRDT counter component overflow")?;
                    state.counters.insert(id, component);
                }
                state.count()
            }
            _ if eq(action, b"ADD") && !tail.is_empty() => {
                let mut added = 0;
                for member in tail {
                    let n = tick(high(&state.context, &id))?;
                    state.context.insert(id.clone(), n);
                    let mut dots = OrdMap::new();
                    dots.insert(id.clone(), n);
                    added += i64::from(state.members.insert(member.clone(), dots).is_none());
                }
                Reply::Int(added)
            }
            _ if eq(action, b"REM") && !tail.is_empty() => {
                let mut removed = 0;
                for member in tail {
                    removed += i64::from(state.members.remove(member).is_some());
                }
                Reply::Int(removed)
            }
            [payload] if eq(action, b"MERGE") => {
                let incoming = Document::load(payload)?;
                state.merge(&incoming);
                Reply::Int(i64::from(original != state))
            }
            _ => return Err(SYNTAX),
        };
        if original != state {
            if crate::server::persist::codec()
                .serialized_size(&state)
                .map_err(|_| INVALID)?
                > LIMIT
            {
                return Err("ERR CRDT state too large to transfer");
            }
            self.update(key, Object::Crdt(Box::new(state)));
        }
        Ok(reply)
    }
}
