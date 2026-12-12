use super::{Bytes, Db, Object};
use crate::Entry;
use std::borrow::Cow;

impl Db {
    pub(in crate::server) fn pause_expiry(&mut self, end: Option<i64>, now: i64) {
        self.expiry_pause = end.filter(|&end| end > now).map(|end| (end, now));
    }

    pub(super) fn defer_expiry(&mut self, now: i64) -> bool {
        if let Some((end, _)) = self.expiry_pause {
            self.pause_expiry(Some(end), now);
        }
        self.expiry_pause.is_some()
    }

    pub(in crate::server) fn hidden_key(&self, key: &Bytes) -> bool {
        self.expiry_pause.is_some_and(|(_, now)| {
            self.deadlines.get(key).is_some_and(|at| *at <= now)
                || self.field_due.first().is_some_and(|(at, _)| *at <= now)
                    && self.data.entries.get(key).is_some_and(|entry| {
                        matches!(&entry.value, Object::HashWithExpiry(hash) if hash.all_expired(now))
                    })
        })
    }

    pub(in crate::server) fn visible_entry(&self, key: &Bytes) -> Option<&Entry<Object>> {
        if self.hidden_key(key) {
            return None;
        }
        self.data.entries.get(key)
    }

    pub(super) fn visible_value<'a>(&self, value: &'a Object) -> Cow<'a, Object> {
        if let Some((_, now)) = self.expiry_pause
            && let Object::HashWithExpiry(hash) = value
        {
            let mut projected = (**hash).clone();
            projected.omit_expired(now);
            return Cow::Owned(Object::Hash(projected.values));
        }
        Cow::Borrowed(value)
    }
}
