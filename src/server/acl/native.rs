use super::{Denial, Registry, keys::Access};
use crate::kernel::{
    Failure, Fault, Item,
    access::{Action, check_items},
};
use bytes::Bytes;
use std::net::SocketAddr;

impl Registry {
    pub(in crate::server) fn authorize_batch(
        &self,
        name: &Bytes,
        address: SocketAddr,
        from: usize,
        database: usize,
        items: &[Item],
    ) -> Result<(), Failure> {
        if self.native_access.is_none() && self.unrestricted_default(name) {
            return Ok(());
        }
        let users = self.users.read();
        let result = match (users.get(name).filter(|user| user.on), &self.native_access) {
            (None, _) => Err(Failure::global(Fault::Denied)),
            (Some(_), Some(policy)) => policy.check(name, from, database, items),
            (Some(user), None)
                if items.is_empty()
                    && !std::iter::once(&user.main)
                        .chain(&user.selectors)
                        .any(|s| s.has_native_grant()) =>
            {
                Err(Failure::global(Fault::Denied))
            }
            (Some(user), None) => check_items(from, database, items, |action, key| {
                std::iter::once(&user.main)
                    .chain(&user.selectors)
                    .any(|selector| {
                        if !selector.native.contains(action) {
                            return false;
                        }
                        let mode = match action {
                            Action::Select => return true,
                            Action::Read | Action::Dot => Access::Read,
                            Action::Write | Action::Delete => Access::Write,
                            Action::Add => Access::Both,
                        };
                        key.is_some_and(|key| selector.key(key, mode))
                    })
            }),
        };
        drop(users);
        if let Err(failure) = result {
            let action = items
                .get(failure.index)
                .map_or(Action::Select, |item| Action::operation(&item.op));
            self.denied(
                name,
                "rvt2",
                address,
                Denial {
                    reason: "permission",
                    object: Bytes::from_static(action.name().as_bytes()),
                },
            );
        }
        result
    }
}
