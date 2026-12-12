use super::{Engine, native::NativeSession};
use crate::kernel::{Failure, Fault, Item};

impl Engine {
    pub(super) fn check_native_access(
        &self,
        s: &NativeSession,
        db: usize,
        items: &[Item],
    ) -> Result<(), Failure> {
        if !s.authed {
            return Err(Failure::global(Fault::Auth));
        }
        self.acl.authorize_batch(&s.user, s.addr, s.db, db, items)
    }
}
