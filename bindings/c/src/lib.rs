use rivet_kv::{Bytes, Entry, Rivet, Subscription};
use std::{ffi::c_void, num::NonZeroUsize, ptr, slice, str};

#[derive(Clone, Copy)]
#[repr(C)]
struct RivetSlice {
    data: *const u8,
    len: usize,
}

impl From<&[u8]> for RivetSlice {
    fn from(value: &[u8]) -> Self {
        Self {
            data: value.as_ptr(),
            len: value.len(),
        }
    }
}

impl RivetSlice {
    unsafe fn bytes(&self) -> Option<&[u8]> {
        if self.len == 0 {
            return Some(&[]);
        }
        if self.data.is_null() || self.len > isize::MAX as usize {
            return None;
        }
        Some(unsafe { slice::from_raw_parts(self.data, self.len) })
    }

    unsafe fn key(&self) -> Option<&str> {
        str::from_utf8(unsafe { self.bytes()? }).ok()
    }
}

type Visit = extern "C" fn(*mut c_void, u64, RivetSlice, RivetSlice, u8);

#[unsafe(no_mangle)]
extern "C" fn rivet_open(ring_capacity: usize) -> *mut Rivet {
    let Some(capacity) = NonZeroUsize::new(ring_capacity) else {
        return ptr::null_mut();
    };
    if ring_capacity > isize::MAX as usize / size_of::<rivet_kv::Change>() {
        return ptr::null_mut();
    }
    Box::into_raw(Box::new(Rivet::new(capacity)))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn rivet_close(db: *mut Rivet) {
    if !db.is_null() {
        drop(unsafe { Box::from_raw(db) });
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn rivet_put(db: Option<&Rivet>, key: RivetSlice, value: RivetSlice) -> u64 {
    let (Some(db), Some(key), Some(value)) = (db, unsafe { key.key() }, unsafe { value.bytes() })
    else {
        return 0;
    };
    db.put(key, Bytes::copy_from_slice(value))
}

fn report(entry: Option<Entry>, key: &str, visit: Visit, context: *mut c_void) -> i32 {
    let Some(entry) = entry else {
        return 0;
    };
    visit(
        context,
        entry.revision,
        key.as_bytes().into(),
        entry.value.as_ref().into(),
        1,
    );
    1
}

#[unsafe(no_mangle)]
unsafe extern "C" fn rivet_get(
    db: Option<&Rivet>,
    key: RivetSlice,
    visit: Option<Visit>,
    context: *mut c_void,
) -> i32 {
    let (Some(db), Some(key), Some(visit)) = (db, unsafe { key.key() }, visit) else {
        return -1;
    };
    report(db.get(key), key, visit, context)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn rivet_take(
    db: Option<&Rivet>,
    key: RivetSlice,
    visit: Option<Visit>,
    context: *mut c_void,
) -> i32 {
    let (Some(db), Some(key), Some(visit)) = (db, unsafe { key.key() }, visit) else {
        return -1;
    };
    report(db.take(key), key, visit, context)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn rivet_remove_if_revision(
    db: Option<&Rivet>,
    key: RivetSlice,
    revision: u64,
) -> i32 {
    let (Some(db), Some(key)) = (db, unsafe { key.key() }) else {
        return -1;
    };
    db.remove_if_revision(key, revision).into()
}

#[unsafe(no_mangle)]
extern "C" fn rivet_subscribe(db: Option<&Rivet>) -> *mut Subscription {
    db.map(|db| Box::into_raw(Box::new(db.subscribe())))
        .unwrap_or(ptr::null_mut())
}

#[unsafe(no_mangle)]
extern "C" fn rivet_snapshot(
    db: Option<&Rivet>,
    visit: Option<Visit>,
    context: *mut c_void,
) -> *mut Subscription {
    let (Some(db), Some(visit)) = (db, visit) else {
        return ptr::null_mut();
    };
    let (entries, sub) = db.snapshot();
    for (key, entry) in entries {
        report(Some(entry), &key, visit, context);
    }
    Box::into_raw(Box::new(sub))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn rivet_unsubscribe(sub: *mut Subscription) {
    if !sub.is_null() {
        drop(unsafe { Box::from_raw(sub) });
    }
}

#[unsafe(no_mangle)]
extern "C" fn rivet_drain(
    sub: Option<&mut Subscription>,
    limit: usize,
    visit: Option<Visit>,
    context: *mut c_void,
    oldest_available: Option<&mut u64>,
) -> i64 {
    let (Some(sub), Some(visit)) = (sub, visit) else {
        return -1;
    };
    let mut batch = Vec::new();
    match sub.drain_into(&mut batch, limit) {
        Ok(count) => {
            for change in batch {
                let value = change.value.as_deref();
                visit(
                    context,
                    change.revision,
                    change.key.as_bytes().into(),
                    value.unwrap_or_default().into(),
                    value.is_some().into(),
                );
            }
            count as i64
        }
        Err(lag) => {
            if let Some(oldest) = oldest_available {
                *oldest = lag.oldest_available;
            }
            -2
        }
    }
}
