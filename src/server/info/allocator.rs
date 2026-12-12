use std::fmt::Write;

#[cfg(feature = "jemalloc")]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(feature = "jemalloc")]
pub(super) fn describe(out: &mut String) {
    use tikv_jemalloc_ctl::{epoch, stats, version};
    if let Ok(release) = version::read() {
        let release = release.trim_end_matches('\0');
        write!(out, "mem_allocator:jemalloc-{release}\r\n").unwrap();
    }
    if epoch::advance().is_ok() {
        for (name, value) in [
            ("allocated", stats::allocated::read()),
            ("active", stats::active::read()),
            ("resident", stats::resident::read()),
        ] {
            if let Ok(value) = value {
                write!(out, "allocator_{name}:{value}\r\n").unwrap();
            }
        }
    }
}

#[cfg(not(feature = "jemalloc"))]
pub(super) fn describe(out: &mut String) {
    // SAFETY: mallinfo2 returns a process snapshot by value with no ownership transfer.
    let stats = unsafe { libc::mallinfo2() };
    let allocated = stats.uordblks.saturating_add(stats.hblkhd);
    write!(
        out,
        "mem_allocator:libc\r\nallocator_allocated:{allocated}\r\n"
    )
    .unwrap();
}

#[cfg(feature = "jemalloc")]
pub(super) fn report() -> Result<Vec<u8>, &'static str> {
    use tikv_jemalloc_ctl::stats_print;
    let mut output = Vec::new();
    stats_print::stats_print(&mut output, Default::default())
        .map_err(|_| "ERR cannot read jemalloc statistics")?;
    Ok(output)
}

#[cfg(feature = "jemalloc")]
pub(super) fn purge() -> Result<(), &'static str> {
    use std::ptr::null_mut;
    // SAFETY: arena.<MALLCTL_ARENAS_ALL>.purge is an action taking no input or output.
    let status = unsafe {
        tikv_jemalloc_sys::mallctl(
            c"arena.4096.purge".as_ptr(),
            null_mut(),
            null_mut(),
            null_mut(),
            0,
        )
    };
    if status == 0 {
        Ok(())
    } else {
        Err("ERR Error purging dirty pages")
    }
}

#[cfg(not(feature = "jemalloc"))]
pub(super) fn report() -> Result<Vec<u8>, &'static str> {
    let mut output = String::new();
    describe(&mut output);
    Ok(output.into_bytes())
}

#[cfg(not(feature = "jemalloc"))]
pub(super) fn purge() -> Result<(), &'static str> {
    // SAFETY: malloc_trim takes a padding size and transfers no ownership.
    unsafe { libc::malloc_trim(0) };
    Ok(())
}
