#![no_std]

#[link(wasm_import_module = "rivet")]
unsafe extern "C" {
    fn read(kind: i32, index: i32, ptr: *mut u8, capacity: i32) -> i32;
    fn set(index: i32, ptr: *const u8, len: i32);
    fn respond(ptr: *const u8, len: i32);
}

#[unsafe(no_mangle)]
pub extern "C" fn run() -> i64 {
    let mut buf = [0u8; 4096];
    let len = unsafe { read(0, 0, buf.as_mut_ptr(), buf.len() as i32) };
    if len < 0 || len as usize > buf.len() {
        return -1;
    }
    buf[..len as usize].make_ascii_uppercase();
    unsafe {
        set(0, buf.as_ptr(), len);
        respond(buf.as_ptr(), len);
    }
    len as i64
}

#[panic_handler]
fn panic(_: &core::panic::PanicInfo<'_>) -> ! {
    core::arch::wasm32::unreachable()
}
