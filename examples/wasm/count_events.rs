#![no_std]

#[link(wasm_import_module = "rivet")]
unsafe extern "C" {
    fn read(kind: i32, index: i32, ptr: *mut u8, capacity: i32) -> i32;
    fn set(index: i32, ptr: *const u8, len: i32);
}

#[unsafe(no_mangle)]
pub extern "C" fn run() -> i64 {
    let mut bytes = [0u8; 8];
    let length = unsafe { read(2, 1, bytes.as_mut_ptr(), 8) };
    if length != -1 && length != 8 {
        core::arch::wasm32::unreachable();
    }
    let count = u64::from_le_bytes(bytes).saturating_add(1);
    unsafe { set(1, count.to_le_bytes().as_ptr(), 8) };
    count as i64
}

#[panic_handler]
fn panic(_: &core::panic::PanicInfo<'_>) -> ! {
    core::arch::wasm32::unreachable()
}
