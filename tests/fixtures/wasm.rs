#![no_std]

use core::arch::wasm32;

#[link(wasm_import_module = "rivet")]
unsafe extern "C" {
    fn read(kind: i32, index: i32, ptr: *mut u8, capacity: i32) -> i32;
    fn set(index: i32, ptr: *const u8, len: i32);
    fn remove(index: i32);
    fn respond(ptr: *const u8, len: i32);
}

#[unsafe(no_mangle)]
pub extern "C" fn run() -> i64 {
    let mut buf = [0u8; 256];
    unsafe {
        read(0, 0, buf.as_mut_ptr(), 1);
        match buf[0] {
            b'r' => {
                let n = read(2, 0, buf.as_mut_ptr(), 256);
                if (0..=256).contains(&n) {
                    respond(buf.as_ptr(), n);
                }
                n as i64
            }
            b's' => {
                let n = read(0, 1, buf.as_mut_ptr(), 256);
                set(0, buf.as_ptr(), n);
                let n = read(2, 1, buf.as_mut_ptr(), 256);
                respond(buf.as_ptr(), n);
                0
            }
            b'd' => { remove(0); 1 }
            b't' => { set(0, buf.as_ptr(), 1); wasm32::unreachable() }
            b'm' => wasm32::memory_grow::<0>(512) as i64,
            b'i' => loop { core::hint::spin_loop() },
            b'p' => { respond(u32::MAX as *const u8, 3); 0 }
            _ => 37,
        }
    }
}

#[panic_handler]
fn panic(_: &core::panic::PanicInfo<'_>) -> ! {
    wasm32::unreachable()
}
