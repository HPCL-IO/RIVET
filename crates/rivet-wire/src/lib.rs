pub mod resp;
pub mod rvt1;
pub mod tls;
pub mod upstream;

use std::{io, path::Path};

pub fn read_secret(path: &Path) -> io::Result<Vec<u8>> {
    let mut data = std::fs::read(path)?;
    while matches!(data.last(), Some(b'\r' | b'\n')) {
        data.pop();
    }
    Ok(data)
}

#[macro_export]
macro_rules! args {
    ($($item:expr),* $(,)?) => {
        [$(::std::convert::AsRef::<[u8]>::as_ref(&$item)),*]
    };
}
