pub mod cli;
pub mod etcd;
pub mod quorum;
pub mod regions;
pub mod session;
pub mod shards;
pub mod worker;

use rivet_wire::{resp, rvt1};
use std::io;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Server(String),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl Error {
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::Unavailable(message.into())
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }

    pub fn is_transport(&self) -> bool {
        matches!(self, Self::Io(_))
    }

    pub fn reply(&self) -> Vec<u8> {
        match self {
            Self::Unavailable(message) => resp::error(&format!("TRYAGAIN {message}")),
            Self::Invalid(message) | Self::Server(message) => {
                resp::error(&format!("ERR {message}"))
            }
            Self::Io(error) => resp::error(&format!("TRYAGAIN {error}")),
        }
    }
}

impl From<rvt1::Error> for Error {
    fn from(error: rvt1::Error) -> Self {
        match error {
            rvt1::Error::Io(error) => Self::Io(error),
            rvt1::Error::Server(text) | rvt1::Error::Lagged(text) => Self::Server(text),
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

pub fn token_hex() -> String {
    let mut raw = [0u8; 16];
    getrandom::fill(&mut raw).expect("the system random source is unavailable");
    raw.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_errors_to_resp_replies() {
        assert_eq!(
            Error::unavailable("etcd quorum unavailable").reply(),
            b"-TRYAGAIN etcd quorum unavailable\r\n"
        );
        assert_eq!(
            Error::invalid("bad\r\nvalue").reply(),
            b"-ERR bad  value\r\n"
        );
        assert_eq!(
            Error::from(rvt1::Error::Server("WRONGPASS invalid".into())).reply(),
            b"-ERR WRONGPASS invalid\r\n"
        );
        assert!(Error::from(rvt1::Error::Io(io::Error::other("x"))).is_transport());
    }

    #[test]
    fn tokens_are_hex() {
        let token = token_hex();
        assert_eq!(token.len(), 32);
        assert!(
            token
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
        assert_ne!(token, token_hex());
    }
}
