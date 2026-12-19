use std::{fmt, io};

#[derive(Debug)]
pub enum Error {
    Invalid(String),
    Server(String),
    Io(io::Error),
    WatchFailed,
}

pub type Result<T> = std::result::Result<T, Error>;

pub fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) | Self::Server(message) => formatter.write_str(message),
            Self::Io(error) => write!(formatter, "{error}"),
            Self::WatchFailed => formatter.write_str("Watched variable changed."),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<rivet_wire::rvt1::Error> for Error {
    fn from(error: rivet_wire::rvt1::Error) -> Self {
        match error {
            rivet_wire::rvt1::Error::Io(error) => Self::Io(error),
            rivet_wire::rvt1::Error::Server(message) | rivet_wire::rvt1::Error::Lagged(message) => {
                Self::Server(message)
            }
        }
    }
}
