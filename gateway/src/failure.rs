use rivet_wire::rvt1;
use std::io;

pub const UPSTREAM_UNAVAILABLE: &str = "upstream connection unavailable";

#[derive(Debug)]
pub enum Failure {
    Input(String),
    Upstream(io::Error),
    Server(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    Input,
    Unavailable,
    Unauthenticated,
    Forbidden,
    Conflict,
    Rejected,
}

impl Failure {
    pub fn input(message: impl Into<String>) -> Self {
        Self::Input(message.into())
    }

    pub fn malformed(message: &str) -> Self {
        Self::Upstream(io::Error::new(
            io::ErrorKind::InvalidData,
            message.to_owned(),
        ))
    }

    pub fn message(&self) -> String {
        match self {
            Self::Input(message) | Self::Server(message) => message.clone(),
            Self::Upstream(_) => UPSTREAM_UNAVAILABLE.to_owned(),
        }
    }

    pub fn class(&self) -> Class {
        match self {
            Self::Input(_) => Class::Input,
            Self::Upstream(_) => Class::Unavailable,
            Self::Server(message) => {
                if message.starts_with("NOAUTH") || message.starts_with("WRONGPASS") {
                    Class::Unauthenticated
                } else if message.starts_with("NOPERM") {
                    Class::Forbidden
                } else if ["STALE", "LAGGED", "EXECABORT"]
                    .iter()
                    .any(|prefix| message.starts_with(prefix))
                {
                    Class::Conflict
                } else {
                    Class::Rejected
                }
            }
        }
    }

    pub fn http_status(&self) -> u16 {
        match self.class() {
            Class::Input => 400,
            Class::Unavailable => 503,
            Class::Unauthenticated => 401,
            Class::Forbidden => 403,
            Class::Conflict => 409,
            Class::Rejected => 422,
        }
    }

    pub fn grpc_code(&self) -> tonic::Code {
        match self.class() {
            Class::Input => tonic::Code::InvalidArgument,
            Class::Unavailable => tonic::Code::Unavailable,
            Class::Unauthenticated => tonic::Code::Unauthenticated,
            Class::Forbidden => tonic::Code::PermissionDenied,
            Class::Conflict | Class::Rejected => tonic::Code::FailedPrecondition,
        }
    }

    pub fn span_description(&self) -> String {
        match self {
            Self::Input(message) => format!("InputError: {message}"),
            Self::Upstream(error) => format!("OSError: {error}"),
            Self::Server(message) => format!("ServerError: {message}"),
        }
    }
}

impl From<rvt1::Error> for Failure {
    fn from(error: rvt1::Error) -> Self {
        match error {
            rvt1::Error::Io(error) => Self::Upstream(error),
            rvt1::Error::Server(message) | rvt1::Error::Lagged(message) => Self::Server(message),
        }
    }
}

impl From<Failure> for tonic::Status {
    fn from(failure: Failure) -> Self {
        tonic::Status::new(failure.grpc_code(), failure.message())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(message: &str) -> Failure {
        Failure::Server(message.to_owned())
    }

    #[test]
    fn maps_failures_to_http_statuses() {
        let cases = [
            (Failure::input("invalid command name"), 400),
            (Failure::Upstream(io::Error::other("refused")), 503),
            (server("NOAUTH Authentication required"), 401),
            (server("WRONGPASS invalid username-password pair"), 401),
            (server("NOPERM User limited has no permissions"), 403),
            (server("STALE revision"), 409),
            (server("LAGGED table epoch changed"), 409),
            (server("EXECABORT command 2: ERR value"), 409),
            (server("ERR unknown command"), 422),
            (server("WRONGTYPE Operation against a key"), 422),
            (server("noauth lowercase is not a prefix"), 422),
        ];
        for (failure, status) in cases {
            assert_eq!(failure.http_status(), status, "{failure:?}");
        }
    }

    #[test]
    fn maps_failures_to_grpc_codes() {
        use tonic::Code;
        let cases = [
            (Failure::input("x"), Code::InvalidArgument),
            (Failure::Upstream(io::Error::other("x")), Code::Unavailable),
            (server("NOAUTH x"), Code::Unauthenticated),
            (server("WRONGPASS x"), Code::Unauthenticated),
            (server("NOPERM x"), Code::PermissionDenied),
            (server("EXECABORT x"), Code::FailedPrecondition),
            (server("LAGGED x"), Code::FailedPrecondition),
            (server("ERR x"), Code::FailedPrecondition),
        ];
        for (failure, code) in cases {
            assert_eq!(failure.grpc_code(), code, "{failure:?}");
        }
    }

    #[test]
    fn hides_transport_details_from_clients() {
        let failure = Failure::Upstream(io::Error::other("connection refused by 10.0.0.1"));
        assert_eq!(failure.message(), UPSTREAM_UNAVAILABLE);
        let status = tonic::Status::from(failure);
        assert_eq!(status.message(), UPSTREAM_UNAVAILABLE);
        assert_eq!(server("NOPERM denied").message(), "NOPERM denied");
    }

    #[test]
    fn converts_client_errors() {
        let lagged = Failure::from(rvt1::Error::Lagged("LAGGED gap".into()));
        assert_eq!(lagged.http_status(), 409);
        let io = Failure::from(rvt1::Error::Io(io::Error::other("closed")));
        assert_eq!(io.http_status(), 503);
    }
}
