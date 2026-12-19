use clap::{CommandFactory, error::ErrorKind};
use std::{fmt::Display, io, net::IpAddr, path::Path, time::Duration};

pub fn valid_group(group: &str) -> bool {
    (1..=64).contains(&group.len())
        && group
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub fn positive_seconds(seconds: f64) -> Option<Duration> {
    if seconds > 0.0 {
        Duration::try_from_secs_f64(seconds).ok()
    } else {
        None
    }
}

pub fn listener_host(host: &str) -> Option<IpAddr> {
    host.parse().ok()
}

pub fn paired<A, B>(first: &Option<A>, second: &Option<B>) -> bool {
    first.is_some() == second.is_some()
}

pub fn located(path: &Path, error: io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

pub fn read_secret(path: &Path) -> io::Result<Vec<u8>> {
    rivet_wire::read_secret(path).map_err(|error| located(path, error))
}

pub fn read_password(path: Option<&Path>) -> io::Result<Option<Vec<u8>>> {
    path.map(read_secret).transpose()
}

pub fn usage_error<P: CommandFactory>(message: impl Display) -> ! {
    P::command()
        .error(ErrorKind::ValueValidation, message)
        .exit()
}

pub fn fatal(program: &str, error: impl Display) -> ! {
    eprintln!("{program}: {error}");
    std::process::exit(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_group_names() {
        assert!(valid_group("orders"));
        assert!(valid_group("a-b_C9"));
        assert!(valid_group(&"x".repeat(64)));
        assert!(!valid_group(""));
        assert!(!valid_group(&"x".repeat(65)));
        assert!(!valid_group("a/b"));
        assert!(!valid_group("a b"));
        assert!(!valid_group("grüppe"));
    }

    #[test]
    fn accepts_only_positive_finite_seconds() {
        assert_eq!(positive_seconds(2.0), Some(Duration::from_secs(2)));
        assert_eq!(positive_seconds(0.5), Some(Duration::from_millis(500)));
        assert_eq!(positive_seconds(0.0), None);
        assert_eq!(positive_seconds(-1.0), None);
        assert_eq!(positive_seconds(f64::NAN), None);
        assert_eq!(positive_seconds(f64::INFINITY), None);
    }

    #[test]
    fn parses_listener_hosts() {
        assert!(listener_host("127.0.0.1").is_some_and(|ip| ip.is_loopback()));
        assert!(listener_host("::1").is_some_and(|ip| ip.is_loopback()));
        assert!(listener_host("0.0.0.0").is_some_and(|ip| !ip.is_loopback()));
        assert!(listener_host("localhost").is_none());
    }

    #[test]
    fn pairs_options() {
        assert!(paired::<u8, u8>(&None, &None));
        assert!(paired(&Some(1), &Some(2)));
        assert!(!paired(&Some(1), &None::<u8>));
    }
}
