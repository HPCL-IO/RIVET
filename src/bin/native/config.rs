use super::topology::Policy;
use rivet_kv::kernel::MAX_FRAME;
use rivet_kv::kernel::access::AccessFile;
use std::{
    env,
    fs::File,
    io::{self, Read},
    net::SocketAddr,
    num::NonZeroUsize,
    time::Duration,
};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

const MAX_PASSWORD: usize = 1024;

pub struct Secret {
    bytes: Zeroizing<[u8; MAX_PASSWORD]>,
    len: usize,
}
impl Secret {
    fn load() -> io::Result<Option<Self>> {
        let mut value = Zeroizing::new(Vec::new());
        if let Some(path) = env::var_os("RIVET_PASSWORD_FILE") {
            File::open(path)?
                .take(MAX_PASSWORD as u64 + 3)
                .read_to_end(&mut value)?;
            if value.len() > MAX_PASSWORD + 2 {
                return Err(io::Error::other("password file is too long"));
            }
            while matches!(value.last(), Some(b'\r' | b'\n')) {
                value.pop();
            }
        } else {
            match env::var("RIVET_PASSWORD") {
                Ok(raw) => *value = raw.into_bytes(),
                Err(env::VarError::NotPresent) => return Ok(None),
                Err(e) => return Err(io::Error::other(e)),
            }
        }
        if value.is_empty() || value.len() > MAX_PASSWORD {
            return Err(io::Error::other("password must contain 1 to 1024 bytes"));
        }
        let mut bytes = Zeroizing::new([0; MAX_PASSWORD]);
        bytes[..value.len()].copy_from_slice(&value);
        Ok(Some(Self {
            bytes,
            len: value.len(),
        }))
    }

    pub fn accepts(&self, user: &[u8], password: &[u8]) -> bool {
        if password.len() > MAX_PASSWORD {
            return false;
        }
        let mut input = Zeroizing::new([0; MAX_PASSWORD]);
        input[..password.len()].copy_from_slice(password);
        bool::from(self.bytes.as_slice().ct_eq(input.as_slice()) & self.len.ct_eq(&password.len()))
            && user == b"default"
    }
}

pub struct Config {
    pub native_access: Option<AccessFile>,
    pub addr: SocketAddr,
    pub directory: Option<std::path::PathBuf>,
    pub checkpoint: u64,
    pub password: Option<Secret>,
    pub workers: Option<usize>,
    pub policy: Policy,
    pub clients: usize,
    pub queue: usize,
    pub inflight: usize,
    pub bytes: usize,
    pub ring: NonZeroUsize,
    pub databases: usize,
    pub deadline: Duration,
}

fn number(name: &str, default: usize, maximum: usize) -> io::Result<usize> {
    let value = match env::var(name) {
        Ok(raw) => raw
            .parse::<usize>()
            .map_err(|_| io::Error::other(format!("invalid {name}")))?,
        Err(env::VarError::NotPresent) => default,
        Err(e) => return Err(io::Error::other(e)),
    };
    if value == 0 || value > maximum {
        return Err(io::Error::other(format!(
            "{name} must be between 1 and {maximum}"
        )));
    }
    Ok(value)
}

impl Config {
    pub fn load() -> io::Result<Self> {
        let addr = match env::var("RIVET_NATIVE_BIND") {
            Ok(addr) => addr.parse::<SocketAddr>().map_err(io::Error::other)?,
            Err(env::VarError::NotPresent) => "127.0.0.1:6380".parse().unwrap(),
            Err(e) => return Err(io::Error::other(e)),
        };
        let password = Secret::load()?;
        if !addr.ip().is_loopback() && password.is_none() {
            return Err(io::Error::other(
                "a non-loopback listener requires RIVET_PASSWORD or RIVET_PASSWORD_FILE",
            ));
        }
        let policy = match env::var("RIVET_NATIVE_NUMA").as_deref() {
            Ok("auto") | Err(env::VarError::NotPresent) => Policy::Auto,
            Ok("off") => Policy::Off,
            Ok("required") => Policy::Required,
            _ => {
                return Err(io::Error::other(
                    "RIVET_NATIVE_NUMA must be auto, off or required",
                ));
            }
        };
        let workers = env::var_os("RIVET_NATIVE_WORKERS")
            .map(|_| number("RIVET_NATIVE_WORKERS", 1, 256))
            .transpose()?;
        let bytes = number("RIVET_NATIVE_BUFFER_BYTES", 64 << 20, 1 << 30)?;
        if bytes < MAX_FRAME {
            return Err(io::Error::other(
                "RIVET_NATIVE_BUFFER_BYTES must accommodate one maximum-size frame",
            ));
        }
        Ok(Self {
            native_access: env::var_os("RIVET_NATIVE_ACCESS_FILE")
                .map(|p| AccessFile::load(std::path::Path::new(&p)))
                .transpose()?,
            addr,
            directory: env::var_os("RIVET_NATIVE_DATA_DIR").map(std::path::PathBuf::from),
            checkpoint: number("RIVET_NATIVE_CHECKPOINT_BYTES", 64 << 20, 1 << 30)? as u64,
            password,
            workers,
            policy,
            bytes,
            clients: number("RIVET_MAX_CLIENTS", 256, 65_536)?,
            queue: number("RIVET_NATIVE_QUEUE", 64, 65_536)?,
            inflight: number("RIVET_NATIVE_INFLIGHT", 32, 65_536)?,
            ring: NonZeroUsize::new(number("RIVET_RING_CAPACITY", 1024, 1 << 20)?).unwrap(),
            databases: number("RIVET_NATIVE_DATABASES", 256, 65_536)?,
            deadline: Duration::from_secs(number("RIVET_NATIVE_TIMEOUT_SECONDS", 30, 3600)? as u64),
        })
    }
}
