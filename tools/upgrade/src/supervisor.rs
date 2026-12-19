use crate::protocol::{
    Drain, Request, await_ready, encode_message, handoff_environment, invalid, negotiate_drain,
    parse_bind, python_command, python_json, read_message, sessions_pending,
    strip_python_whitespace, truthy,
};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fs::{Access, Mode, access},
    io::{Errno, FdFlags, fcntl_setfd},
    net::{
        AddressFamily, SocketAddrUnix, SocketFlags, SocketType, bind, listen, socket_with,
        socketpair,
        sockopt::{set_ipv6_v6only, set_socket_reuseaddr},
    },
    process::{Pid, Signal, kill_process, umask},
};
use serde_json::{Map, Value, json};
use std::{
    fs::{self, File, Permissions},
    io::{self, Read, Write},
    net::TcpListener,
    os::{
        fd::{AsRawFd, BorrowedFd},
        unix::{
            fs::{MetadataExt, PermissionsExt},
            net::{UnixListener, UnixStream},
            process::{CommandExt, ExitStatusExt},
        },
    },
    path::{Path, PathBuf},
    process::{Command, ExitStatus, Output, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

const COMMAND_TIMEOUT: Duration = Duration::from_secs(15);
const READY_TIMEOUT: Duration = Duration::from_secs(120);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(15);
const CLIENT_TIMEOUT: Duration = Duration::from_secs(300);
const ACCEPT_INTERVAL: Timespec = Timespec {
    tv_sec: 0,
    tv_nsec: 250_000_000,
};

pub type Error = Box<dyn std::error::Error + Send + Sync>;

fn returncode(status: ExitStatus) -> i32 {
    status
        .code()
        .unwrap_or_else(|| -status.signal().unwrap_or(0))
}

fn open_listener(value: &str) -> io::Result<TcpListener> {
    let address = parse_bind(value)?;
    let family = if address.is_ipv6() {
        AddressFamily::INET6
    } else {
        AddressFamily::INET
    };
    let socket = socket_with(family, SocketType::STREAM, SocketFlags::CLOEXEC, None)?;
    set_socket_reuseaddr(&socket, true)?;
    if address.is_ipv6() {
        set_ipv6_v6only(&socket, true)?;
    }
    bind(&socket, &address)?;
    listen(&socket, 4096)?;
    Ok(TcpListener::from(socket))
}

fn run_captured(program: &Path, argument: &str, timeout: Duration) -> io::Result<Output> {
    let deadline = Instant::now() + timeout;
    let timed_out = || {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "Command '{}' timed out after {} seconds",
                python_command(program, argument),
                timeout.as_secs()
            ),
        )
    };
    let mut child = Command::new(program)
        .arg(argument)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let (sender, receiver) = mpsc::channel();
    let pipes: [(usize, Option<Box<dyn Read + Send>>); 2] = [
        (
            0,
            child
                .stdout
                .take()
                .map(|p| Box::new(p) as Box<dyn Read + Send>),
        ),
        (
            1,
            child
                .stderr
                .take()
                .map(|p| Box::new(p) as Box<dyn Read + Send>),
        ),
    ];
    for (index, pipe) in pipes {
        let sender = sender.clone();
        thread::spawn(move || {
            let mut data = Vec::new();
            if let Some(mut pipe) = pipe {
                let _ = pipe.read_to_end(&mut data);
            }
            let _ = sender.send((index, data));
        });
    }
    drop(sender);
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(timed_out());
        }
        thread::sleep(Duration::from_millis(5));
    };
    let mut streams = [Vec::new(), Vec::new()];
    for _ in 0..2 {
        let left = deadline.saturating_duration_since(Instant::now());
        let (index, data) = receiver.recv_timeout(left).map_err(|_| timed_out())?;
        streams[index] = data;
    }
    let [stdout, stderr] = streams;
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

fn stage(source: &Path, directory: &Path) -> io::Result<PathBuf> {
    let source = fs::canonicalize(source)?;
    if !fs::metadata(&source)?.is_file() || access(&source, Access::EXEC_OK).is_err() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "candidate must be an executable file",
        ));
    }
    let mut copy = tempfile::Builder::new()
        .prefix("rivet-")
        .tempfile_in(directory)?;
    io::copy(&mut File::open(&source)?, copy.as_file_mut())?;
    let staged = copy.into_temp_path();
    fs::set_permissions(&staged, Permissions::from_mode(0o700))?;
    let version = run_captured(&staged, "--version", COMMAND_TIMEOUT)?;
    if !version.status.success() {
        let outcome = match version.status.code() {
            Some(code) => format!("returned non-zero exit status {code}"),
            None => format!("died with signal {}", version.status.signal().unwrap_or(0)),
        };
        return Err(io::Error::other(format!(
            "Command '{}' {outcome}.",
            python_command(&staged, "--version")
        )));
    }
    if !version.stdout.starts_with(b"rivet-server ") {
        return Err(invalid("candidate did not identify as rivet-server"));
    }
    staged.keep().map_err(|error| error.error)
}

struct Staged {
    path: PathBuf,
    kept: bool,
}

impl Staged {
    fn new(path: PathBuf) -> Self {
        Self { path, kept: false }
    }

    fn keep(&mut self) {
        self.kept = true;
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if !self.kept {
            let _ = fs::remove_file(&self.path);
        }
    }
}

struct Child {
    binary: PathBuf,
    process: std::process::Child,
    channel: Option<UnixStream>,
}

impl Child {
    fn start(
        binary: &Path,
        listeners: &[TcpListener; 2],
        directory: &Path,
        grace_ms: u64,
        restore: bool,
    ) -> io::Result<Self> {
        let (channel, inherited) = socketpair(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::CLOEXEC,
            None,
        )?;
        let mut channel = UnixStream::from(channel);
        channel.set_read_timeout(Some(READY_TIMEOUT))?;
        channel.set_write_timeout(Some(READY_TIMEOUT))?;
        let descriptors = [
            listeners[0].as_raw_fd(),
            listeners[1].as_raw_fd(),
            inherited.as_raw_fd(),
        ];
        let binds = [listeners[0].local_addr()?, listeners[1].local_addr()?];
        let manifest = directory.join("sessions");
        if restore && manifest.exists() && sessions_pending(&fs::read(&manifest)?)? {
            let version = run_captured(binary, "--handoff-version", COMMAND_TIMEOUT)?;
            if !version.status.success() || strip_python_whitespace(&version.stdout) != b"2" {
                return Err(io::Error::other(
                    "candidate cannot restore established sessions",
                ));
            }
        }
        let mut command = Command::new(binary);
        for (name, value) in handoff_environment(&descriptors, directory, grace_ms, binds, restore)
        {
            command.env(name, value);
        }
        if !restore {
            command.env_remove("RIVET_HANDOFF_RESTORE");
        }
        unsafe {
            command.pre_exec(move || {
                for descriptor in descriptors {
                    fcntl_setfd(BorrowedFd::borrow_raw(descriptor), FdFlags::empty())?;
                }
                Ok(())
            });
        }
        let process = command.spawn()?;
        drop(inherited);
        let ready = await_ready(&mut channel);
        let mut child = Self {
            binary: binary.to_owned(),
            process,
            channel: Some(channel),
        };
        match ready {
            Ok(()) => Ok(child),
            Err(error) => {
                child.stop();
                Err(error)
            }
        }
    }

    fn running(&mut self) -> bool {
        matches!(self.process.try_wait(), Ok(None))
    }

    fn stop(&mut self) {
        if self.running() {
            let _ = kill_process(Pid::from_child(&self.process), Signal::TERM);
        }
        let _ = self.process.wait();
        self.channel = None;
    }

    fn kill(&mut self) {
        if self.running() {
            let _ = self.process.kill();
        }
        let _ = self.process.wait();
    }

    fn drain(&mut self) -> io::Result<bool> {
        let channel = self
            .channel
            .as_mut()
            .ok_or_else(|| io::Error::other("old process left without a handoff checkpoint"))?;
        channel.set_read_timeout(None)?;
        channel.set_write_timeout(None)?;
        match negotiate_drain(channel)? {
            Drain::Retained => Ok(false),
            Drain::Retired { checkpointed } => {
                if !checkpointed {
                    self.process.wait()?;
                }
                self.channel = None;
                Ok(true)
            }
        }
    }
}

struct ControlSocket {
    listener: UnixListener,
    path: PathBuf,
    inode: u64,
}

impl ControlSocket {
    fn bind(path: &Path) -> io::Result<Self> {
        let socket = socket_with(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::CLOEXEC,
            None,
        )?;
        let address = SocketAddrUnix::new(path)?;
        let previous = umask(Mode::from_raw_mode(0o077));
        let bound = bind(&socket, &address);
        umask(previous);
        bound?;
        let inode = fs::metadata(path)?.ino();
        let control = Self {
            listener: UnixListener::from(socket),
            path: path.to_owned(),
            inode,
        };
        listen(&control.listener, 8)?;
        control.listener.set_nonblocking(true)?;
        Ok(control)
    }

    fn accept(&self) -> io::Result<Option<UnixStream>> {
        let mut interest = [PollFd::new(&self.listener, PollFlags::IN)];
        match poll(&mut interest, Some(&ACCEPT_INTERVAL)) {
            Ok(0) | Err(Errno::INTR) => return Ok(None),
            Ok(_) => {}
            Err(error) => return Err(error.into()),
        }
        match self.listener.accept() {
            Ok((connection, _)) => {
                connection.set_nonblocking(false)?;
                Ok(Some(connection))
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
}

impl Drop for ControlSocket {
    fn drop(&mut self) {
        if fs::metadata(&self.path).is_ok_and(|metadata| metadata.ino() == self.inode) {
            let _ = fs::remove_file(&self.path);
        }
    }
}

struct Supervisor {
    listeners: [TcpListener; 2],
    directory: PathBuf,
    grace_ms: u64,
    child: Child,
    relays: Vec<Child>,
}

impl Supervisor {
    fn replace(&mut self, binary: &str) -> io::Result<Value> {
        let mut candidate = Staged::new(stage(Path::new(binary), &self.directory)?);
        let previous = self.child.binary.clone();
        if !self.child.drain()? {
            return Ok(json!({
                "ok": false,
                "detail": "server retained active sessions or could not checkpoint"
            }));
        }
        match Child::start(
            &candidate.path,
            &self.listeners,
            &self.directory,
            self.grace_ms,
            true,
        ) {
            Ok(next) => {
                candidate.keep();
                let retired = std::mem::replace(&mut self.child, next);
                self.relays.push(retired);
                let _ = fs::remove_file(&previous);
                Ok(json!({"ok": true, "pid": self.child.process.id()}))
            }
            Err(error) => {
                let restored = Child::start(
                    &previous,
                    &self.listeners,
                    &self.directory,
                    self.grace_ms,
                    true,
                )?;
                let retired = std::mem::replace(&mut self.child, restored);
                self.relays.push(retired);
                Ok(json!({
                    "ok": false,
                    "detail": format!("previous executable restored: {error}"),
                    "pid": self.child.process.id()
                }))
            }
        }
    }

    fn respond(&mut self, connection: &UnixStream) -> io::Result<Value> {
        connection.set_read_timeout(Some(CONTROL_TIMEOUT))?;
        connection.set_write_timeout(Some(CONTROL_TIMEOUT))?;
        match Request::classify(&read_message(connection)?)? {
            Request::Status => Ok(json!({
                "ok": true,
                "pid": self.child.process.id(),
                "relay_processes": self.relays.len()
            })),
            Request::Replace(binary) => self.replace(&binary),
        }
    }

    fn serve(&mut self, control: &ControlSocket, stop: &AtomicBool) -> Result<(), Error> {
        while !stop.load(Ordering::SeqCst) {
            self.relays.retain_mut(Child::running);
            if let Some(status) = self.child.process.try_wait()? {
                return Err(format!("server exited with status {}", returncode(status)).into());
            }
            let Some(connection) = control.accept()? else {
                continue;
            };
            let reply = self
                .respond(&connection)
                .unwrap_or_else(|error| json!({"ok": false, "detail": error.to_string()}));
            let _ = (&connection).write_all(&encode_message(&reply));
        }
        Ok(())
    }

    fn shutdown(&mut self) {
        self.child.stop();
        for relay in &mut self.relays {
            relay.kill();
        }
    }
}

pub fn supervise(binary: &Path, control: &Path, grace_ms: u64) -> Result<(), Error> {
    let stop = Arc::new(AtomicBool::new(false));
    for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
        signal_hook::flag::register(signal, Arc::clone(&stop))?;
    }
    let work = tempfile::Builder::new()
        .prefix("rivet-handoff-")
        .permissions(Permissions::from_mode(0o700))
        .tempdir()?;
    let directory = work.path().to_owned();
    let bind_setting =
        |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.into());
    let listeners = [
        open_listener(&bind_setting("RIVET_REDIS_BIND", "127.0.0.1:6379"))?,
        open_listener(&bind_setting("RIVET_NATIVE_BIND", "127.0.0.1:6380"))?,
    ];
    let control = ControlSocket::bind(control)?;
    let staged = stage(binary, &directory)?;
    let child = Child::start(&staged, &listeners, &directory, grace_ms, false)?;
    let mut supervisor = Supervisor {
        listeners,
        directory,
        grace_ms,
        child,
        relays: Vec::new(),
    };
    let outcome = supervisor.serve(&control, &stop);
    supervisor.shutdown();
    drop(control);
    drop(supervisor);
    drop(work);
    outcome
}

pub fn resolve(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| {
        let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_owned());
        let beside_existing_parent =
            absolute
                .parent()
                .zip(absolute.file_name())
                .and_then(|(parent, name)| {
                    fs::canonicalize(parent)
                        .ok()
                        .map(|parent| parent.join(name))
                });
        beside_existing_parent.unwrap_or(absolute)
    })
}

pub fn request(action: &str, control: &Path, binary: Option<&Path>) -> Result<bool, Error> {
    let mut connection = UnixStream::connect(control)?;
    connection.set_read_timeout(Some(CLIENT_TIMEOUT))?;
    connection.set_write_timeout(Some(CLIENT_TIMEOUT))?;
    let mut payload = Map::new();
    payload.insert("action".into(), action.into());
    if let Some(binary) = binary {
        let resolved = resolve(binary);
        let text = resolved
            .to_str()
            .ok_or_else(|| format!("{} is not valid UTF-8", resolved.display()))?;
        payload.insert("binary".into(), text.into());
    }
    connection.write_all(&encode_message(&Value::Object(payload)))?;
    let reply = read_message(&connection)?;
    println!("{}", python_json(&reply));
    Ok(reply.get("ok").is_some_and(truthy))
}
