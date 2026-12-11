use std::io::{self, ErrorKind};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};

use io_uring::{IoUring, Probe, opcode, types};

pub struct RingSender {
    source: IoUring,
    destination: OwnedFd,
    usable: bool,
}

pub struct RingReceiver(IoUring);

pub fn channel() -> io::Result<(RingSender, RingReceiver)> {
    let source = IoUring::new(8)?;
    let mut probe = Probe::new();
    source.submitter().register_probe(&mut probe)?;
    if !probe.is_supported(opcode::MsgRingData::CODE) {
        return Err(io::Error::new(
            ErrorKind::Unsupported,
            "kernel lacks IORING_OP_MSG_RING",
        ));
    }
    let receiver = IoUring::new(64)?;
    let destination = receiver.as_fd().try_clone_to_owned()?;
    Ok((
        RingSender {
            source,
            destination,
            usable: true,
        },
        RingReceiver(receiver),
    ))
}

fn next_completion(ring: &mut IoUring) -> io::Result<io_uring::cqueue::Entry> {
    loop {
        if let Some(entry) = ring.completion().next() {
            return Ok(entry);
        }
        match ring.submit_and_wait(1) {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}

impl RingSender {
    pub fn notify(&mut self, revision: crate::Revision) -> io::Result<()> {
        if !self.usable {
            return Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "ring requires reopening",
            ));
        }
        let op =
            opcode::MsgRingData::new(types::Fd(self.destination.as_raw_fd()), 0, revision, None)
                .build();
        unsafe { self.source.submission().push(&op) }
            .map_err(|_| io::Error::new(ErrorKind::WouldBlock, "submission queue full"))?;
        let completion = next_completion(&mut self.source).inspect_err(|_| self.usable = false)?;
        if completion.result() < 0 {
            return Err(io::Error::from_raw_os_error(-completion.result()));
        }
        Ok(())
    }
}

impl RingReceiver {
    pub fn wait(&mut self) -> io::Result<crate::Revision> {
        next_completion(&mut self.0).map(|entry| entry.user_data())
    }
}
