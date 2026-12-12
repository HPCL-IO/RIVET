use bytes::Bytes;
use std::io::{self, Write};
use tokio::sync::mpsc;

const CHUNK: usize = 256 * 1024;

pub(super) enum Part {
    Data(Bytes),
    End(io::Result<()>),
}

pub(super) struct Transfer(pub mpsc::Receiver<Part>);

struct Writer {
    buffer: Vec<u8>,
    sink: mpsc::Sender<Part>,
}

impl Write for Writer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let count = data.len().min(CHUNK - self.buffer.len());
        self.buffer.extend_from_slice(&data[..count]);
        if self.buffer.len() == CHUNK {
            self.flush()?;
        }
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            let data = std::mem::replace(&mut self.buffer, Vec::with_capacity(CHUNK));
            self.sink
                .blocking_send(Part::Data(data.into()))
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "replication link closed")
                })?;
        }
        Ok(())
    }
}

impl Transfer {
    pub(super) fn start(
        f: impl FnOnce(&mut dyn Write) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        let (sink, input) = mpsc::channel(4);
        std::thread::Builder::new()
            .name("replication-writer".into())
            .spawn(move || {
                let mut out = Writer {
                    buffer: Vec::with_capacity(CHUNK),
                    sink,
                };
                let result = f(&mut out).and_then(|_| out.flush());
                let _ = out.sink.blocking_send(Part::End(result));
            })?;
        Ok(Self(input))
    }
}
