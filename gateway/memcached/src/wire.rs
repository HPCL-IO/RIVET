use rivet_wire::tls::Stream;
use std::{io, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::timeout,
};

pub const IDLE: Duration = Duration::from_secs(90);
const READ_CHUNK: usize = 64 << 10;
const WRITE_THRESHOLD: usize = 64 << 10;

pub struct Wire {
    stream: Box<dyn Stream>,
    input: Vec<u8>,
    start: usize,
    output: Vec<u8>,
}

async fn idle_bounded<T>(work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    timeout(IDLE, work)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "client timed out"))?
}

impl Wire {
    pub fn new(stream: Box<dyn Stream>) -> Self {
        Self {
            stream,
            input: Vec::with_capacity(READ_CHUNK),
            start: 0,
            output: Vec::with_capacity(WRITE_THRESHOLD),
        }
    }

    fn buffered(&self) -> &[u8] {
        &self.input[self.start..]
    }

    fn consume(&mut self, count: usize) -> Vec<u8> {
        let taken = self.input[self.start..self.start + count].to_vec();
        self.start += count;
        taken
    }

    async fn fill(&mut self) -> io::Result<usize> {
        self.flush().await?;
        if self.start > 0 {
            self.input.drain(..self.start);
            self.start = 0;
        }
        self.input.reserve(READ_CHUNK);
        let Self { stream, input, .. } = self;
        idle_bounded(stream.read_buf(input)).await
    }

    pub async fn read_byte(&mut self) -> io::Result<Option<u8>> {
        if self.buffered().is_empty() && self.fill().await? == 0 {
            return Ok(None);
        }
        Ok(Some(self.consume(1)[0]))
    }

    pub async fn read_line(&mut self, limit: usize) -> io::Result<Vec<u8>> {
        let mut scanned = 0;
        loop {
            let window = self.buffered().len().min(limit);
            if let Some(end) = self.buffered()[scanned..window]
                .iter()
                .position(|b| *b == b'\n')
            {
                return Ok(self.consume(scanned + end + 1));
            }
            if window == limit {
                return Ok(self.consume(limit));
            }
            scanned = window;
            if self.fill().await? == 0 {
                let rest = self.buffered().len();
                return Ok(self.consume(rest));
            }
        }
    }

    pub async fn read_exact(&mut self, count: usize) -> io::Result<Vec<u8>> {
        while self.buffered().len() < count {
            if self.fill().await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        Ok(self.consume(count))
    }

    pub async fn write(&mut self, data: &[u8]) -> io::Result<()> {
        self.output.extend_from_slice(data);
        if self.output.len() >= WRITE_THRESHOLD {
            self.flush().await?;
        }
        Ok(())
    }

    pub async fn flush(&mut self) -> io::Result<()> {
        if self.output.is_empty() {
            return Ok(());
        }
        let Self { stream, output, .. } = self;
        idle_bounded(async {
            stream.write_all(output).await?;
            stream.flush().await
        })
        .await?;
        output.clear();
        Ok(())
    }

    pub async fn close(mut self) {
        if self.flush().await.is_ok() {
            let _ = idle_bounded(self.stream.shutdown()).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn lines_are_bounded_like_buffered_readline() {
        runtime().block_on(async {
            let (client, server) = duplex(1 << 20);
            let mut wire = Wire::new(Box::new(server));
            let (mut reader, mut writer) = tokio::io::split(client);
            writer.write_all(b"get a\r\nabcdefgh\nlast").await.unwrap();
            writer.shutdown().await.unwrap();
            assert_eq!(wire.read_byte().await.unwrap(), Some(b'g'));
            assert_eq!(wire.read_line(100).await.unwrap(), b"et a\r\n");
            assert_eq!(wire.read_line(4).await.unwrap(), b"abcd");
            assert_eq!(wire.read_line(100).await.unwrap(), b"efgh\n");
            assert_eq!(wire.read_exact(2).await.unwrap(), b"la");
            assert!(wire.read_exact(3).await.is_err());
            assert_eq!(wire.read_line(100).await.unwrap(), b"st");
            assert_eq!(wire.read_byte().await.unwrap(), None);
            wire.write(b"END\r\n").await.unwrap();
            wire.close().await;
            let mut echoed = Vec::new();
            reader.read_to_end(&mut echoed).await.unwrap();
            assert_eq!(echoed, b"END\r\n");
        });
    }
}
