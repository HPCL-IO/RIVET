use std::{
    io::{self, BufReader, Read, Write},
    net::{Shutdown, TcpStream, ToSocketAddrs},
    thread,
};

use bytes::{Bytes, BytesMut};

use super::{
    Command, Item, MAGIC, Operation, Request, Response, append_request, decode_response,
    encode_request, frame_length, invalid, request_size,
};

const COALESCE: usize = 64 * 1024;

/// A synchronous, ordered RVT/2 connection. Server failures remain typed in each response.
pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    outbound: Vec<u8>,
    next_id: u64,
    closed: bool,
}

impl Client {
    pub fn connect(address: impl ToSocketAddrs) -> io::Result<Self> {
        let stream = TcpStream::connect(address)?;
        stream.set_nodelay(true)?;
        Self::from_stream(stream)
    }

    /// Takes ownership of a connected socket and sends the preface.
    /// Socket options, including read and write timeouts, are preserved.
    pub fn from_stream(mut stream: TcpStream) -> io::Result<Self> {
        let reader = BufReader::new(stream.try_clone()?);
        stream.write_all(MAGIC)?;
        Ok(Self {
            reader,
            writer: stream,
            outbound: Vec::new(),
            next_id: 1,
            closed: false,
        })
    }

    pub fn request(&mut self, request: &Request) -> io::Result<Response> {
        self.ensure_open()?;
        self.outbound.clear();
        encode_request(request, &mut self.outbound)?;
        let result = self
            .writer
            .write_all(&self.outbound)
            .and_then(|_| receive(&mut self.reader, request));
        self.complete(result)
    }

    /// Sends requests in order and drains replies concurrently, including on small socket buffers.
    pub fn pipeline(&mut self, requests: &[Request]) -> io::Result<Vec<Response>> {
        self.ensure_open()?;
        match requests {
            [] => return Ok(Vec::new()),
            [one] => return self.request(one).map(|reply| vec![reply]),
            _ => {}
        }
        let sizes = requests
            .iter()
            .map(request_size)
            .collect::<io::Result<Vec<_>>>()?;
        let writer = &self.writer;
        let reader = &mut self.reader;
        let outbound = &mut self.outbound;
        let result = thread::scope(|scope| -> io::Result<Vec<Response>> {
            let sending = thread::Builder::new().spawn_scoped(scope, || {
                let result = send_pipeline(writer, requests, &sizes, outbound);
                if result.is_err() {
                    let _ = writer.shutdown(Shutdown::Both);
                }
                result
            })?;
            let replies = requests
                .iter()
                .map(|request| receive(reader, request))
                .collect::<io::Result<Vec<_>>>();
            if replies.is_err() {
                let _ = writer.shutdown(Shutdown::Both);
            }
            let sent = sending
                .join()
                .map_err(|_| io::Error::other("RVT/2 writer stopped"))?;
            match (replies, sent) {
                (Err(e), Err(w)) if e.kind() == io::ErrorKind::UnexpectedEof => Err(w),
                (Err(e), _) | (_, Err(e)) => Err(e),
                (Ok(replies), Ok(())) => Ok(replies),
            }
        });
        self.complete(result)
    }

    pub fn auth(
        &mut self,
        database: u16,
        user: impl Into<Bytes>,
        password: impl Into<Bytes>,
    ) -> io::Result<Response> {
        self.command(
            database,
            Command::Auth {
                user: user.into(),
                password: password.into(),
            },
        )
    }

    /// Runs an atomic batch. Pass an empty item vector to query the database epoch.
    /// Execute atomically on a local cluster. The epoch and revisions are cluster-wide.
    pub fn cluster_batch(&mut self, epoch: Bytes, items: Vec<Item>) -> io::Result<Response> {
        self.command(0, Command::ClusterBatch { epoch, items })
    }

    pub fn batch(&mut self, database: u16, epoch: Bytes, items: Vec<Item>) -> io::Result<Response> {
        self.command(database, Command::Batch { epoch, items })
    }

    pub fn get(&mut self, database: u16, key: impl Into<Bytes>) -> io::Result<Response> {
        self.batch(
            database,
            Bytes::new(),
            vec![Item {
                key: key.into(),
                expected: None,
                op: Operation::Get,
            }],
        )
    }

    pub fn put(
        &mut self,
        database: u16,
        key: impl Into<Bytes>,
        value: impl Into<Bytes>,
    ) -> io::Result<Response> {
        self.batch(
            database,
            Bytes::new(),
            vec![Item {
                key: key.into(),
                expected: None,
                op: Operation::Put(value.into()),
            }],
        )
    }

    fn command(&mut self, database: u16, command: Command) -> io::Result<Response> {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        self.request(&Request {
            id,
            database,
            command,
        })
    }

    fn ensure_open(&self) -> io::Result<()> {
        if self.closed {
            Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "RVT/2 connection is closed",
            ))
        } else {
            Ok(())
        }
    }

    fn complete<T>(&mut self, result: io::Result<T>) -> io::Result<T> {
        if result.is_err() {
            self.closed = true;
            let _ = self.writer.shutdown(Shutdown::Both);
        }
        if self.outbound.capacity() > 4 * COALESCE {
            self.outbound = Vec::new();
        }
        result
    }
}

fn send_pipeline(
    mut writer: &TcpStream,
    requests: &[Request],
    sizes: &[usize],
    outbound: &mut Vec<u8>,
) -> io::Result<()> {
    outbound.clear();
    for (request, &size) in requests.iter().zip(sizes) {
        if !outbound.is_empty() && outbound.len() + size > COALESCE {
            writer.write_all(outbound)?;
            outbound.clear();
        }
        append_request(request, size, outbound);
    }
    writer.write_all(outbound)
}

/// Exchanges one request on a blocking stream after its RVT/2 preface.
/// Close the stream on an I/O or protocol error.
pub fn exchange<S: Read + Write>(io: &mut S, request: &Request) -> io::Result<Response> {
    let mut frame = Vec::new();
    encode_request(request, &mut frame)?;
    io.write_all(&frame)?;
    io.flush()?;
    receive(io, request)
}

fn receive(reader: &mut impl Read, request: &Request) -> io::Result<Response> {
    let mut prefix = [0; 4];
    reader.read_exact(&mut prefix)?;
    let size = frame_length(&prefix)?.ok_or_else(invalid)?;
    let mut frame = BytesMut::zeroed(size);
    frame[..4].copy_from_slice(&prefix);
    reader.read_exact(&mut frame[4..])?;
    let reply = decode_response(&mut frame)?.ok_or_else(invalid)?;
    if reply.id != request.id {
        return Err(invalid());
    }
    let count = match &request.command {
        Command::Auth { .. } => 0,
        Command::Batch { items, .. } | Command::ClusterBatch { items, .. } => items.len(),
    };
    match &reply.result {
        Ok(results) if results.len() != count => Err(invalid()),
        Err(failure) if failure.index != usize::MAX && failure.index >= count => Err(invalid()),
        _ => Ok(reply),
    }
}
