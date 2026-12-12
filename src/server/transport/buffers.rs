use bytes::{BufMut, BytesMut};
use std::{
    cell::RefCell,
    future::{Future, poll_fn},
    io,
    pin::pin,
    task::Poll,
};
use tokio::io::{AsyncRead, AsyncReadExt};

const QUERY_CHUNK: usize = 16 * 1024;
thread_local! {
    static SPARE: RefCell<Option<BytesMut>> = const { RefCell::new(None) };
}

fn release(buffer: &mut BytesMut) {
    let mut unused = std::mem::take(buffer);
    unused.clear();
    if (QUERY_CHUNK / 2..=QUERY_CHUNK * 2).contains(&unused.capacity()) {
        SPARE.with(|slot| {
            let mut spare = slot.borrow_mut();
            if spare
                .as_ref()
                .is_none_or(|v| v.capacity() < unused.capacity())
            {
                *spare = Some(unused);
            }
        });
    }
}

#[derive(Default)]
pub(super) struct Query {
    private: bool,
}

impl Query {
    pub(super) fn prepare(&mut self, input: &mut BytesMut) {
        if !input.is_empty() {
            self.private = true;
            input.reserve(QUERY_CHUNK.saturating_sub(input.len()));
        } else if self.private {
            input.reserve(QUERY_CHUNK);
        } else {
            release(input);
        }
    }
    pub(super) fn trim(&mut self, input: &mut BytesMut) {
        if input.is_empty() {
            self.private = false;
            release(input);
        } else if input.capacity() > QUERY_CHUNK * 2 && input.len() < input.capacity() / 2 {
            let mut smaller = BytesMut::with_capacity(input.len().max(QUERY_CHUNK));
            smaller.extend_from_slice(input);
            *input = smaller;
        }
    }
    pub(super) async fn read(
        &self,
        stream: &mut (impl AsyncRead + Unpin),
        input: &mut BytesMut,
    ) -> io::Result<usize> {
        if self.private {
            return stream.read_buf(&mut input.limit(8192)).await;
        }
        poll_fn(|cx| {
            let mut buffer = SPARE.with_borrow_mut(Option::take).unwrap_or_default();
            buffer.reserve(QUERY_CHUNK);
            let result = {
                let mut limited = (&mut buffer).limit(8192);
                pin!(stream.read_buf(&mut limited)).poll(cx)
            };
            match result {
                Poll::Ready(Ok(n)) if n > 0 => {
                    *input = buffer;
                    Poll::Ready(Ok(n))
                }
                other => {
                    release(&mut buffer);
                    other
                }
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn private_partial_input_survives_reclamation_and_reuse() {
        use tokio::io::AsyncWriteExt;
        let mut query = Query::default();
        let (mut rx, mut tx) = tokio::io::duplex(4096);
        let mut input = BytesMut::new();
        query.prepare(&mut input);
        tx.write_all(b"abc").await.unwrap();
        query.read(&mut rx, &mut input).await.unwrap();
        query.prepare(&mut input);
        input.reserve(128 * 1024);
        query.trim(&mut input);
        assert_eq!(&input[..], b"abc");
        assert!(input.capacity() <= QUERY_CHUNK);
        tx.write_all(b"def").await.unwrap();
        query.read(&mut rx, &mut input).await.unwrap();
        assert_eq!(&input[..], b"abcdef");
        input.clear();
        query.trim(&mut input);
        assert_eq!(input.capacity(), 0);
        tx.write_all(b"next").await.unwrap();
        Query::default().read(&mut rx, &mut input).await.unwrap();
        assert_eq!(&input[..], b"next");
    }
}
