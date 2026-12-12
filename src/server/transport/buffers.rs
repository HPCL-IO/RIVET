use bytes::{BufMut, BytesMut};
use std::{
    cell::RefCell,
    future::{Future, poll_fn},
    io,
    pin::pin,
    task::Poll,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::{Semaphore, SemaphorePermit},
};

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
    planned: bool,
    reservation: Option<SemaphorePermit<'static>>,
}

impl Query {
    pub(super) fn prepare(&mut self, input: &mut BytesMut) {
        if !input.is_empty() {
            // Leave a full read buffer after the first split, even when
            // another connection already retained part of the shared slab.
            let target = if self.private {
                QUERY_CHUNK
            } else {
                QUERY_CHUNK * 2
            };
            self.private = true;
            input.reserve(target.saturating_sub(input.len()));
        } else if self.private {
            // A fragmented request leaves this connection with its own tail.
            // Keep consuming it even while a stored value owns the prefix.
            if input.capacity() < QUERY_CHUNK / 2 {
                input.reserve(QUERY_CHUNK);
            }
        } else {
            release(input);
        }
    }
    // Limit speculative allocations independently of the actual input volume.
    pub(super) fn reserve_bulk(&mut self, input: &mut BytesMut, limit: usize) {
        static BUDGET: Semaphore = Semaphore::const_new(64 << 20);
        if input.is_empty() {
            self.reservation = None;
            self.planned = false;
        } else if !self.planned
            && input.len() < (1 << 20)
            && let Some(end) = super::wire::pending_bulk(input)
        {
            self.planned = true;
            let size = end.min(1 << 20).next_power_of_two().min(limit);
            if size > input.capacity()
                && let Ok(permit) = BUDGET.try_acquire_many(size as u32)
            {
                input.reserve(size - input.len());
                self.reservation = Some(permit);
            }
        }
    }

    pub(super) fn trim(&mut self, input: &mut BytesMut) {
        self.reservation = None;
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
            // A previous field may still own the prefix. Use the remaining half
            // before replacing the allocation on the next tiny request.
            if buffer.capacity() < QUERY_CHUNK / 2 {
                buffer.reserve(QUERY_CHUNK);
            }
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
    async fn retained_fields_share_the_unused_tail_after_fragmentation() {
        for private in [false, true] {
            let mut query = Query {
                private,
                ..Default::default()
            };
            let mut input = BytesMut::new();
            let mut values = Vec::new();
            for _ in 0..64 {
                query.prepare(&mut input);
                let mut data = &b"12345678"[..];
                assert_eq!(query.read(&mut data, &mut input).await.unwrap(), 8);
                values.push(input.split_to(8).freeze());
            }
            for pair in values.windows(2) {
                assert_eq!(pair[0].as_ptr().wrapping_add(8), pair[1].as_ptr());
            }
        }
    }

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
