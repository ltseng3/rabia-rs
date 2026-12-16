//! RC01 response transport. Preserve frames and FIFO reply order while
//! amortizing writes over the contiguous ready prefix of a client group.
use super::{ClientResults, MAX_CLIENT_BATCH};
use crate::binary::AppliedValue;
use std::io::{self, IoSlice};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::oneshot::error::TryRecvError;

// Soft per-write target. A single larger value is sent without copying.
// At most 64 reply owners and 128 iovecs are held by this writer.
const TARGET_BYTES: usize = 64 * 1024;

fn header(reply: &AppliedValue) -> ([u8; 9], usize) {
    let mut bytes = [0; 9];
    match reply.as_bytes() {
        None => {
            bytes[..4].copy_from_slice(&1u32.to_be_bytes());
            (bytes, 5)
        }
        Some(value) => {
            let len = value.len() as u32;
            bytes[..4].copy_from_slice(&(5 + len).to_be_bytes());
            bytes[4] = 1;
            bytes[5..].copy_from_slice(&len.to_be_bytes());
            (bytes, 9)
        }
    }
}

fn frame_len(reply: &AppliedValue) -> usize {
    reply.as_bytes().map_or(5, |value| 9 + value.len())
}

async fn flush(
    stream: &mut (impl AsyncWrite + Unpin),
    replies: &[AppliedValue],
) -> io::Result<()> {
    let mut headers = [([0u8; 9], 0usize); MAX_CLIENT_BATCH];
    for (out, reply) in headers.iter_mut().zip(replies) {
        *out = header(reply);
    }
    let mut slices = [IoSlice::new(&[]); 2 * MAX_CLIENT_BATCH];
    let mut count = 0;
    for ((head, len), reply) in headers.iter().zip(replies) {
        slices[count] = IoSlice::new(&head[..*len]);
        count += 1;
        if let Some(value) = reply.as_bytes()
            && !value.is_empty()
        {
            slices[count] = IoSlice::new(value);
            count += 1;
        }
    }
    let mut remaining = &mut slices[..count];
    while !remaining.is_empty() {
        let n = stream.write_vectored(remaining).await?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        IoSlice::advance_slices(&mut remaining, n);
    }
    Ok(())
}

pub(super) async fn write_group(
    stream: &mut (impl AsyncWrite + Unpin),
    results: ClientResults,
) -> io::Result<()> {
    let mut pending = Vec::with_capacity(results.len());
    let mut bytes = 0;
    for mut recv in results {
        let reply = match recv.try_recv() {
            Ok(reply) => reply,
            Err(TryRecvError::Empty) => {
                // Never wait for another chunk while holding ready replies.
                flush(stream, &pending).await?;
                pending.clear();
                bytes = 0;
                recv.await.map_err(io::Error::other)?
            }
            Err(TryRecvError::Closed) => {
                flush(stream, &pending).await?;
                return Err(io::Error::other(TryRecvError::Closed));
            }
        };
        let size = frame_len(&reply);
        if !pending.is_empty() && bytes + size > TARGET_BYTES {
            flush(stream, &pending).await?;
            pending.clear();
            bytes = 0;
        }
        pending.push(reply);
        bytes += size;
        if bytes >= TARGET_BYTES {
            flush(stream, &pending).await?;
            pending.clear();
            bytes = 0;
        }
    }
    flush(stream, &pending).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binary::{self, ApplicationStore, BinaryOperation};
    use crate::payload::SharedPayload;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::AsyncReadExt;
    use tokio::sync::oneshot;

    // Model short vectored writes, including splits inside headers and values.
    #[derive(Default)]
    struct Sink {
        bytes: Vec<u8>,
        calls: usize,
        limit: usize,
    }

    impl AsyncWrite for Sink {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            let n = bytes.len().min(self.limit);
            self.bytes.extend_from_slice(&bytes[..n]);
            self.calls += 1;
            Poll::Ready(Ok(n))
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            slices: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            self.calls += 1;
            let mut written = 0;
            for slice in slices {
                let n = slice.len().min(self.limit - written);
                self.bytes.extend_from_slice(&slice[..n]);
                written += n;
                if written == self.limit {
                    break;
                }
            }
            Poll::Ready(Ok(written))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn replies(values: &[Option<Vec<u8>>]) -> Vec<AppliedValue> {
        let mut store = ApplicationStore::default();
        let mut result = Vec::new();
        for value in values {
            let key = vec![0, 255];
            let operations = match value {
                Some(value) => vec![
                    BinaryOperation::Put {
                        key: key.clone(),
                        value: value.clone(),
                    },
                    BinaryOperation::Delete { key },
                ],
                None => vec![BinaryOperation::Get { key }],
            };
            let body = binary::encode(&operations, MAX_CLIENT_BATCH).unwrap();
            let body = SharedPayload::from_vec(body, binary::MAX_BATCH_BYTES).unwrap();
            let mut last = None;
            store.binary(&body, |reply| last = Some(reply));
            result.push(last.unwrap());
        }
        result
    }

    fn expected(values: &[Option<Vec<u8>>]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for value in values {
            match value {
                None => bytes.extend_from_slice(&[0, 0, 0, 1, 0]),
                Some(value) => {
                    bytes.extend_from_slice(&(5 + value.len() as u32).to_be_bytes());
                    bytes.push(1);
                    bytes.extend_from_slice(&(value.len() as u32).to_be_bytes());
                    bytes.extend_from_slice(value);
                }
            }
        }
        bytes
    }

    fn ready(values: &[Option<Vec<u8>>]) -> ClientResults {
        replies(values)
            .into_iter()
            .map(|reply| {
                let (tx, rx) = oneshot::channel();
                tx.send(reply).unwrap();
                rx
            })
            .collect()
    }

    #[tokio::test]
    async fn full_small_group_uses_one_vectored_write() {
        let values = vec![Some(vec![7; 8]); MAX_CLIENT_BATCH];
        let mut sink = Sink {
            limit: usize::MAX,
            ..Sink::default()
        };
        write_group(&mut sink, ready(&values)).await.unwrap();
        assert_eq!(sink.bytes, expected(&values));
        assert_eq!(sink.calls, 1);
    }

    #[tokio::test]
    async fn exact_frames_survive_short_writes_and_large_values() {
        let values = [
            None,
            Some(vec![]),
            Some(vec![0, 255, 1]),
            Some(vec![128; TARGET_BYTES + 1]),
            None,
            Some(vec![7; 8]),
        ];
        let mut sink = Sink {
            limit: 7,
            ..Sink::default()
        };
        write_group(&mut sink, ready(&values)).await.unwrap();
        assert_eq!(sink.bytes, expected(&values));
        assert!(sink.calls > 1);
    }

    #[tokio::test]
    async fn ready_prefix_flushes_before_waiting_for_next_reply() {
        let (mut writer, mut reader) = tokio::io::duplex(128);
        let mut results = ready(&[Some(vec![1, 2])]);
        let (tx, rx) = oneshot::channel();
        results.push(rx);
        let task = tokio::spawn(async move { write_group(&mut writer, results).await });
        let first = expected(&[Some(vec![1, 2])]);
        let mut observed = vec![0; first.len()];
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            reader.read_exact(&mut observed),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(observed, first);
        tx.send(replies(&[None]).pop().unwrap()).unwrap();
        let mut tail = Vec::new();
        reader.read_to_end(&mut tail).await.unwrap();
        task.await.unwrap().unwrap();
        assert_eq!(tail, expected(&[None]));
    }

    #[tokio::test]
    async fn zero_write_fails_without_spinning() {
        let mut sink = Sink::default();
        let error = write_group(&mut sink, ready(&[None])).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
    }
}
