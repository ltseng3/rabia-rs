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

async fn flush(stream: &mut (impl AsyncWrite + Unpin), replies: &[AppliedValue]) -> io::Result<()> {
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

    // Drive actual ordered results through the positional pairing helper,
    // oneshot delivery and the unchanged ready-prefix writer. Overwrite
    // each stored value before delivery; replies must own their old bytes.
    #[tokio::test]
    async fn owned_point_replies_survive_overwrite_and_short_writes() {
        use crate::PeerId;
        use crate::application_reply::pair_replies;
        use crate::batch::BatchId;
        use crate::request::RequestId;
        use crate::v16_application::{
            Limits, OrderedApplication, OwnedPoint, PointAction, PointInstalled, PointKey,
            PointValue,
        };

        let mut application = OrderedApplication::new(Limits {
            scan_entries: 1,
            delete_entries: 1,
            response_bytes: 8192,
            change_bytes: 16384,
        });
        let mut values = vec![None];
        let mut replies = Vec::new();
        let mut slot = 0u64;
        let mut execute = |action: PointAction| {
            let mut points = [Some(OwnedPoint {
                key: PointKey::Scalar([0, 255, 0, 7]),
                action,
            })];
            let id = BatchId::new(
                PeerId(0),
                RequestId {
                    client: 1,
                    sequence: 0,
                },
                slot,
            );
            let PointInstalled::Applied { mut results, .. } = application
                .install_owned_point_slot(slot, Some(id), &mut points, &[], crate::MAX_BATCH, true)
                .unwrap()
            else {
                panic!("expected executed slot");
            };
            slot += 1;
            assert!(points[0].is_none());
            results.pop().unwrap().unwrap().value
        };
        replies.push(AppliedValue::from_point(execute(PointAction::Get)));
        for size in [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 4096] {
            let bytes: Vec<u8> = (0..size).map(|i| (i * 37 + size) as u8).collect();
            assert!(execute(PointAction::put_bytes(&bytes, 4096).unwrap()).is_none());
            let response = execute(PointAction::Get);
            assert_eq!(matches!(response, Some(PointValue::Inline(_))), size <= 8);
            assert_eq!(
                response.as_ref().map(PointValue::as_slice),
                Some(bytes.as_slice())
            );
            let reply = AppliedValue::from_point(response);
            if size == 8 {
                assert_eq!(
                    reply.scalar(),
                    Some(crate::kv::Response::Value(Some(u64::from_be_bytes(
                        bytes.as_slice().try_into().unwrap()
                    ))))
                );
            } else {
                assert!(reply.scalar().is_none());
            }
            replies.push(reply);
            values.push(Some(bytes.clone()));

            // Both replacement and delete have a logically present
            // previous value (even for the empty value).
            let previous = execute(PointAction::put_bytes(&[99], 4096).unwrap());
            assert_eq!(matches!(previous, Some(PointValue::Inline(_))), size <= 8);
            replies.push(AppliedValue::from_point(previous));
            values.push(Some(bytes));
            let deleted = execute(PointAction::Delete);
            assert_eq!(deleted.as_ref().map(PointValue::as_slice), Some(&[99][..]));
            replies.push(AppliedValue::from_point(deleted));
            values.push(Some(vec![99]));
        }
        assert!(execute(PointAction::Get).is_none());
        assert!(replies.len() <= MAX_CLIENT_BATCH);

        let (senders, results): (Vec<_>, ClientResults) =
            (0..replies.len()).map(|_| oneshot::channel()).unzip();
        let mut pairs = pair_replies(senders, replies).unwrap();
        let (first_tx, first_reply) = pairs.next().unwrap();
        first_tx.send(first_reply).unwrap();
        // Use the actual positional receiver list. The writer must send the
        // first ready frame while every later receiver is still pending.
        let (mut writer, mut reader) = tokio::io::duplex(13);
        let task = tokio::spawn(async move { write_group(&mut writer, results).await });
        let mut first = [0; 5];
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            reader.read_exact(&mut first),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(first.as_slice(), expected(&[None]).as_slice());
        for (tx, reply) in pairs {
            tx.send(reply).unwrap();
        }
        let mut observed = first.to_vec();
        reader.read_to_end(&mut observed).await.unwrap();
        task.await.unwrap().unwrap();
        assert_eq!(observed, expected(&values));

        // Exercise the short vectored-write sink with all inline lengths,
        // presence, and a heap value larger than the write target.
        let values = [
            None,
            Some(vec![]),
            Some(vec![0, 255, 1]),
            Some(vec![8; 8]),
            Some(vec![9; TARGET_BYTES + 1]),
        ];
        let results = values
            .iter()
            .map(|value| {
                let response = value.as_ref().map(|bytes| {
                    match PointAction::put_bytes(bytes, TARGET_BYTES + 1).unwrap() {
                        PointAction::PutInline(value) => PointValue::Inline(value),
                        PointAction::Put(value) => PointValue::Heap(value),
                        _ => panic!("expected a Put"),
                    }
                });
                let (tx, rx) = oneshot::channel();
                tx.send(AppliedValue::from_point(response)).unwrap();
                rx
            })
            .collect();
        let mut sink = Sink {
            limit: 7,
            ..Sink::default()
        };
        write_group(&mut sink, results).await.unwrap();
        assert_eq!(sink.bytes, expected(&values));
        assert!(sink.calls > 1);
    }

    #[tokio::test]
    async fn zero_write_fails_without_spinning() {
        let mut sink = Sink::default();
        let error = write_group(&mut sink, ready(&[None])).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
    }
}
