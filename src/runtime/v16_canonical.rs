//! Private canonical TCP fixture, not a production serving activation.
//! Reuses the actual peer workers, Orderer, Merger and global application
//! queue. Optional repacking uses a bounded, serially committed window.
use super::*;
use crate::MAX_BATCH;
use crate::application_reply::PositionCursor;
use crate::v16_policy::{
    CanonicalApplication, DeferredOrigin, NonOriginInstall, OriginInstall, PendingOriginResults,
    Policy, PreparedOrigin, UnassignedOrigin,
};
use crate::v16_reply_budget::{OriginReplies, ReplyBudget, ReserveError};
use crate::v16_wire::{RepackPlan, WireError, exact_vec};
use std::sync::Mutex;
use tokio::io::AsyncWrite;

const CLIENT_MAGIC: &[u8; 6] = b"\0\0R16C";

pub(super) struct Group {
    admitted: UnassignedOrigin,
    reply: oneshot::Sender<OriginReplies>,
    encoder: Option<mpsc::OwnedPermit<EncodeWork>>,
    credit: AdmissionCredit,
    count: usize,
    queued: Option<Instant>,
}

pub(super) struct Pending {
    prepared: PreparedOrigin,
    reply: oneshot::Sender<OriginReplies>,
    encoder: Option<mpsc::OwnedPermit<EncodeWork>>,
    // Admission capacity is held until the group has actually executed.
    _credit: Option<AdmissionCredit>,
}

pub(super) struct EncodeWork {
    work: PendingOriginResults,
    reply: oneshot::Sender<OriginReplies>,
    queued: Option<Instant>,
}

pub(super) fn run_encoder(mut rx: mpsc::Receiver<EncodeWork>) -> io::Result<()> {
    while let Some(item) = rx.blocking_recv() {
        if let Some(queued) = item.queued {
            eprintln!(
                "rabia_canonical_encoder queue_ns={}",
                queued.elapsed().as_nanos()
            );
        }
        let OriginInstall::Applied { replies, .. } = item.work.encode() else {
            return Err(invalid("encoder received replay"));
        };
        let _ = item.reply.send(replies);
    }
    Err(invalid("canonical encoder stopped"))
}

pub(super) type PendingMap = Arc<Mutex<BTreeMap<BatchId, Pending>>>;

pub(super) fn pending_map() -> PendingMap {
    Arc::new(Mutex::new(BTreeMap::new()))
}

#[derive(Clone)]
pub(super) struct Ingress {
    input: mpsc::Sender<Group>,
    encoder: Option<mpsc::Sender<EncodeWork>>,
    operations: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    retained: Arc<BytePool>,
    budget: Arc<ReplyBudget>,
    value_pool: Option<Arc<BytePool>>,
    policy: Policy,
    metrics: Arc<Metrics>,
}

enum Refusal {
    Busy,
    TooLarge,
}

impl Ingress {
    pub(super) fn new(
        admission: &Admission,
        input: mpsc::Sender<Group>,
        policy: Policy,
        budget: Arc<ReplyBudget>,
        value_pool: Option<Arc<BytePool>>,
        encoder: Option<mpsc::Sender<EncodeWork>>,
    ) -> Self {
        Self {
            input,
            encoder,
            operations: admission.credits.clone(),
            bytes: admission.bytes.clone(),
            retained: admission.retained.clone(),
            budget,
            value_pool,
            policy,
            metrics: admission.metrics.clone(),
        }
    }

    fn try_submit(
        &self,
        body: SharedPayload,
    ) -> io::Result<Result<oneshot::Receiver<OriginReplies>, Refusal>> {
        let count = self
            .policy
            .validate_binary(body.as_slice())
            .map_err(|_| invalid("invalid canonical group"))?;
        let refuse = |kind| {
            self.metrics
                .rejected_ops
                .fetch_add(count as u64, Ordering::Relaxed);
            Ok(Err(kind))
        };
        let Ok(operations) = self.operations.clone().try_acquire_many_owned(count as u32) else {
            return refuse(Refusal::Busy);
        };
        let Ok(bytes) = self
            .bytes
            .clone()
            .try_acquire_many_owned((4 + body.as_slice().len()) as u32)
        else {
            return refuse(Refusal::Busy);
        };
        let input = match self.input.try_reserve() {
            Ok(input) => input,
            Err(mpsc::error::TrySendError::Full(_)) => return refuse(Refusal::Busy),
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(invalid("ordering stopped")),
        };
        // Reserve the actual downstream queue slot before ordering.
        // An accepted group can never block apply on encoder capacity.
        let encoder = match &self.encoder {
            Some(sender) => match sender.clone().try_reserve_owned() {
                Ok(permit) => Some(permit),
                Err(mpsc::error::TrySendError::Full(_)) => return refuse(Refusal::Busy),
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    return Err(invalid("canonical encoder stopped"));
                }
            },
            None => None,
        };
        let admitted = match UnassignedOrigin::admit_with_pool(
            self.policy,
            &self.budget,
            body,
            self.value_pool.as_ref(),
        ) {
            Ok(admitted) => admitted,
            Err(ReserveError::Busy | ReserveError::Allocation) => return refuse(Refusal::Busy),
            Err(ReserveError::TooLarge) => return refuse(Refusal::TooLarge),
            Err(_) => return Err(invalid("canonical admission validation disagrees")),
        };
        let (reply, receiver) = oneshot::channel();
        input.send(Group {
            admitted,
            reply,
            encoder,
            credit: AdmissionCredit {
                _operations: operations,
                _bytes: bytes,
            },
            count,
            queued: self.metrics.stamp(),
        });
        self.metrics
            .admitted_ops
            .fetch_add(count as u64, Ordering::Relaxed);
        Ok(Ok(receiver))
    }
}

/// Experimental local-only repack limits. Both original and new retained
/// body/position credits must coexist until all chunks are prepared.
pub(super) struct RepackResources {
    pub(super) max_operations: usize,
    pub(super) max_bytes: usize,
    pub(super) retained: Arc<BytePool>,
    pub(super) budget: Arc<ReplyBudget>,
    pub(super) value_pool: Option<Arc<BytePool>>,
}

struct Repacked {
    chunks: Vec<(UnassignedOrigin, usize)>,
    replies: Vec<OriginReplies>,
}

impl RepackResources {
    fn prepare(&self, groups: &[Group], policy: Policy) -> Option<Repacked> {
        if groups.is_empty() || groups.len() > MAX_BATCH {
            return None;
        }
        let mut sources = [&[][..]; MAX_BATCH];
        let mut counts = [0usize; MAX_BATCH];
        for ((source, count), group) in sources.iter_mut().zip(&mut counts).zip(groups) {
            *source = group.admitted.body().as_slice();
            *count = group.count;
        }
        let plan = RepackPlan::build(
            &sources[..groups.len()],
            policy.commands(),
            self.max_operations,
            self.max_bytes,
        )
        .ok()?;
        if groups.len() == 1 && plan.chunks().len() == 1 {
            return None; // No copy for unchanged grouping.
        }
        let mut replies = exact_vec(groups.len()).ok()?;
        for group in groups {
            replies.push(group.admitted.empty_reply_group().ok()?);
        }
        let mut chunks = exact_vec(plan.chunks().len()).ok()?;
        let mut positions = PositionCursor::new(&counts[..groups.len()])?;
        for chunk in plan.chunks() {
            // Explicitly check positional composition against the
            // independently admitted original group lengths.
            for position in chunk.positions() {
                if positions.next_position() != Some((position.group, position.offset)) {
                    return None;
                }
            }
            let mut bytes = self.retained.reserve(chunk.required_bytes())?.zeroed()?;
            chunk.write_into(bytes.as_mut_slice()).ok()?;
            let body = bytes.publish()?;
            let admitted = UnassignedOrigin::admit_with_pool(
                policy,
                &self.budget,
                body,
                self.value_pool.as_ref(),
            )
            .ok()?;
            chunks.push((admitted, chunk.positions().len()));
        }
        if positions.next_position().is_some() {
            return None;
        }
        // No identity assignment, registration or send has happened.
        Some(Repacked { chunks, replies })
    }
}

struct CanonicalRouter {
    workers: LaneSenders,
    pending: PendingMap,
    metrics: Arc<Metrics>,
    origin: Origin,
    lanes: u16,
    policy: Policy,
    sequence: u64,
}

impl CanonicalRouter {
    async fn publish(
        &mut self,
        admitted: UnassignedOrigin,
        reply: oneshot::Sender<OriginReplies>,
        encoder: Option<mpsc::OwnedPermit<EncodeWork>>,
        credit: Option<AdmissionCredit>,
        count: usize,
    ) -> io::Result<()> {
        let batch = self.origin.batch(self.sequence);
        let prepared = admitted.bind(batch);
        let actual = self
            .policy
            .validate_binary(prepared.body().as_slice())
            .map_err(|_| invalid("invalid final canonical command"))?;
        if actual != count {
            return Err(invalid("canonical position count mismatch"));
        }
        let bytes = prepared.body().as_slice().len();
        let command = batch::build_binary(prepared.body().share(), batch);
        if batch::len(&command) != count || BatchId::of(&command) != batch {
            return Err(invalid("canonical batch identity mismatch"));
        }
        let next = self
            .sequence
            .checked_add(1)
            .ok_or(invalid("proxy sequence exhausted"))?;
        {
            let mut registered = self.pending.lock().map_err(|_| invalid("pending lock"))?;
            if registered.contains_key(&batch) {
                return Err(invalid("duplicate canonical registration"));
            }
            registered.insert(
                batch,
                Pending {
                    prepared,
                    reply,
                    encoder,
                    _credit: credit,
                },
            );
        }
        let lane = pipeline::partition(self.sequence, self.origin.peer.0, self.lanes);
        self.sequence = next;
        self.workers[lane as usize % self.workers.len()]
            .send(LaneWork::Event(
                lane,
                Box::new(Event::Admit(command)),
                self.metrics.stamp(),
            ))
            .await
            .map_err(io::Error::other)?;
        self.metrics
            .submitted_batches
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .submitted_ops
            .fetch_add(count as u64, Ordering::Relaxed);
        self.metrics
            .binary_submitted_body_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.metrics
            .binary_submitted_batches
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn original(&mut self, group: Group) -> io::Result<()> {
        self.publish(
            group.admitted,
            group.reply,
            group.encoder,
            Some(group.credit),
            group.count,
        )
        .await
    }

    async fn repacked(&mut self, groups: Vec<Group>, work: Repacked) -> io::Result<()> {
        let Repacked {
            chunks,
            mut replies,
        } = work;
        let mut counts = [0usize; MAX_BATCH];
        for (count, group) in counts.iter_mut().zip(&groups) {
            *count = group.count;
        }
        let mut positions = PositionCursor::new(&counts[..groups.len()])
            .ok_or(invalid("invalid canonical source count"))?;
        // Serialize chunks through actual ordered completion, including
        // across lanes. This is deliberately an experimental throughput
        // baseline, not an extension of the agreement protocol.
        for (admitted, count) in chunks {
            let (reply, completion) = oneshot::channel();
            // The original groups hold their admission credits until all
            // chunks finish. The new chunk has separate body/reply credit.
            self.publish(admitted, reply, None, None, count).await?;
            let completed = completion.await.map_err(io::Error::other)?;
            if completed.frames().len() != count {
                return Err(invalid("canonical repack result count"));
            }
            completed
                .transfer_frames(|frame| {
                    let (group, offset) =
                        positions.next_position().ok_or(WireError::InvalidCount)?;
                    let destination = replies.get_mut(group).ok_or(WireError::InvalidCount)?;
                    if destination.frames().len() != offset {
                        return Err(WireError::InvalidCount);
                    }
                    destination.push(frame)
                })
                .map_err(|_| invalid("canonical repack result position"))?;
        }
        if positions.next_position().is_some() {
            return Err(invalid("incomplete canonical repack"));
        }
        // No original group sees even a prefix before every chunk applied.
        // Client disconnect does not cancel any chunk or logical operation.
        for (source, frames) in groups.into_iter().zip(replies) {
            let _ = source.reply.send(frames);
        }
        Ok(())
    }
}

pub(super) async fn run_router(
    mut rx: mpsc::Receiver<Group>,
    workers: LaneSenders,
    pending: PendingMap,
    metrics: Arc<Metrics>,
    origin: Origin,
    lanes: u16,
    setup: (Policy, Option<RepackResources>),
) -> io::Result<()> {
    let (policy, repack) = setup;
    let mut router = CanonicalRouter {
        workers,
        pending,
        metrics,
        origin,
        lanes,
        policy,
        sequence: 0,
    };
    let mut carry = None;
    loop {
        let first = match carry.take() {
            Some(first) => first,
            None => rx.recv().await.ok_or(invalid("canonical router stopped"))?,
        };
        router.metrics.observe(Handoff::Ingress, first.queued);
        let Some(resources) = &repack else {
            router.original(first).await?;
            continue;
        };
        let mut groups = match exact_vec(MAX_BATCH) {
            Ok(groups) => groups,
            Err(_) => {
                router.original(first).await?;
                continue;
            }
        };
        let mut count = first.count;
        groups.push(first);
        while count < MAX_BATCH {
            let Ok(next) = rx.try_recv() else { break };
            if next.count > MAX_BATCH - count {
                carry = Some(next);
                break;
            }
            router.metrics.observe(Handoff::Ingress, next.queued);
            count += next.count;
            groups.push(next);
        }
        if let Some(work) = resources.prepare(&groups, policy) {
            let chunks = work.chunks.len();
            let original = groups.len();
            let windows = router
                .metrics
                .canonical_repack_windows
                .fetch_add(1, Ordering::Relaxed);
            router
                .metrics
                .canonical_repack_chunks
                .fetch_add(chunks as u64, Ordering::Relaxed);
            if windows == 0 {
                eprintln!("rabia_canonical_repack first sources={original} chunks={chunks}");
            }
            if original > 1 && chunks < original {
                router
                    .metrics
                    .binary_combined_batches
                    .fetch_add(1, Ordering::Relaxed);
            }
            router.repacked(groups, work).await?;
        } else {
            if groups.len() > 1 || count > resources.max_operations {
                router
                    .metrics
                    .binary_merge_fallbacks
                    .fetch_add(1, Ordering::Relaxed);
            }
            // Any planning or allocation failure falls back to the
            // unchanged original admissions before any fragment publication.
            for group in groups {
                router.original(group).await?;
            }
        }
    }
}

pub(super) fn run_application(
    mut rx: mpsc::Receiver<AppWork>,
    pending: PendingMap,
    metrics: Arc<Metrics>,
    origin: Origin,
    policy: Policy,
    value_pool: Option<Arc<BytePool>>,
) -> io::Result<()> {
    let mut owner = CanonicalApplication::new(policy).ok_or(invalid("canonical policy"))?;
    owner.configure_fixture(value_pool.clone(), metrics.v16_sample_every);
    let mut executed = 0u64;
    while let Some(AppWork {
        slot,
        batch,
        requests,
        queued,
    }) = rx.blocking_recv()
    {
        metrics.observe(Handoff::Apply, queued);
        let count = requests.len();
        match (batch, requests) {
            (None, DecodedBatch::Empty) => {
                if owner.install_decided(slot, None, None, policy.peer_descriptor())
                    != NonOriginInstall::Empty
                {
                    return Err(invalid("canonical empty slot mismatch"));
                }
            }
            (Some(batch), DecodedBatch::V16(body)) => {
                let local = batch == origin.batch(batch.sequence);
                let registration = if local {
                    pending
                        .lock()
                        .map_err(|_| invalid("pending lock"))?
                        .remove(&batch)
                } else {
                    None
                };
                if let Some(registration) = registration {
                    // No lock across execution, encoding, or writer I/O.
                    executed += count as u64;
                    if let Some(permit) = registration.encoder {
                        let outcome = owner.install_origin_results(
                            slot,
                            batch,
                            &body,
                            policy.peer_descriptor(),
                            registration.prepared,
                        );
                        let DeferredOrigin::Applied(work) = outcome else {
                            return Err(invalid("unexpected registered origin outcome"));
                        };
                        let queued = (metrics.v16_sample_every != 0
                            && slot.0.is_multiple_of(metrics.v16_sample_every as u64))
                        .then(Instant::now);
                        // Infallible capacity handoff, no await. Worker exit
                        // is supervised. Even a canceled client is encoded
                        // and checked; only delivery can be discarded.
                        drop(permit.send(EncodeWork {
                            work,
                            reply: registration.reply,
                            queued,
                        }));
                    } else {
                        let outcome = owner.install_origin_decided(
                            slot,
                            batch,
                            &body,
                            policy.peer_descriptor(),
                            registration.prepared,
                        );
                        let OriginInstall::Applied { replies, .. } = outcome else {
                            return Err(invalid("unexpected origin encoding outcome"));
                        };
                        let _ = registration.reply.send(replies);
                    }
                } else {
                    match owner.install_decided(
                        slot,
                        Some(batch),
                        Some(body),
                        policy.peer_descriptor(),
                    ) {
                        NonOriginInstall::Replay => {
                            metrics.batch_replays.fetch_add(1, Ordering::Relaxed);
                        }
                        NonOriginInstall::Applied(actual) if actual == batch && !local => {
                            executed += count as u64;
                        }
                        _ => return Err(invalid("missing origin registration or wrong outcome")),
                    }
                }
            }
            _ => return Err(invalid("noncanonical merged decision")),
        }
        metrics
            .applied
            .store(owner.next_slot().0, Ordering::Relaxed);
        metrics.executed.store(executed, Ordering::Relaxed);
        if count != 0
            && metrics.v16_sample_every != 0
            && slot.0.is_multiple_of(metrics.v16_sample_every as u64)
            && let Some(pool) = &value_pool
        {
            pool.report_snapshot("canonical_values");
        }
    }
    Err(invalid("canonical application channel closed"))
}

// All frames are already materialized and credited. Fixed stack iovecs,
// no body copy, correct FIFO even for partial and non-vectored writers.
async fn write_group(
    stream: &mut (impl AsyncWrite + Unpin),
    group: OriginReplies,
) -> io::Result<usize> {
    let count = group.frames().len();
    if !(1..=MAX_BATCH).contains(&count) {
        return Err(invalid("canonical reply group count"));
    }
    let mut slices = [IoSlice::new(&[]); MAX_BATCH];
    for (slice, frame) in slices.iter_mut().zip(group.frames()) {
        *slice = IoSlice::new(frame);
    }
    let mut remaining = &mut slices[..count];
    let mut calls = 0;
    while !remaining.is_empty() {
        let n = stream.write_vectored(remaining).await?;
        calls += 1;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        IoSlice::advance_slices(&mut remaining, n);
    }
    Ok(calls)
}

async fn client_connection(s: TcpStream, admission: Ingress) -> io::Result<()> {
    s.set_nodelay(true)?;
    let mut stream = BufReader::with_capacity(8192, s);
    let mut magic = [0; 6];
    timeout(IO_TIMEOUT, stream.read_exact(&mut magic))
        .await
        .map_err(io::Error::other)??;
    if &magic != CLIENT_MAGIC {
        return Err(invalid("canonical client handshake"));
    }
    let mut groups = 0usize;
    loop {
        let len = timeout(Duration::from_secs(30), stream.read_u32())
            .await
            .map_err(io::Error::other)?? as usize;
        if !valid_frame_length(len, admission.policy.commands().batch_bytes) {
            return Err(invalid("canonical client frame length"));
        }
        let Some(mut bytes) = admission.retained.reserve(len).and_then(|r| r.zeroed()) else {
            timeout(IO_TIMEOUT, async {
                let mut reader = (&mut stream).take(len as u64);
                if tokio::io::copy(&mut reader, &mut tokio::io::sink()).await? != len as u64 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                write_binary_frame(stream.get_mut(), OVERLOADED).await
            })
            .await
            .map_err(io::Error::other)??;
            admission
                .metrics
                .retained_client_refusals
                .fetch_add(1, Ordering::Relaxed);
            continue;
        };
        timeout(IO_TIMEOUT, stream.read_exact(bytes.as_mut_slice()))
            .await
            .map_err(io::Error::other)??;
        let body = bytes
            .publish()
            .ok_or(invalid("canonical retained body reservation"))?;
        let receiver = match admission.try_submit(body)? {
            Ok(receiver) => receiver,
            Err(refusal) => {
                let status = match refusal {
                    Refusal::Busy => OVERLOADED,
                    Refusal::TooLarge => REPLY_UNREPRESENTABLE,
                };
                timeout(IO_TIMEOUT, write_binary_frame(stream.get_mut(), status))
                    .await
                    .map_err(io::Error::other)??;
                continue;
            }
        };
        let replies = match timeout(Duration::from_secs(30), receiver).await {
            Ok(Ok(replies)) => replies,
            Ok(Err(error)) => {
                eprintln!("rabia_canonical_close stage=reply reason=sender_closed");
                return Err(io::Error::other(error));
            }
            Err(error) => {
                eprintln!("rabia_canonical_close stage=reply reason=deadline");
                return Err(io::Error::other(error));
            }
        };
        groups = groups.wrapping_add(1);
        let sample = admission.metrics.v16_sample_every != 0
            && groups.is_multiple_of(admission.metrics.v16_sample_every);
        let stats = sample.then(|| {
            (
                replies.frames().map(<[u8]>::len).sum::<usize>(),
                replies.reserved_bytes(),
                admission.budget.used_bytes(),
                Instant::now(),
            )
        });
        let calls = timeout(IO_TIMEOUT, write_group(stream.get_mut(), replies))
            .await
            .map_err(io::Error::other)??;
        if let Some((bytes, reserved, used, started)) = stats {
            eprintln!(
                "rabia_canonical_write bytes={bytes} calls={calls} reserved_bytes={reserved} reply_used_bytes={used} write_ns={}",
                started.elapsed().as_nanos()
            );
        }
    }
}

pub(super) async fn client_service(
    addr: SocketAddr,
    admission: Ingress,
    connections: usize,
) -> io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    let slots = Arc::new(Semaphore::new(connections));
    loop {
        let (s, _) = listener.accept().await?;
        if let Ok(permit) = slots.clone().try_acquire_owned() {
            let admission = admission.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let _ = client_connection(s, admission).await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v16_application::{Limits, Operation, Span};
    use crate::v16_wire::{CommandBatch, CommandLimits};

    fn policy() -> Policy {
        Policy::new(
            Limits {
                scan_entries: 128,
                delete_entries: 128,
                response_bytes: 512 * 1024,
                change_bytes: 1024 * 1024,
            },
            CommandLimits {
                batch_bytes: 1024 * 1024,
                operations: MAX_BATCH,
                key_bytes: 64,
                value_bytes: 4096,
            },
        )
        .unwrap()
    }

    // Explicit ignored test, launched as its own process on a private
    // experiment LAN. No production server flag can reach serve_mode(Some).
    #[test]
    #[ignore = "private distributed fixture; requires config and replica ID"]
    fn canonical_test_replica() {
        let config = std::env::var("RABIA_CANONICAL_TEST_CONFIG").unwrap();
        let id = std::env::var("RABIA_CANONICAL_TEST_ID")
            .unwrap()
            .parse()
            .unwrap();
        let cluster = Cluster::parse(&std::fs::read_to_string(config).unwrap()).unwrap();
        io_runtime("rabia-canonical-test", 1)
            .unwrap()
            .block_on(serve_mode(cluster, PeerId(id), Some(policy())))
            .unwrap();
    }

    #[test]
    fn canonical_tcp_process_smoke() {
        let driver =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("checks/canonical_tcp_smoke.py");
        for (replicas, lanes, pool, encoder) in [
            ("3", "1", "0", "0"),
            ("5", "4", "0", "0"),
            ("3", "4", "1", "8"),
        ] {
            let status = std::process::Command::new("python3")
                .arg(&driver)
                .args([
                    "--replicas",
                    replicas,
                    "--lanes",
                    lanes,
                    "--value-pool-mib",
                    pool,
                    "--encoder-slots",
                    encoder,
                    "--binary",
                ])
                .arg(std::env::current_exe().unwrap())
                .status()
                .unwrap();
            assert!(status.success(), "canonical TCP smoke {replicas}/{lanes}");
        }
    }

    #[test]
    fn repack_prepares_all_chunks_and_original_destinations_or_falls_back() {
        let policy = policy();
        let budget = Arc::new(ReplyBudget::new(16 * 1024 * 1024).unwrap());
        let retained = BytePool::new(1024 * 1024);
        let operations = Arc::new(Semaphore::new(8));
        let bytes = Arc::new(Semaphore::new(4096));
        let group = |count: usize| {
            let ops = (0..count)
                .map(|_| Operation::Range {
                    span: Span::Exact(b"a"),
                    limit: 1,
                    keys_only: false,
                    count_only: true,
                })
                .collect::<Vec<_>>();
            let command = CommandBatch::encode(&ops, policy.commands()).unwrap();
            let body = command.payload().share();
            let (reply, _) = oneshot::channel();
            Group {
                admitted: UnassignedOrigin::admit(policy, &budget, body).unwrap(),
                reply,
                encoder: None,
                credit: AdmissionCredit {
                    _operations: operations
                        .clone()
                        .try_acquire_many_owned(count as u32)
                        .unwrap(),
                    _bytes: bytes.clone().try_acquire_owned().unwrap(),
                },
                count,
                queued: None,
            }
        };
        let groups = vec![group(1), group(2)];
        let initial = budget.used_bytes();
        let mut resources = RepackResources {
            max_operations: 2,
            max_bytes: policy.commands().batch_bytes,
            retained,
            budget: budget.clone(),
            value_pool: None,
        };
        let repacked = resources.prepare(&groups, policy).unwrap();
        assert_eq!(
            repacked.chunks.iter().map(|(_, n)| *n).collect::<Vec<_>>(),
            vec![2, 1]
        );
        assert_eq!(repacked.replies.len(), 2);
        drop(repacked);
        assert_eq!(budget.used_bytes(), initial);
        resources.max_operations = 3;
        let merged = resources.prepare(&groups, policy).unwrap();
        assert_eq!(merged.chunks.len(), 1);
        assert_eq!(merged.chunks[0].1, 3);
        drop(merged);
        // Repack-only credit exhaustion leaves both originals intact, with
        // no partial publication and no new credit surviving the fallback.
        resources.budget = Arc::new(ReplyBudget::new(1).unwrap());
        assert!(resources.prepare(&groups, policy).is_none());
        assert_eq!(budget.used_bytes(), initial);
        assert_eq!(groups[0].count, 1);
        assert_eq!(groups[1].count, 2);
        assert_eq!(operations.available_permits(), 5);
        drop(groups);
        assert_eq!(operations.available_permits(), 8);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[tokio::test]
    async fn repack_router_composes_cross_group_positions_and_ignores_cancellation() {
        let policy = policy();
        let value = SharedPayload::from_vec(vec![7; 32], 32).unwrap();
        let put = |key| Operation::Put {
            key,
            value: &value,
            prev_kv: false,
        };
        let read = |key| Operation::Range {
            span: Span::Exact(key),
            limit: 0,
            keys_only: false,
            count_only: false,
        };
        let commands = [
            CommandBatch::encode(&[put(b"a"), put(b"b")], policy.commands()).unwrap(),
            CommandBatch::encode(
                &[
                    read(b"a"),
                    Operation::DeleteRange {
                        span: Span::Exact(b"a"),
                        prev_kv: true,
                    },
                ],
                policy.commands(),
            )
            .unwrap(),
            CommandBatch::encode(&[read(b"a"), read(b"b")], policy.commands()).unwrap(),
        ];
        let origin = Origin::new(PeerId(0)).unwrap();
        let budget = Arc::new(ReplyBudget::new(16 * 1024 * 1024).unwrap());
        let (legacy, _legacy_rx) = mpsc::channel(1);
        let admission = Admission {
            input: legacy,
            credits: Arc::new(Semaphore::new(8)),
            bytes: Arc::new(Semaphore::new(4096)),
            retained: BytePool::new(1024 * 1024),
            binary_batch_size: MAX_BATCH,
            binary_batch_bytes: 4096,
            policy: Some(policy),
            metrics: Arc::new(Metrics::default()),
        };
        let (input, rx) = mpsc::channel(4);
        let ingress = Ingress::new(&admission, input, policy, budget.clone(), None, None);
        // Pre-fill a window deterministically; unlike a load experiment,
        // the test does not depend on an OS scheduling coincidence.
        let (mut first, mut last) = {
            let mut recipients = commands.iter().map(|command| {
                ingress
                    .try_submit(command.payload().share())
                    .unwrap()
                    .ok()
                    .unwrap()
            });
            let first = recipients.next().unwrap();
            drop(recipients.next().unwrap()); // disconnected origin group
            (first, recipients.next().unwrap())
        };
        drop(ingress);
        let expected_budget = ReplyBudget::new(16 * 1024 * 1024).unwrap();
        let mut baseline = CanonicalApplication::new(policy).unwrap();
        let expected: Vec<_> = commands
            .iter()
            .enumerate()
            .map(|(i, command)| {
                let batch = origin.batch(i as u64);
                let prepared = PreparedOrigin::admit(
                    policy,
                    &expected_budget,
                    batch,
                    command.payload().share(),
                )
                .unwrap();
                let OriginInstall::Applied { replies, .. } = baseline.install_origin_decided(
                    Slot(i as u64),
                    batch,
                    command.payload(),
                    policy.peer_descriptor(),
                    prepared,
                ) else {
                    panic!("baseline install");
                };
                replies.frames().map(<[u8]>::to_vec).collect::<Vec<_>>()
            })
            .collect();

        let pending = pending_map();
        let (a_tx, mut a_rx) = mpsc::channel(2);
        let (b_tx, mut b_rx) = mpsc::channel(2);
        let resources = RepackResources {
            max_operations: 3,
            max_bytes: policy.commands().batch_bytes,
            retained: admission.retained.clone(),
            budget: budget.clone(),
            value_pool: None,
        };
        let task = tokio::spawn(run_router(
            rx,
            vec![a_tx, b_tx],
            pending.clone(),
            admission.metrics.clone(),
            origin,
            2,
            (policy, Some(resources)),
        ));
        let mut owner = CanonicalApplication::new(policy).unwrap();
        for sequence in 0..2u64 {
            let work = timeout(IO_TIMEOUT, async {
                tokio::select! {
                    work = a_rx.recv() => work,
                    work = b_rx.recv() => work,
                }
            })
            .await
            .unwrap()
            .unwrap();
            let LaneWork::Event(lane, event, _) = work else {
                panic!("expected routed canonical chunk");
            };
            let Event::Admit(command) = *event else {
                panic!("expected admission");
            };
            assert_eq!(lane, pipeline::partition(sequence, origin.peer.0, 2));
            let batch = origin.batch(sequence);
            assert_eq!(BatchId::of(&command), batch);
            assert_eq!(batch::len(&command), 3);
            let registration = pending.lock().unwrap().remove(&batch).unwrap();
            assert!(registration._credit.is_none());
            // Later pieces cannot have been published before this applied
            // result is supplied; no original client has seen a prefix.
            assert!(a_rx.try_recv().is_err());
            assert!(b_rx.try_recv().is_err());
            assert!(first.try_recv().is_err());
            assert!(last.try_recv().is_err());
            let OriginInstall::Applied { replies, .. } = owner.install_origin_decided(
                Slot(sequence),
                batch,
                command.tail.binary().unwrap(),
                policy.peer_descriptor(),
                registration.prepared,
            ) else {
                panic!("expected ordered chunk results");
            };
            assert!(registration.reply.send(replies).is_ok());
        }
        let actual_first = timeout(IO_TIMEOUT, first).await.unwrap().unwrap();
        let actual_last = timeout(IO_TIMEOUT, last).await.unwrap().unwrap();
        assert_eq!(
            actual_first
                .frames()
                .map(<[u8]>::to_vec)
                .collect::<Vec<_>>(),
            expected[0]
        );
        assert_eq!(
            actual_last.frames().map(<[u8]>::to_vec).collect::<Vec<_>>(),
            expected[2]
        );
        assert_eq!(owner.revision(), baseline.revision());
        assert!(timeout(IO_TIMEOUT, task).await.unwrap().unwrap().is_err());
        assert_eq!(admission.credits.available_permits(), 8);
        assert_eq!(
            admission
                .metrics
                .canonical_repack_windows
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            admission
                .metrics
                .canonical_repack_chunks
                .load(Ordering::Relaxed),
            2
        );
        assert_eq!(
            admission
                .metrics
                .binary_combined_batches
                .load(Ordering::Relaxed),
            1
        );
        drop(actual_first);
        drop(actual_last);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn canonical_tcp_model_process_smoke() {
        let driver =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("checks/canonical_tcp_smoke.py");
        let status = std::process::Command::new("python3")
            .arg(driver)
            .args([
                "--replicas",
                "3",
                "--lanes",
                "4",
                "--value-pool-mib",
                "1",
                "--encoder-slots",
                "8",
                "--model-rounds",
                "48",
                "--binary",
            ])
            .arg(std::env::current_exe().unwrap())
            .status()
            .unwrap();
        assert!(status.success(), "canonical TCP seeded model smoke");
    }

    #[test]
    fn canonical_tcp_repack_model_process_smoke() {
        let driver =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("checks/canonical_tcp_smoke.py");
        let status = std::process::Command::new("python3")
            .arg(driver)
            .args([
                "--replicas",
                "3",
                "--lanes",
                "4",
                "--repack-ops",
                "2",
                "--model-rounds",
                "24",
                "--binary",
            ])
            .arg(std::env::current_exe().unwrap())
            .status()
            .unwrap();
        assert!(status.success(), "canonical TCP split model smoke");
    }

    #[test]
    fn canonical_tcp_isolated_planes_process_smoke() {
        let driver =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("checks/canonical_tcp_smoke.py");
        for args in [
            ["--model-rounds", "24", "--repack-ops", "2"],
            ["--crash-one", "--encoder-slots", "8", "--skip-pressure"],
        ] {
            let status = std::process::Command::new("python3")
                .arg(&driver)
                .args(["--replicas", "3", "--lanes", "4", "--peer-planes"])
                .args(args)
                .arg("--binary")
                .arg(std::env::current_exe().unwrap())
                .status()
                .unwrap();
            assert!(
                status.success(),
                "canonical TCP isolated planes smoke {args:?}"
            );
        }
    }

    // Execute the exact library implementation used by the native binary
    // in a child process against the same real TCP fixture used in CI.
    #[test]
    #[ignore = "private fixture client subprocess"]
    fn canonical_native_test_client() {
        let args: Vec<_> = std::env::var("RABIA_CANONICAL_NATIVE_ARGS")
            .unwrap()
            .split_whitespace()
            .map(str::to_owned)
            .collect();
        println!();
        crate::v16_load::run(&args).unwrap();
    }

    #[test]
    fn canonical_native_load_process_smoke() {
        let driver =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("checks/canonical_tcp_smoke.py");
        let status = std::process::Command::new("python3")
            .arg(driver)
            .args([
                "--replicas",
                "3",
                "--lanes",
                "4",
                "--value-pool-mib",
                "4",
                "--native-load",
                "--encoder-slots",
                "8",
                "--binary",
            ])
            .arg(std::env::current_exe().unwrap())
            .status()
            .unwrap();
        assert!(status.success(), "canonical native client process smoke");
    }

    #[test]
    fn encoder_slot_saturation_refuses_before_registration_and_restores_credits() {
        let policy = policy();
        let (legacy, _) = mpsc::channel(1);
        let admission = Admission {
            input: legacy,
            credits: Arc::new(Semaphore::new(8)),
            bytes: Arc::new(Semaphore::new(4096)),
            retained: BytePool::new(4096),
            binary_batch_size: MAX_BATCH,
            binary_batch_bytes: 4096,
            policy: Some(policy),
            metrics: Arc::new(Metrics::default()),
        };
        let budget = Arc::new(ReplyBudget::new(1024 * 1024).unwrap());
        let (input, mut groups) = mpsc::channel(2);
        let (encoder, _work) = mpsc::channel(1);
        let ingress = Ingress::new(
            &admission,
            input,
            policy,
            budget.clone(),
            None,
            Some(encoder),
        );
        let command = CommandBatch::encode(
            &[Operation::Range {
                span: Span::Exact(b"a"),
                limit: 0,
                keys_only: false,
                count_only: true,
            }],
            policy.commands(),
        )
        .unwrap();
        let submit = || ingress.try_submit(command.payload().share()).unwrap();
        let first = submit().ok().unwrap();
        let charge = budget.used_bytes();
        assert!(charge > 0);
        assert!(matches!(submit(), Err(Refusal::Busy)));
        assert_eq!(budget.used_bytes(), charge);
        assert_eq!(admission.credits.available_permits(), 7);
        assert_eq!(admission.metrics.admitted_ops.load(Ordering::Relaxed), 1);
        assert_eq!(admission.metrics.rejected_ops.load(Ordering::Relaxed), 1);
        drop(first);
        drop(groups.try_recv().unwrap());
        assert_eq!(budget.used_bytes(), 0);
        assert_eq!(admission.credits.available_permits(), 8);
        assert_eq!(admission.bytes.available_permits(), 4096);
        assert!(submit().is_ok());
    }

    #[tokio::test]
    async fn writer_holds_group_credit_through_short_writes_and_cancellation() {
        let policy = policy();
        let command = CommandBatch::encode(
            &[
                Operation::Range {
                    span: Span::Exact(b"a"),
                    limit: 0,
                    keys_only: false,
                    count_only: true,
                },
                Operation::Range {
                    span: Span::Exact(b"b"),
                    limit: 0,
                    keys_only: false,
                    count_only: true,
                },
            ],
            policy.commands(),
        )
        .unwrap();
        let charge = crate::v16_reply_budget::command_position_charges(policy, &command)
            .unwrap()
            .iter()
            .map(|c| c.total_bytes())
            .sum();
        let budget = ReplyBudget::new(charge).unwrap();
        let mut owner = CanonicalApplication::new(policy).unwrap();
        let id = |sequence| {
            BatchId::new(
                PeerId(0),
                RequestId {
                    client: 1,
                    sequence: 0,
                },
                sequence,
            )
        };
        let admit = |sequence| {
            PreparedOrigin::admit(policy, &budget, id(sequence), command.payload().share())
        };
        let mut install = |sequence| {
            let OriginInstall::Applied { replies, .. } = owner.install_origin_decided(
                Slot(sequence),
                id(sequence),
                command.payload(),
                policy.peer_descriptor(),
                admit(sequence).unwrap(),
            ) else {
                panic!("expected new batch");
            };
            replies
        };
        let replies = install(0);
        assert!(matches!(admit(1), Err(ReserveError::Busy)));
        let expected: Vec<u8> = replies.frames().flatten().copied().collect();
        let mut observed = vec![0; expected.len()];
        let (mut writer, mut reader) = tokio::io::duplex(7);
        let (written, read) = tokio::join!(
            write_group(&mut writer, replies),
            reader.read_exact(&mut observed)
        );
        assert!(written.unwrap() > 1);
        read.unwrap();
        assert_eq!(observed, expected);
        let replies = install(1);
        let (mut writer, _reader) = tokio::io::duplex(1);
        assert!(
            timeout(Duration::from_millis(10), write_group(&mut writer, replies))
                .await
                .is_err()
        );
        assert!(admit(2).is_ok());
        let replies = install(2);
        let (mut writer, reader) = tokio::io::duplex(1);
        drop(reader);
        assert!(write_group(&mut writer, replies).await.is_err());
        assert!(admit(3).is_ok());
    }
}
