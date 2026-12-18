//! Trusted Tokio I/O adapter. Only the Engine owns consensus/application state.
//! Connection identity is checked against static configuration; this is NOT
//! cryptographic authentication. Use only a private trusted experiment LAN.
mod binary_reply;
mod idle_alarm;
mod peer_queue;
mod v16_canonical;
mod v16_point;
mod v16_profile;

use crate::application_order::{ApplicationOrder, Install};
use crate::application_reply::pair_replies;
use crate::application_slot::{GLOBAL_LOG_LIMIT, SlotError};
use crate::batch::{self, BatchId, DecodedBatch};
use crate::binary::{self, ApplicationStore, AppliedValue};
use crate::byte_pool::{BODY_OVERHEAD, BytePool};
use crate::payload::{SharedPayload, valid_frame_length};
use crate::pipeline::{self, Offer, Window};
use crate::request::{BinaryOperation, BinaryResponse, Operation, Request, RequestId, Response};
use crate::smr::{Event, Limits, OrderEffect, Orderer, PeerMessage, Stats, sample_slot};
use crate::wire::{self, MAX_FRAME};
use crate::{Config, PeerId, Slot, Value};
use idle_alarm::{IdleAlarm, IdleTimers};
use peer_queue::{QueueCredit, QueueStats};
use std::{
    collections::BTreeMap,
    fmt::Write as _,
    io::{self, IoSlice, Read as _},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    time::{Instant, MissedTickBehavior, interval, sleep, timeout, timeout_at},
};

const DEFAULT_QUEUE: usize = 65_536;
const MAX_QUEUE: usize = 262_144;
const DEFAULT_ADMISSION_OPERATIONS: usize = 32_768;
const DEFAULT_CLIENT_CONNECTIONS: usize = 4096;
const OVERLOADED: &[u8] = &[3];
pub(crate) const MAX_CLIENT_BATCH: usize = 64;
const BINARY_CLIENT_MAGIC: &[u8; 4] = b"RC01";
const TARGET_BINARY_BATCH_BYTES: usize = 256 * 1024;
const DEFAULT_ADMISSION_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_RETAINED_BYTES: usize = 512 * 1024 * 1024;
const DEFAULT_PEER_QUEUE_BYTES: usize = 64 * 1024 * 1024;
const MAX_BYTE_SETTING: usize = if Semaphore::MAX_PERMITS < 2 * 1024 * 1024 * 1024 {
    Semaphore::MAX_PERMITS
} else {
    2 * 1024 * 1024 * 1024
};
const REPLY_UNREPRESENTABLE: &[u8] = &[4];
const _: () = assert!(GLOBAL_LOG_LIMIT * crate::MAX_BATCH as u64 <= u32::MAX as u64);
const CLIENT_BATCH_TAG: u8 = 6;
const IO_TIMEOUT: Duration = Duration::from_secs(10);
const MAGIC: [u8; 4] = *b"RB11";
const POINT_BENCH_MAGIC: [u8; 4] = *b"R16Q";
// Agreement is still value-carrying. Consensus bodies and live
// decision broadcasts use Control; requested bodies use Data;
// directed decision replies and catch-up requests use Recovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PeerPlane {
    Control,
    Data,
    Recovery,
}

impl PeerPlane {
    const ALL: [Self; 3] = [Self::Control, Self::Data, Self::Recovery];

    fn index(self) -> usize {
        match self {
            Self::Control => 0,
            Self::Data => 1,
            Self::Recovery => 2,
        }
    }

    fn from_wire(value: u8) -> io::Result<Self> {
        Self::ALL
            .get(usize::from(value))
            .copied()
            .ok_or(invalid("unknown peer plane"))
    }

    fn name(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Data => "data",
            Self::Recovery => "recovery",
        }
    }

    fn classify(message: &PeerMessage, directed: bool) -> Self {
        match message {
            PeerMessage::Request(_) => Self::Data,
            PeerMessage::CatchUp { .. } => Self::Recovery,
            PeerMessage::Decision { .. } if directed => Self::Recovery,
            PeerMessage::Decision { .. }
            | PeerMessage::Consensus { .. }
            | PeerMessage::BatchAck(_)
            | PeerMessage::BatchReady(_)
            | PeerMessage::BatchFetch(_) => Self::Control,
        }
    }

    fn accepts(self, message: &PeerMessage) -> bool {
        // A receiver cannot infer directed-vs-broadcast provenance for
        // Decision from its wire bytes. Both legitimate planes are allowed.
        self == Self::classify(message, false) || self == Self::classify(message, true)
    }

    fn share(self, total: usize) -> usize {
        total / Self::ALL.len() + usize::from(self == Self::Control) * (total % Self::ALL.len())
    }
}

#[derive(Clone, Debug)]
pub struct Node {
    pub peer: SocketAddr,
    pub client: SocketAddr,
}
#[derive(Clone, Debug)]
pub struct Cluster {
    pub id: u64,
    pub seed: u64,
    pub nodes: Vec<Node>,
    lanes: u16,
    spreader: bool,
    idle_proposals: bool,
    weak_mvc_all: bool,
    peer_planes: bool,
    policy: Option<crate::v16_policy::Policy>,
}
fn invalid(s: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
impl Cluster {
    /// First two lines: cluster ID, seed. Remaining lines: peer client addresses.
    pub fn parse(s: &str) -> io::Result<Self> {
        let mut lines = s
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'));
        let id = lines
            .next()
            .ok_or(invalid("missing cluster ID"))?
            .parse()
            .map_err(|_| invalid("cluster ID"))?;
        let seed = lines
            .next()
            .ok_or(invalid("missing seed"))?
            .parse()
            .map_err(|_| invalid("seed"))?;
        let mut nodes = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for l in lines {
            let a: Vec<_> = l.split_whitespace().collect();
            if a.len() != 2 {
                return Err(invalid("expected peer and client address"));
            }
            let peer = a[0].parse().map_err(|_| invalid("peer address"))?;
            let client = a[1].parse().map_err(|_| invalid("client address"))?;
            if !seen.insert(peer) || !seen.insert(client) {
                return Err(invalid("duplicate address"));
            }
            nodes.push(Node { peer, client });
        }
        Config::new(u16::try_from(nodes.len()).map_err(|_| invalid("too many nodes"))?)
            .map_err(io::Error::other)?;
        Ok(Self {
            id,
            seed,
            nodes,
            lanes: 1,
            spreader: false,
            idle_proposals: true,
            weak_mvc_all: false,
            peer_planes: false,
            policy: None,
        })
    }

    fn peer_magic(&self) -> [u8; 4] {
        if self.policy.is_some() {
            POINT_BENCH_MAGIC
        } else {
            MAGIC
        }
    }

    fn proposal_mode(&self) -> u8 {
        u8::from(self.spreader)
            | (u8::from(!self.idle_proposals) << 1)
            | (u8::from(self.weak_mvc_all) << 2)
            | (u8::from(self.peer_planes) << 3)
    }
}
async fn read_frame_into(s: &mut (impl AsyncRead + Unpin), b: &mut Vec<u8>) -> io::Result<()> {
    let n = s.read_u16().await? as usize;
    read_legacy_body(s, b, n).await
}

async fn read_legacy_body(
    s: &mut (impl AsyncRead + Unpin),
    b: &mut Vec<u8>,
    n: usize,
) -> io::Result<()> {
    if !valid_frame_length(n, wire::LEGACY_FRAME) {
        return Err(invalid("frame length"));
    }
    b.resize(n, 0);
    s.read_exact(b).await?;
    Ok(())
}
async fn read_peer_frame_into(s: &mut (impl AsyncRead + Unpin), b: &mut Vec<u8>) -> io::Result<()> {
    let n = s.read_u32().await? as usize;
    if !valid_frame_length(n, MAX_FRAME) {
        return Err(invalid("peer frame length"));
    }
    if n > b.capacity() {
        *b = vec![0; n];
    } else {
        b.resize(n, 0);
    }
    s.read_exact(b).await?;
    Ok(())
}
async fn read_frame(s: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut b = Vec::new();
    read_frame_into(s, &mut b).await?;
    Ok(b)
}
async fn write_frame(s: &mut TcpStream, b: &[u8]) -> io::Result<()> {
    if !valid_frame_length(b.len(), wire::LEGACY_FRAME) {
        return Err(invalid("frame length"));
    }
    s.write_u16(b.len() as u16).await?;
    s.write_all(b).await
}
async fn outbound_connect_plane(
    c: &Cluster,
    own: PeerId,
    peer: PeerId,
    plane: PeerPlane,
) -> io::Result<TcpStream> {
    let mut s = TcpStream::connect(c.nodes[peer.0 as usize].peer).await?;
    s.set_nodelay(true)?;
    s.write_all(&c.peer_magic()).await?;
    s.write_u64(c.id).await?;
    s.write_u64(c.seed).await?;
    s.write_u16(c.nodes.len() as u16).await?;
    s.write_u16(c.lanes).await?;
    s.write_u8(c.proposal_mode()).await?;
    s.write_u16(own.0).await?;
    s.write_u16(peer.0).await?;
    if let Some(policy) = c.policy {
        s.write_all(policy.peer_descriptor()).await?;
    }
    if c.peer_planes {
        s.write_u8(plane.index() as u8).await?;
    }
    Ok(s)
}

#[cfg(test)]
async fn outbound_connect(c: &Cluster, own: PeerId, peer: PeerId) -> io::Result<TcpStream> {
    outbound_connect_plane(c, own, peer, PeerPlane::Control).await
}

async fn inbound_hello_plane(
    c: &Cluster,
    own: PeerId,
    s: &mut TcpStream,
) -> io::Result<(PeerId, PeerPlane)> {
    let mut magic = [0; 4];
    s.read_exact(&mut magic).await?;
    if magic != c.peer_magic() {
        return Err(invalid("bad handshake"));
    }
    let cluster = s.read_u64().await?;
    let seed = s.read_u64().await?;
    let n = s.read_u16().await?;
    let lanes = s.read_u16().await?;
    let proposal_mode = s.read_u8().await?;
    let sender = PeerId(s.read_u16().await?);
    let recipient = s.read_u16().await?;
    if cluster != c.id
        || seed != c.seed
        || n as usize != c.nodes.len()
        || lanes != c.lanes
        || proposal_mode != c.proposal_mode()
        || recipient != own.0
        || sender == own
    {
        return Err(invalid("bad handshake"));
    }
    let p = c
        .nodes
        .get(sender.0 as usize)
        .ok_or(invalid("unknown peer"))?;
    if s.peer_addr()?.ip() != p.peer.ip() {
        return Err(invalid("peer address mismatch"));
    }
    if let Some(policy) = c.policy {
        let mut descriptor = vec![0; policy.peer_descriptor().len()];
        s.read_exact(&mut descriptor).await?;
        if !policy.accepts_peer(&descriptor) {
            return Err(invalid("point benchmark policy mismatch"));
        }
    }
    let plane = if c.peer_planes {
        PeerPlane::from_wire(s.read_u8().await?)?
    } else {
        PeerPlane::Control
    };
    Ok((sender, plane))
}

#[cfg(test)]
async fn inbound_hello(c: &Cluster, own: PeerId, s: &mut TcpStream) -> io::Result<PeerId> {
    Ok(inbound_hello_plane(c, own, s).await?.0)
}

// Charge each destination for the complete framed bytes. A permit is held
// through queueing, coalescing, partial writes and reconnect/retry.
struct QueuedFrame {
    frame: SharedPayload,
    queued: Option<Instant>,
    _credit: QueueCredit,
}
struct PeerWriter {
    tx: mpsc::Sender<QueuedFrame>,
    bytes: Arc<Semaphore>,
    stats: Arc<QueueStats>,
    plane_stats: Option<Arc<QueueStats>>,
}
async fn peer_writer(
    c: Arc<Cluster>,
    own: PeerId,
    peer: PeerId,
    plane: PeerPlane,
    mut rx: mpsc::Receiver<QueuedFrame>,
    batch: usize,
    stats: Option<Arc<QueueStats>>,
) {
    let mut stream = None;
    let mut frames = Vec::with_capacity(batch);
    while let Some(first) = rx.recv().await {
        frames.push(first);
        for _ in 1..batch {
            match rx.try_recv() {
                Ok(frame) => frames.push(frame),
                Err(_) => break,
            }
        }
        let started = stats.as_ref().map(|_| Instant::now());
        if let Some(stats) = &stats {
            for frame in &frames {
                if let Some(queued) = frame.queued {
                    stats.queued(queued.elapsed().as_nanos());
                }
            }
        }
        loop {
            if stream.is_none() {
                match timeout(IO_TIMEOUT, outbound_connect_plane(&c, own, peer, plane)).await {
                    Ok(Ok(s)) => stream = Some(s),
                    _ => {
                        if let Some(stats) = &stats {
                            stats.connect_retry();
                        }
                        sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
            }
            let Some(s) = stream.as_mut() else {
                continue;
            };
            if matches!(
                timeout(IO_TIMEOUT, write_peer_batch(s, &frames)).await,
                Ok(Ok(()))
            ) {
                break;
            }
            // May have delivered a partial/complete frame. Retry is duplicate-safe.
            if let Some(stats) = &stats {
                stats.write_retry();
            }
            stream = None;
        }
        if let (Some(stats), Some(started)) = (&stats, started) {
            stats.sent(
                frames.len(),
                frames
                    .iter()
                    .map(|frame| frame.frame.as_slice().len())
                    .sum(),
                started.elapsed().as_nanos(),
            );
        }
        frames.clear();
    }
}

async fn write_peer_batch(stream: &mut TcpStream, frames: &[QueuedFrame]) -> io::Result<()> {
    let mut slices = [IoSlice::new(&[]); 64];
    for (out, frame) in slices.iter_mut().zip(frames) {
        *out = IoSlice::new(frame.frame.as_slice());
    }
    let mut remaining = &mut slices[..frames.len()];
    while !remaining.is_empty() {
        let n = stream.write_vectored(remaining).await?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        IoSlice::advance_slices(&mut remaining, n);
    }
    Ok(())
}

enum ReaderAdmission {
    Legacy(OwnedSemaphorePermit),
    Isolated {
        handshake: OwnedSemaphorePermit,
        readers: Arc<[Arc<Semaphore>; 3]>,
    },
}

async fn peer_reader(
    c: Arc<Cluster>,
    own: PeerId,
    mut s: TcpStream,
    workers: Arc<LaneSenders>,
    metrics: Arc<Metrics>,
    retained: Arc<BytePool>,
    admission: ReaderAdmission,
) -> io::Result<()> {
    let (sender, plane) = timeout(IO_TIMEOUT, inbound_hello_plane(&c, own, &mut s))
        .await
        .map_err(io::Error::other)??;
    // Bulk readers cannot occupy active control-reader permits. The
    // pre-handshake pool is common and separately bounded.
    let _reader = match admission {
        ReaderAdmission::Legacy(permit) => permit,
        ReaderAdmission::Isolated { handshake, readers } => {
            let permit = readers[plane.index()]
                .clone()
                .try_acquire_owned()
                .map_err(|_| invalid("peer plane readers saturated"))?;
            drop(handshake);
            permit
        }
    };
    // Keep prefetched bytes across frames; no allocation per frame.
    let mut reader = BufReader::with_capacity(32 * 1024, s);
    let mut bytes = Vec::with_capacity(wire::LEGACY_FRAME);
    loop {
        timeout(
            Duration::from_secs(30),
            read_peer_frame_into(&mut reader, &mut bytes),
        )
        .await
        .map_err(io::Error::other)??;
        let message = wire::decode_in_policy(&bytes, Some(&retained), c.policy);
        if bytes.capacity() > wire::LEGACY_FRAME {
            bytes = Vec::with_capacity(wire::LEGACY_FRAME);
        }
        let m = match message {
            Ok(message) => message,
            Err(wire::DecodeError::Capacity) => {
                metrics
                    .retained_peer_refusals
                    .fetch_add(1, Ordering::Relaxed);
                // Drain the connection in order; existing retries and catch-up
                // recover frames discarded under byte pressure.
                continue;
            }
            Err(_) => return Err(invalid("peer frame")),
        };
        if c.peer_planes && !plane.accepts(&m) {
            return Err(invalid("message on wrong peer plane"));
        }
        let (lane, message) = local_message(m, c.lanes);
        // Await space on ingress instead of discarding TCP-delivered frames.
        // This stalls only the corresponding reader; Tokio keeps writers and
        // other readers runnable. Outbound queues remain independent.
        let tx = &workers[lane as usize % workers.len()];
        let work = LaneWork::Event(lane, Box::new(Event::Peer(sender, message)), None);
        match tx.try_send(work) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(work)) => {
                metrics.ingress_waits.fetch_add(1, Ordering::Relaxed);
                tx.send(work).await.map_err(io::Error::other)?;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Err(invalid("lane worker stopped"));
            }
        }
    }
}
type ClientReply = oneshot::Sender<AppliedValue>;
type ClientResults = Vec<oneshot::Receiver<AppliedValue>>;

enum ClientOperations {
    Scalar(Vec<Operation>),
    Binary {
        batches: Vec<SharedPayload>,
        count: usize,
    },
}
impl ClientOperations {
    fn count(&self) -> usize {
        match self {
            Self::Scalar(ops) => ops.len(),
            Self::Binary { count, .. } => *count,
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Scalar(ops) => ops.len() * (2 + 1 + wire::COMMAND_LEN),
            Self::Binary { batches, .. } => batches.iter().map(|b| 4 + b.as_slice().len()).sum(),
        }
    }
}

struct AdmissionCredit {
    _operations: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

struct ClientGroup {
    operations: ClientOperations,
    replies: Vec<ClientReply>,
    credit: Arc<AdmissionCredit>,
    queued: Option<Instant>,
}

#[derive(Clone)]
struct Admission {
    input: mpsc::Sender<ClientGroup>,
    credits: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    retained: Arc<BytePool>,
    binary_batch_size: usize,
    binary_batch_bytes: usize,
    policy: Option<crate::v16_policy::Policy>,
    metrics: Arc<Metrics>,
}

impl Admission {
    fn try_submit(&self, requests: Vec<Operation>) -> io::Result<Option<ClientResults>> {
        self.try_group(ClientOperations::Scalar(requests))
    }

    fn try_group(&self, operations: ClientOperations) -> io::Result<Option<ClientResults>> {
        if let Some(policy) = self.policy {
            if policy.is_canonical() {
                return Err(invalid("canonical V16 client transport inactive"));
            }
            if let ClientOperations::Binary { batches, count } = &operations {
                let validated = batches.iter().try_fold(0usize, |total, body| {
                    total
                        .checked_add(v16_point::validate(body.as_slice(), policy)?)
                        .ok_or(invalid("binary group operation count overflow"))
                })?;
                if validated != *count || validated == 0 {
                    return Err(invalid("binary group operation count mismatch"));
                }
            }
        }
        let count = operations.count();
        let rejected = || {
            self.metrics
                .rejected_ops
                .fetch_add(count as u64, Ordering::Relaxed);
            Ok(None)
        };
        let Ok(operation_credit) = self.credits.clone().try_acquire_many_owned(count as u32) else {
            return rejected();
        };
        let Ok(byte_credit) = self
            .bytes
            .clone()
            .try_acquire_many_owned(operations.bytes() as u32)
        else {
            return rejected();
        };
        let input = match self.input.try_reserve() {
            Ok(input) => input,
            Err(mpsc::error::TrySendError::Full(_)) => return rejected(),
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(invalid("ordering stopped")),
        };
        let (replies, results) = (0..count).map(|_| oneshot::channel()).unzip();
        input.send(ClientGroup {
            operations,
            replies,
            credit: Arc::new(AdmissionCredit {
                _operations: operation_credit,
                _bytes: byte_credit,
            }),
            queued: self.metrics.stamp(),
        });
        self.metrics
            .admitted_ops
            .fetch_add(count as u64, Ordering::Relaxed);
        Ok(Some(results))
    }
}

async fn client_connection(s: TcpStream, admission: Admission) -> io::Result<()> {
    s.set_nodelay(true)?;
    let mut s = BufReader::with_capacity(8192, s);
    let mut bytes = Vec::with_capacity(wire::LEGACY_FRAME);
    let first = timeout(Duration::from_secs(30), s.read_u16())
        .await
        .map_err(io::Error::other)?? as usize;
    if first == 0 {
        return binary_client_connection(s, &admission).await;
    }
    let mut first = Some(first);
    loop {
        // Legacy single request frames remain valid. A batch header is a
        // three-byte payload: tag 6, big-endian u16 count. It is followed by
        // count ordinary request frames. Bound and validate before admission.
        timeout(Duration::from_secs(30), async {
            match first.take() {
                Some(n) => read_legacy_body(&mut s, &mut bytes, n).await,
                None => read_frame_into(&mut s, &mut bytes).await,
            }
        })
        .await
        .map_err(io::Error::other)??;
        let mut requests = Vec::new();
        if let [CLIENT_BATCH_TAG, hi, lo] = bytes.as_slice() {
            let count = u16::from_be_bytes([*hi, *lo]) as usize;
            if count == 0 || count > MAX_CLIENT_BATCH {
                return Err(invalid("client batch count"));
            }
            timeout(IO_TIMEOUT, async {
                for _ in 0..count {
                    read_frame_into(&mut s, &mut bytes).await?;
                    requests.push(
                        wire::decode_submission(&bytes).map_err(|_| invalid("client request"))?,
                    );
                }
                Ok::<(), io::Error>(())
            })
            .await
            .map_err(io::Error::other)??;
        } else {
            requests.push(wire::decode_submission(&bytes).map_err(|_| invalid("client request"))?);
        }

        let Some(responses) = admission.try_submit(requests)? else {
            // One group-level reply. No input from this attempt reached the router.
            timeout(IO_TIMEOUT, write_frame(s.get_mut(), OVERLOADED))
                .await
                .map_err(io::Error::other)??;
            continue;
        };
        let output = timeout(Duration::from_secs(30), async {
            let mut output = Vec::with_capacity(responses.len() * 11);
            for recv in responses {
                let response = recv.await.map_err(io::Error::other)?;
                match response.scalar() {
                    Some(response) => append_frame(&mut output, &wire::encode_response(response))?,
                    None => append_frame(&mut output, REPLY_UNREPRESENTABLE)?,
                }
            }
            Ok::<_, io::Error>(output)
        });
        tokio::pin!(output);
        // Peek detects a broken socket while waiting and leaves pipelined bytes
        // intact. EOF may be a write-half close, so allow replies until deadline.
        let mut next = [0];
        let output = tokio::select! {
            result = &mut output => result,
            eof = s.get_ref().peek(&mut next), if s.buffer().is_empty() => {
                eof?;
                output.await
            }
        }
        .map_err(io::Error::other)??;
        timeout(IO_TIMEOUT, s.get_mut().write_all(&output))
            .await
            .map_err(io::Error::other)??;
    }
}
async fn binary_client_connection(
    mut stream: BufReader<TcpStream>,
    admission: &Admission,
) -> io::Result<()> {
    let mut magic = [0; 4];
    timeout(IO_TIMEOUT, stream.read_exact(&mut magic))
        .await
        .map_err(io::Error::other)??;
    if &magic != BINARY_CLIENT_MAGIC {
        return Err(invalid("binary client handshake"));
    }
    loop {
        let len = timeout(Duration::from_secs(30), stream.read_u32())
            .await
            .map_err(io::Error::other)?? as usize;
        if !valid_frame_length(len, binary::MAX_BATCH_BYTES) {
            return Err(invalid("binary client frame length"));
        }
        let Some(reservation) = admission.retained.reserve(len) else {
            // Consume the frame without a body-sized allocation. A well-behaved
            // client writes its whole group before reading the overload reply.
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
        let mut bytes = vec![0; len].into_boxed_slice();
        timeout(IO_TIMEOUT, stream.read_exact(&mut bytes))
            .await
            .map_err(io::Error::other)??;
        let count = binary::validate(&bytes, MAX_CLIENT_BATCH)
            .map_err(|_| invalid("binary client request"))?;
        let plans = binary::partition(
            &bytes,
            admission.binary_batch_size,
            admission.binary_batch_bytes,
        );
        let batches = if plans.len() == 1 {
            Some(vec![
                reservation
                    .publish(bytes.into_vec())
                    .ok_or(invalid("binary body reservation"))?,
            ])
        } else {
            let batches = plans
                .into_iter()
                .map(|(count, range)| {
                    let data = &bytes[range];
                    let permit = admission.retained.reserve(1 + data.len())?;
                    let mut body = vec![0; 1 + data.len()].into_boxed_slice();
                    body[0] = count;
                    body[1..].copy_from_slice(data);
                    permit.publish(body.into_vec())
                })
                .collect::<Option<Vec<_>>>();
            drop(bytes);
            drop(reservation);
            batches
        };
        let Some(batches) = batches else {
            admission
                .metrics
                .retained_client_refusals
                .fetch_add(1, Ordering::Relaxed);
            admission
                .metrics
                .rejected_ops
                .fetch_add(count as u64, Ordering::Relaxed);
            timeout(IO_TIMEOUT, write_binary_frame(stream.get_mut(), OVERLOADED))
                .await
                .map_err(io::Error::other)??;
            continue;
        };
        let Some(results) = admission.try_group(ClientOperations::Binary { batches, count })?
        else {
            timeout(IO_TIMEOUT, write_binary_frame(stream.get_mut(), OVERLOADED))
                .await
                .map_err(io::Error::other)??;
            continue;
        };
        timeout(
            Duration::from_secs(30),
            binary_reply::write_group(stream.get_mut(), results),
        )
        .await
        .map_err(io::Error::other)??;
    }
}

async fn write_binary_frame(stream: &mut TcpStream, body: &[u8]) -> io::Result<()> {
    stream.write_u32(body.len() as u32).await?;
    stream.write_all(body).await
}

fn append_frame(out: &mut Vec<u8>, payload: &[u8]) -> io::Result<()> {
    if !valid_frame_length(payload.len(), wire::LEGACY_FRAME) {
        return Err(invalid("frame length"));
    }
    out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    out.extend_from_slice(payload);
    Ok(())
}
// Every queue is bounded. Application messages are never dropped; the
// ordering owner blocks on an exhausted application window. Peer overload
// remains the explicitly lossy/replayed transport of the original adapter.
struct PendingReply {
    reply: ClientReply,
    // Reply cancellation must not return capacity for unapplied operations.
    _credit: Arc<AdmissionCredit>,
    applied: Option<oneshot::Sender<()>>,
}
struct AppWork {
    slot: Slot,
    batch: Option<BatchId>,
    requests: DecodedBatch,
    queued: Option<Instant>,
}
enum ReplyWork {
    Register {
        batch: BatchId,
        replies: Vec<PendingReply>,
        queued: Option<Instant>,
    },
    Applied {
        batch: BatchId,
        replies: Vec<AppliedValue>,
        queued: Option<Instant>,
    },
}
enum NetWork {
    Send(PeerId, Box<PeerMessage>),
    Broadcast(Box<PeerMessage>),
}
#[derive(Clone, Copy)]
#[repr(usize)]
enum Handoff {
    Ingress,
    Register,
    Propose,
    Decide,
    Apply,
    Reply,
}

const HANDOFF_NAMES: [&str; 6] = ["ingress", "register", "propose", "decide", "apply", "reply"];

#[derive(Default)]
struct HandoffTiming {
    count: AtomicU64,
    ns: AtomicU64,
}

#[derive(Default)]
struct Metrics {
    handoffs: Option<Box<[HandoffTiming; HANDOFF_NAMES.len()]>>,
    v16_sample_every: usize,
    v16_pool_snapshot: bool,
    applied: AtomicU64,
    executed: AtomicU64,
    batch_replays: AtomicU64,
    dropped: AtomicU64,
    peer_queues: Vec<Arc<QueueStats>>,
    peer_plane_queues: [Vec<Arc<QueueStats>>; 3],
    ingress_waits: AtomicU64,
    admitted_ops: AtomicU64,
    rejected_ops: AtomicU64,
    retained_client_refusals: AtomicU64,
    retained_peer_refusals: AtomicU64,
    submitted_batches: AtomicU64,
    submitted_ops: AtomicU64,
    full_batches: AtomicU64,
    batch_oldest_ns: AtomicU64,
    binary_submitted_body_bytes: AtomicU64,
    binary_submitted_batches: AtomicU64,
    binary_combined_batches: AtomicU64,
    binary_merge_fallbacks: AtomicU64,
    canonical_repack_windows: AtomicU64,
    canonical_repack_chunks: AtomicU64,
}
impl Metrics {
    fn stamp(&self) -> Option<Instant> {
        self.handoffs.as_ref().map(|_| Instant::now())
    }

    fn observe(&self, stage: Handoff, queued: Option<Instant>) {
        if let (Some(timings), Some(queued)) = (&self.handoffs, queued) {
            let timing = &timings[stage as usize];
            timing
                .ns
                .fetch_add(queued.elapsed().as_nanos() as u64, Ordering::Relaxed);
            timing.count.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn profile_fields(&self) -> String {
        let Some(timings) = &self.handoffs else {
            return String::new();
        };
        let unix_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let mut fields = format!(" profile_unix_ns={unix_ns}");
        for (name, timing) in HANDOFF_NAMES.iter().zip(timings.iter()) {
            let count = timing.count.load(Ordering::Relaxed);
            let ns = timing.ns.load(Ordering::Relaxed);
            write!(fields, " q_{name}_count={count} q_{name}_ns={ns}").unwrap();
        }
        fields
    }
}

#[derive(Clone, Copy)]
struct Origin {
    peer: PeerId,
    incarnation: RequestId,
}

impl Origin {
    fn new(peer: PeerId) -> io::Result<Self> {
        let mut random = [0; 16];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut random)?;
        Ok(Self {
            peer,
            incarnation: RequestId {
                client: u64::from_be_bytes(random[..8].try_into().unwrap()),
                sequence: u64::from_be_bytes(random[8..].try_into().unwrap()),
            },
        })
    }

    fn batch(self, sequence: u64) -> BatchId {
        BatchId::new(self.peer, self.incarnation, sequence)
    }
}

fn application_loop(
    mut rx: mpsc::Receiver<AppWork>,
    reply: mpsc::Sender<ReplyWork>,
    metrics: Arc<Metrics>,
    origin: Origin,
) -> io::Result<()> {
    let mut store = ApplicationStore::default();
    let mut order = ApplicationOrder::default();
    let mut executed = 0;
    while let Some(AppWork {
        slot,
        batch,
        requests,
        queued,
    }) = rx.blocking_recv()
    {
        metrics.observe(Handoff::Apply, queued);
        // A repeated decision still consumes its global slot. Only the first
        // occurrence can execute or deliver results to the origin.
        let result = match order.install(slot.0, batch, requests.is_empty()) {
            Err(SlotError::OutOfOrder) => return Err(invalid("application slot out of order")),
            Err(SlotError::BatchKind) => {
                return Err(invalid(
                    "application batch identity disagrees with slot kind",
                ));
            }
            Ok(Install::Empty) => None,
            Ok(Install::Replay) => {
                metrics.batch_replays.fetch_add(1, Ordering::Relaxed);
                None
            }
            Ok(Install::Execute(batch)) => {
                let local = batch == origin.batch(batch.sequence);
                let mut replies = Vec::with_capacity(if local { requests.len() } else { 0 });
                let mut reply = |response| {
                    if local {
                        replies.push(response);
                    }
                };
                match &requests {
                    DecodedBatch::Binary(body) => store.binary(body, &mut reply),
                    DecodedBatch::V16(_) => return Err(invalid("canonical V16 backend inactive")),
                    _ => {
                        for request in requests.as_slice() {
                            reply(store.scalar(request.operation));
                        }
                    }
                }
                executed += requests.len() as u64;
                local.then(|| ReplyWork::Applied {
                    batch,
                    replies,
                    queued: metrics.stamp(),
                })
            }
        };
        metrics.applied.store(order.next(), Ordering::Relaxed);
        metrics.executed.store(executed, Ordering::Relaxed);
        if let Some(result) = result {
            reply.blocking_send(result).map_err(io::Error::other)?;
        }
    }
    Err(invalid("application channel closed"))
}

fn reply_loop(mut rx: mpsc::Receiver<ReplyWork>, metrics: &Metrics) -> io::Result<()> {
    let mut waiting = BTreeMap::new();
    let mut stages = v16_profile::Stages::new(metrics.v16_sample_every);
    while let Some(work) = rx.blocking_recv() {
        let sampled = stages.begin();
        let stage = match work {
            ReplyWork::Register {
                batch,
                replies,
                queued,
            } => {
                metrics.observe(Handoff::Register, queued);
                if waiting.insert(batch, replies).is_some() {
                    return Err(invalid("duplicate batch reply registration"));
                }
                0
            }
            ReplyWork::Applied {
                batch,
                replies,
                queued,
            } => {
                metrics.observe(Handoff::Reply, queued);
                let entries = waiting
                    .remove(&batch)
                    .ok_or(invalid("unregistered local batch"))?;
                let pairs =
                    pair_replies(entries, replies).ok_or(invalid("wrong apply reply count"))?;
                for (entry, response) in pairs {
                    let _ = entry.reply.send(response);
                    if let Some(applied) = entry.applied {
                        let _ = applied.send(());
                    }
                }
                1
            }
        };
        stages.end(stage, sampled);
        stages.report("reply");
    }
    Err(invalid("reply channel closed"))
}
// Lane numbers are implicit in global wire slots. Requests route by immutable proxy identity.
enum LaneWork {
    Event(u16, Box<Event>, Option<Instant>),
    Tick,
    Wake,
}
#[allow(clippy::large_enum_variant)]
enum MergeWork {
    Decision(u64, Value, DecodedBatch, Option<Instant>),
    Snapshot(u16, Stats),
}
#[derive(Default)]
struct Progress {
    merged: AtomicU64,
    demand: AtomicU64,
}
fn lane_count_before(end: u64, lane: u16, lanes: u16) -> u64 {
    if end <= lane as u64 {
        0
    } else {
        (end - 1 - lane as u64) / lanes as u64 + 1
    }
}
fn local_message(m: PeerMessage, lanes: u16) -> (u16, PeerMessage) {
    match m {
        PeerMessage::Request(ref c) => (pipeline::partition(c.proxy_sequence, c.proxy, lanes), m),
        PeerMessage::BatchAck(id) | PeerMessage::BatchReady(id) | PeerMessage::BatchFetch(id) => {
            (pipeline::partition(id.sequence, id.proxy, lanes), m)
        }
        PeerMessage::Consensus { slot, message } => {
            let (lane, round) = pipeline::split(slot.0, lanes);
            (
                lane,
                PeerMessage::Consensus {
                    slot: Slot(round),
                    message,
                },
            )
        }
        PeerMessage::Decision { slot, value } => {
            let (lane, round) = pipeline::split(slot.0, lanes);
            (
                lane,
                PeerMessage::Decision {
                    slot: Slot(round),
                    value,
                },
            )
        }
        PeerMessage::CatchUp { from } => {
            let (lane, round) = pipeline::split(from.0, lanes);
            (lane, PeerMessage::CatchUp { from: Slot(round) })
        }
    }
}
fn global_message(m: PeerMessage, lane: u16, lanes: u16) -> io::Result<PeerMessage> {
    let slot = |s: Slot| {
        pipeline::join(lane, s.0, lanes)
            .map(Slot)
            .ok_or(invalid("global slot overflow"))
    };
    Ok(match m {
        PeerMessage::Request(_)
        | PeerMessage::BatchAck(_)
        | PeerMessage::BatchReady(_)
        | PeerMessage::BatchFetch(_) => m,
        PeerMessage::Consensus { slot: s, message } => PeerMessage::Consensus {
            slot: slot(s)?,
            message,
        },
        PeerMessage::Decision { slot: s, value } => PeerMessage::Decision {
            slot: slot(s)?,
            value,
        },
        PeerMessage::CatchUp { from } => PeerMessage::CatchUp { from: slot(from)? },
    })
}
type LaneSenders = Vec<mpsc::Sender<LaneWork>>;
struct BinaryGroup {
    batches: std::vec::IntoIter<SharedPayload>,
    replies: std::vec::IntoIter<PendingReply>,
}

struct BinaryPart {
    body: SharedPayload,
    replies: Vec<PendingReply>,
}

#[derive(Default)]
struct BinaryPending {
    parts: Vec<BinaryPart>,
    ops: usize,
    entry_bytes: usize,
}

impl BinaryPending {
    fn combine(&self, pool: &Arc<BytePool>) -> Option<SharedPayload> {
        let size = 1 + self.entry_bytes;
        let permit = pool.reserve(size)?;
        let mut body = vec![0; size].into_boxed_slice();
        body[0] = self.ops as u8;
        let mut offset = 1;
        for part in &self.parts {
            let entries = &part.body.as_slice()[1..];
            body[offset..offset + entries.len()].copy_from_slice(entries);
            offset += entries.len();
        }
        permit.publish(body.into_vec())
    }
}

struct Router {
    workers: LaneSenders,
    reply: mpsc::Sender<ReplyWork>,
    origin: Origin,
    lanes: u16,
    batch_size: usize,
    wait: Duration,
    metrics: Arc<Metrics>,
    sequence: u64,
    pending: Vec<(Operation, PendingReply)>,
    binary: BinaryPending,
    binary_target: usize,
    retained: Arc<BytePool>,
    continuations: tokio::task::JoinSet<io::Result<BinaryGroup>>,
    opened: Option<Instant>,
}

impl Router {
    async fn flush(&mut self) -> io::Result<()> {
        let Some(opened) = self.opened.take() else {
            return Ok(());
        };
        if !self.binary.parts.is_empty() {
            return self.flush_binary(opened).await;
        }
        let batch = self.origin.batch(self.sequence);
        let command = batch::build_submission(self.pending.iter().map(|entry| entry.0), batch)
            .ok_or(invalid("batch"))?;
        let replies = self.pending.drain(..).map(|(_, reply)| reply).collect();
        self.send_batch(batch, command, replies, opened).await
    }

    async fn flush_binary(&mut self, opened: Instant) -> io::Result<()> {
        let binary = std::mem::take(&mut self.binary);
        if binary.parts.len() > 1 {
            if let Some(body) = binary.combine(&self.retained) {
                self.metrics
                    .binary_combined_batches
                    .fetch_add(1, Ordering::Relaxed);
                let replies = binary
                    .parts
                    .into_iter()
                    .flat_map(|part| part.replies)
                    .collect();
                return self.send_binary(BinaryPart { body, replies }, opened).await;
            }
            // Each original body already has retained capacity. Aggregation
            // is opportunistic and cannot stall already-admitted work.
            self.metrics
                .binary_merge_fallbacks
                .fetch_add(1, Ordering::Relaxed);
        }
        for part in binary.parts {
            self.send_binary(part, opened).await?;
        }
        Ok(())
    }

    async fn send_binary(&mut self, part: BinaryPart, opened: Instant) -> io::Result<()> {
        let size = part.body.as_slice().len() as u64;
        let id = self.origin.batch(self.sequence);
        let command = batch::build_binary(part.body, id);
        self.send_batch(id, command, part.replies, opened).await?;
        self.metrics
            .binary_submitted_body_bytes
            .fetch_add(size, Ordering::Relaxed);
        self.metrics
            .binary_submitted_batches
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn enqueue_binary(&mut self, mut group: BinaryGroup) -> io::Result<()> {
        if !self.pending.is_empty() {
            self.flush().await?;
        }
        let body = group.batches.next().ok_or(invalid("empty binary group"))?;
        let entries = body.as_slice();
        let count = entries[0] as usize;
        let entry_bytes = entries.len() - 1;
        if !self.binary.parts.is_empty()
            && (self.binary.ops + count > self.batch_size
                || 1 + self.binary.entry_bytes + entry_bytes > self.binary_target)
        {
            self.flush().await?;
        }
        let mut replies: Vec<_> = group.replies.by_ref().take(count).collect();
        if group.batches.len() != 0 {
            let (send, receive) = oneshot::channel();
            replies.last_mut().expect("nonempty part").applied = Some(send);
            self.continuations.spawn(async move {
                receive.await.map_err(io::Error::other)?;
                Ok(group)
            });
        }
        if self.opened.is_none() {
            self.opened = Some(Instant::now());
        }
        self.binary.parts.push(BinaryPart { body, replies });
        self.binary.ops += count;
        self.binary.entry_bytes += entry_bytes;
        if self.binary.ops == self.batch_size || 1 + self.binary.entry_bytes >= self.binary_target {
            self.flush().await?;
        }
        Ok(())
    }

    async fn send_batch(
        &mut self,
        batch: BatchId,
        command: crate::Command,
        replies: Vec<PendingReply>,
        opened: Instant,
    ) -> io::Result<()> {
        let count = replies.len();
        let sequence = self.sequence;
        if batch != self.origin.batch(sequence)
            || BatchId::of(&command) != batch
            || batch::len(&command) != count
        {
            return Err(invalid("router batch identity or operation count mismatch"));
        }
        let lane = pipeline::partition(sequence, self.origin.peer.0, self.lanes);
        self.sequence = sequence
            .checked_add(1)
            .ok_or(invalid("proxy sequence exhausted"))?;
        // Queue registration before making this batch visible to any lane or peer.
        self.reply
            .send(ReplyWork::Register {
                batch,
                replies,
                queued: self.metrics.stamp(),
            })
            .await
            .map_err(io::Error::other)?;
        let oldest_ns = opened.elapsed().as_nanos() as u64;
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
            .full_batches
            .fetch_add(u64::from(count == self.batch_size), Ordering::Relaxed);
        self.metrics
            .batch_oldest_ns
            .fetch_add(oldest_ns, Ordering::Relaxed);
        Ok(())
    }

    async fn run(mut self, mut rx: mpsc::Receiver<ClientGroup>) -> io::Result<()> {
        loop {
            let deadline = self.opened.map(|opened| opened + self.wait);
            if deadline.is_some_and(|at| Instant::now() >= at) {
                self.flush().await?;
                continue;
            }
            let next = tokio::select! {
                group = rx.recv() => group,
                continue_group = self.continuations.join_next(), if !self.continuations.is_empty() => {
                    let ready = continue_group.expect("nonempty continuations").map_err(io::Error::other)??;
                    self.enqueue_binary(ready).await?;
                    continue;
                }
                () = async {
                    if let Some(at) = deadline { tokio::time::sleep_until(at).await; }
                    else { std::future::pending::<()>().await; }
                } => {
                    self.flush().await?;
                    continue;
                }
            };
            let group = next.ok_or(invalid("router channel closed"))?;
            self.metrics.observe(Handoff::Ingress, group.queued);
            if self
                .opened
                .is_some_and(|opened| opened.elapsed() >= self.wait)
            {
                self.flush().await?;
            }
            let replies = group.replies.into_iter().map(|reply| PendingReply {
                reply,
                _credit: group.credit.clone(),
                applied: None,
            });
            match group.operations {
                ClientOperations::Scalar(operations) => {
                    if !self.binary.parts.is_empty() {
                        self.flush().await?;
                    }
                    for (operation, reply) in operations.into_iter().zip(replies) {
                        if self.pending.is_empty() {
                            self.opened = Some(Instant::now());
                        }
                        self.pending.push((operation, reply));
                        if self.pending.len() == self.batch_size {
                            self.flush().await?;
                        }
                    }
                }
                ClientOperations::Binary { batches, .. } => {
                    self.enqueue_binary(BinaryGroup {
                        batches: batches.into_iter(),
                        replies: replies.collect::<Vec<_>>().into_iter(),
                    })
                    .await?;
                }
            }
        }
    }
}
struct LaneWorker {
    lanes: u16,
    window: u64,
    owned: BTreeMap<u16, Orderer>,
    progress: Arc<Progress>,
    net: mpsc::Sender<NetWork>,
    merge: mpsc::Sender<MergeWork>,
    metrics: Arc<Metrics>,
    seen: (u64, u64),
    idle_alarm: Option<IdleAlarm>,
}
impl LaneWorker {
    fn run_event(&mut self, lane: u16, event: Event) -> io::Result<()> {
        let owner = self
            .owned
            .get_mut(&lane)
            .ok_or(invalid("wrong lane worker"))?;
        let effects = match owner.step(event) {
            Ok(effects) => effects,
            Err(error) => {
                owner.report_identity_profile(lane, true);
                return Err(io::Error::other(error));
            }
        };
        for effect in effects {
            match effect {
                OrderEffect::Apply(slot, value, decoded) => {
                    let global = pipeline::join(lane, slot.0, self.lanes)
                        .ok_or(invalid("global slot overflow"))?;
                    self.merge
                        .blocking_send(MergeWork::Decision(
                            global,
                            value,
                            decoded,
                            self.metrics.stamp(),
                        ))
                        .map_err(io::Error::other)?;
                }
                OrderEffect::Send(peer, m) => self
                    .net
                    .blocking_send(NetWork::Send(
                        peer,
                        Box::new(global_message(m, lane, self.lanes)?),
                    ))
                    .map_err(io::Error::other)?,
                OrderEffect::Broadcast(m) => self
                    .net
                    .blocking_send(NetWork::Broadcast(Box::new(global_message(
                        m, lane, self.lanes,
                    )?)))
                    .map_err(io::Error::other)?,
                OrderEffect::Lookup(_) => {}
                OrderEffect::ProposalSample {
                    slot,
                    batch,
                    pending,
                    staged,
                    idle,
                } => {
                    let global = pipeline::join(lane, slot.0, self.lanes)
                        .ok_or(invalid("global slot overflow"))?;
                    eprintln!(
                        "rabia_proposal slot={global} lane={lane} proxy={} sequence={} incarnation={:016x}{:016x} idle={} pending={pending} staged={staged}",
                        batch.proxy,
                        batch.sequence,
                        batch.incarnation.client,
                        batch.incarnation.sequence,
                        u8::from(idle)
                    );
                }
            }
        }
        Ok(())
    }
    fn refresh(&mut self) -> io::Result<()> {
        let merged = self.progress.merged.load(Ordering::Acquire);
        let demand = self.progress.demand.load(Ordering::Acquire);
        if (merged, demand) == self.seen {
            return Ok(());
        }
        self.seen = (merged, demand);
        let end = merged.saturating_add(self.window).min(GLOBAL_LOG_LIMIT);
        let keys: Vec<_> = self.owned.keys().copied().collect();
        for lane in keys {
            self.owned.get_mut(&lane).unwrap().set_window(
                lane_count_before(end, lane, self.lanes),
                lane_count_before(demand, lane, self.lanes),
            );
            self.run_event(lane, Event::Wake)?;
        }
        Ok(())
    }
    fn service_idle_deadlines(&mut self) -> io::Result<()> {
        if self.idle_alarm.is_none() {
            return Ok(());
        }
        loop {
            let next = self
                .owned
                .iter()
                .filter_map(|(&lane, orderer)| {
                    orderer.idle_deadline().map(|deadline| (deadline, lane))
                })
                .min();
            match next {
                Some((deadline, lane)) if deadline <= std::time::Instant::now() => {
                    self.run_event(lane, Event::Wake)?;
                    if self.owned[&lane].idle_deadline() == Some(deadline) {
                        return Err(invalid("idle grace deadline did not resolve"));
                    }
                }
                other => {
                    self.idle_alarm
                        .as_mut()
                        .unwrap()
                        .set(other.map(|(deadline, _)| deadline));
                    return Ok(());
                }
            }
        }
    }
    fn run(mut self, mut rx: mpsc::Receiver<LaneWork>) -> io::Result<()> {
        self.refresh()?;
        self.service_idle_deadlines()?;
        while let Some(work) = rx.blocking_recv() {
            if let LaneWork::Event(_, _, queued) = &work {
                self.metrics.observe(Handoff::Propose, *queued);
            }
            self.refresh()?;
            match work {
                LaneWork::Event(lane, event, _) => self.run_event(lane, *event)?,
                LaneWork::Wake => {}
                LaneWork::Tick => {
                    let keys: Vec<_> = self.owned.keys().copied().collect();
                    for lane in keys {
                        self.run_event(lane, Event::Tick)?;
                        self.owned[&lane].report_identity_profile(lane, false);
                        self.merge
                            .blocking_send(MergeWork::Snapshot(lane, self.owned[&lane].stats()))
                            .map_err(io::Error::other)?;
                    }
                }
            }
            self.service_idle_deadlines()?;
        }
        Err(invalid("lane channel closed"))
    }
}
/// Pair the local decoded projection with the exact slot chosen by Window.
/// The sidecar has the same capacity and modulo indexing as the value ring.
struct MergeBuffer {
    window: Window,
    decoded: Vec<Option<(u64, DecodedBatch)>>,
}
impl MergeBuffer {
    fn new(capacity: usize) -> Self {
        Self {
            window: Window::new(capacity),
            decoded: vec![None; capacity],
        }
    }

    fn offer(&mut self, slot: u64, value: Value, batch: DecodedBatch) -> io::Result<()> {
        let index = (slot % self.decoded.len() as u64) as usize;
        if self.decoded[index].is_some() || self.window.offer(slot, value) != Offer::Inserted {
            return Err(invalid("duplicate/conflicting/outside decision from lane"));
        }
        self.decoded[index] = Some((slot, batch));
        Ok(())
    }

    fn pop(&mut self) -> io::Result<Option<(u64, Value, DecodedBatch)>> {
        let Some((slot, value)) = self.window.pop() else {
            return Ok(None);
        };
        let index = (slot % self.decoded.len() as u64) as usize;
        match self.decoded[index].take() {
            Some((tag, batch)) if tag == slot => Ok(Some((slot, value, batch))),
            _ => Err(invalid("missing decoded decision for merged slot")),
        }
    }
}
struct Merger {
    lanes: u16,
    buffer: MergeBuffer,
    workers: LaneSenders,
    progress: Arc<Progress>,
    metrics: Arc<Metrics>,
    app: mpsc::Sender<AppWork>,
    own: PeerId,
    report: bool,
    admission: (usize, Arc<Semaphore>),
    admission_bytes: (usize, Arc<Semaphore>),
    retained_client: Arc<BytePool>,
    retained_peer: Arc<BytePool>,
}
impl Merger {
    fn run(mut self, mut rx: mpsc::Receiver<MergeWork>) -> io::Result<()> {
        let mut samples = vec![Stats::default(); self.lanes as usize];
        let mut buffered = 0u64;
        let mut peak = 0u64;
        let mut out_of_order = 0u64;
        let mut idle = 0u64;
        let mut last = std::time::Instant::now();
        let mut reported_dropped = 0;
        let mut transfer = v16_profile::Stages::new(self.metrics.v16_sample_every);
        let report_interval = if self.metrics.handoffs.is_some() {
            Duration::from_millis(250)
        } else {
            Duration::from_secs(1)
        };
        while let Some(work) = rx.blocking_recv() {
            match work {
                MergeWork::Decision(slot, value, batch, queued) => {
                    self.metrics.observe(Handoff::Decide, queued);
                    self.buffer.offer(slot, value.clone(), batch)?;
                    buffered += 1;
                    peak = peak.max(buffered);
                    if slot != self.buffer.window.next() {
                        out_of_order += 1;
                    }
                    let (lane, _) = pipeline::split(slot, self.lanes);
                    let mut changed = false;
                    if matches!(&value,Value::Command(c) if !pipeline::is_idle(c,lane)) {
                        let end = slot.checked_add(1).ok_or(invalid("demand overflow"))?;
                        if end > self.progress.demand.load(Ordering::Relaxed) {
                            self.progress.demand.store(end, Ordering::Release);
                            changed = true;
                        }
                    }
                    while let Some((s, v, batch)) = self.buffer.pop()? {
                        let (lane, _) = pipeline::split(s, self.lanes);
                        if self.metrics.handoffs.is_some() && sample_slot(s) {
                            let kind = match &v {
                                Value::Empty => "empty",
                                Value::Command(c) if pipeline::is_idle(c, lane) => "idle",
                                Value::Command(_) => "batch",
                            };
                            eprintln!(
                                "rabia_decision replica={} slot={s} lane={lane} kind={kind}",
                                self.own.0
                            );
                        }
                        if matches!(&v,Value::Command(c) if pipeline::is_idle(c,lane)) {
                            idle += 1;
                        }
                        let v = pipeline::normalize(v, lane);
                        if matches!(v, Value::Empty) != batch.is_empty() {
                            return Err(invalid("decoded decision disagrees with slot kind"));
                        }
                        let id = match v {
                            Value::Empty => None,
                            Value::Command(command) => Some(BatchId::of(&command)),
                        };
                        let sampled = transfer.begin();
                        self.app
                            .blocking_send(AppWork {
                                slot: Slot(s),
                                batch: id,
                                requests: batch,
                                queued: self.metrics.stamp(),
                            })
                            .map_err(io::Error::other)?;
                        transfer.end(0, sampled);
                        transfer.report("merge_send");
                        buffered -= 1;
                        self.progress.merged.store(s + 1, Ordering::Release);
                        changed = true;
                    }
                    if changed {
                        // Nonblocking wake; busy workers read watermarks before every event.
                        for tx in &self.workers {
                            match tx.try_send(LaneWork::Wake) {
                                Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => {}
                                Err(mpsc::error::TrySendError::Closed(_)) => {
                                    return Err(invalid("lane stopped"));
                                }
                            }
                        }
                    }
                }
                MergeWork::Snapshot(lane, s) => {
                    samples[lane as usize] = s;
                    let dropped = self.metrics.dropped.load(Ordering::Relaxed);
                    if dropped != reported_dropped {
                        eprintln!(
                            "replica {}: outbound queue drops (cumulative): {}",
                            self.own.0, dropped
                        );
                        reported_dropped = dropped;
                    }
                    if self.report && last.elapsed() >= report_interval {
                        let sum = |f: fn(&Stats) -> u64| samples.iter().map(f).sum::<u64>();
                        let merged = self.progress.merged.load(Ordering::Relaxed);
                        let applied = self.metrics.applied.load(Ordering::Relaxed);
                        eprintln!(
                            "rabia_stats replica={} installed={} nonempty={} empty={} batch_entries={} new_requests={} local_decisions={} local_fast={} local_slow={} local_phases={} coin_requests={} learned={} applied={} executed={} merged={} demand={} buffered={} peak_buffered={} out_of_order={} idle={} lanes={} future_buffered={} catchup_requests={} catchup_decisions={} ingress_waits={} outbound_drops={} admitted_ops={} rejected_ops={} reserved_ops={} pending_batches={} submitted_batches={} submitted_ops={} full_batches={} batch_oldest_ns={} batch_decodes={} batch_decode_reuses={} decision_decode_skips={} pending_batches_examined={} batch_replays={} staged_batches={} spreader_acks={} spreader_released={} spreader_fetches={} spreader_ready_ns={} idle_grace_started={} idle_grace_ready={} idle_grace_early_ready={} idle_grace_expired={} idle_grace_learned={} idle_grace_wait_ns={} idle_grace_overrun_ns={} future_consensus_buffered={} future_consensus_received={} future_consensus_retained={} future_consensus_duplicates={} future_consensus_dropped={} future_consensus_replayed={} future_consensus_superseded={}{}",
                            self.own.0,
                            sum(|s| s.installed),
                            sum(|s| s.nonempty),
                            sum(|s| s.empty),
                            sum(|s| s.batch_entries),
                            sum(|s| s.new_requests),
                            sum(|s| s.local_decisions),
                            sum(|s| s.local_fast),
                            sum(|s| s.local_slow),
                            sum(|s| s.local_phases),
                            sum(|s| s.coin_requests),
                            sum(|s| s.learned),
                            applied,
                            self.metrics.executed.load(Ordering::Relaxed),
                            merged,
                            self.progress.demand.load(Ordering::Relaxed),
                            buffered,
                            peak,
                            out_of_order,
                            idle,
                            self.lanes,
                            sum(|s| s.future_buffered),
                            sum(|s| s.catchup_requests),
                            sum(|s| s.catchup_decisions),
                            self.metrics.ingress_waits.load(Ordering::Relaxed),
                            dropped,
                            self.metrics.admitted_ops.load(Ordering::Relaxed),
                            self.metrics.rejected_ops.load(Ordering::Relaxed),
                            self.admission.0 - self.admission.1.available_permits(),
                            sum(|s| s.pending_batches),
                            self.metrics.submitted_batches.load(Ordering::Relaxed),
                            self.metrics.submitted_ops.load(Ordering::Relaxed),
                            self.metrics.full_batches.load(Ordering::Relaxed),
                            self.metrics.batch_oldest_ns.load(Ordering::Relaxed),
                            sum(|s| s.batch_decodes),
                            sum(|s| s.batch_decode_reuses),
                            sum(|s| s.decision_decode_skips),
                            sum(|s| s.pending_batches_examined),
                            self.metrics.batch_replays.load(Ordering::Relaxed),
                            sum(|s| s.staged_batches),
                            sum(|s| s.spreader_acks),
                            sum(|s| s.spreader_released),
                            sum(|s| s.spreader_fetches),
                            sum(|s| s.spreader_ready_ns),
                            sum(|s| s.idle_grace_started),
                            sum(|s| s.idle_grace_ready),
                            sum(|s| s.idle_grace_early_ready),
                            sum(|s| s.idle_grace_expired),
                            sum(|s| s.idle_grace_learned),
                            sum(|s| s.idle_grace_wait_ns),
                            sum(|s| s.idle_grace_overrun_ns),
                            sum(|s| s.future_consensus_buffered),
                            sum(|s| s.future_consensus_received),
                            sum(|s| s.future_consensus_retained),
                            sum(|s| s.future_consensus_duplicates),
                            sum(|s| s.future_consensus_dropped),
                            sum(|s| s.future_consensus_replayed),
                            sum(|s| s.future_consensus_superseded),
                            format_args!(
                                " admission_live_bytes={} retained_client_refusals={} retained_peer_refusals={} retained_client_charged_bytes={} retained_peer_charged_bytes={} future_consensus_bytes={} future_consensus_count_drops={} future_consensus_byte_drops={} future_consensus_slot_drops={} catchup_pages={} catchup_bytes={} binary_submitted_body_bytes={} binary_submitted_batches={} binary_combined_batches={} binary_merge_fallbacks={} canonical_repack_windows={} canonical_repack_chunks={}{}{}{}",
                                self.admission_bytes.0 - self.admission_bytes.1.available_permits(),
                                self.metrics
                                    .retained_client_refusals
                                    .load(Ordering::Relaxed),
                                self.metrics.retained_peer_refusals.load(Ordering::Relaxed),
                                self.retained_client.charged(),
                                self.retained_peer.charged(),
                                sum(|s| s.future_consensus_bytes),
                                sum(|s| s.future_consensus_count_drops),
                                sum(|s| s.future_consensus_byte_drops),
                                sum(|s| s.future_consensus_slot_drops),
                                sum(|s| s.catchup_pages),
                                sum(|s| s.catchup_bytes),
                                self.metrics
                                    .binary_submitted_body_bytes
                                    .load(Ordering::Relaxed),
                                self.metrics
                                    .binary_submitted_batches
                                    .load(Ordering::Relaxed),
                                self.metrics.binary_combined_batches.load(Ordering::Relaxed),
                                self.metrics.binary_merge_fallbacks.load(Ordering::Relaxed),
                                self.metrics
                                    .canonical_repack_windows
                                    .load(Ordering::Relaxed),
                                self.metrics.canonical_repack_chunks.load(Ordering::Relaxed),
                                peer_queue::fields(&self.metrics.peer_queues, self.own.0),
                                peer_plane_fields(&self.metrics.peer_plane_queues, self.own.0),
                                self.metrics.profile_fields()
                            ),
                        );
                        if self.metrics.v16_pool_snapshot {
                            self.retained_client.report_snapshot("client");
                            self.retained_peer.report_snapshot("peer");
                        }
                        last = std::time::Instant::now();
                    }
                }
            }
        }
        Err(invalid("merger channel closed"))
    }
}
fn peer_plane_fields(planes: &[Vec<Arc<QueueStats>>; 3], own: u16) -> String {
    let mut out = String::new();
    for plane in PeerPlane::ALL {
        let queues = &planes[plane.index()];
        if !queues.is_empty() {
            let prefix = format!("outbound_{}", plane.name());
            out.push_str(&peer_queue::named_fields(
                queues,
                own,
                &format!("peerq_{}", plane.name()),
                &prefix,
            ));
            out.push_str(&peer_queue::writer_fields(queues, own, &prefix));
        }
    }
    out
}

fn enqueue(
    writers: &[Option<PeerWriter>],
    peer: PeerId,
    frame: SharedPayload,
    metrics: &Metrics,
) -> io::Result<()> {
    let tx = writers
        .get(peer.0 as usize)
        .ok_or(invalid("effect destination"))?;
    if let Some(writer) = tx {
        let charge = u32::try_from(frame.capacity()).map_err(io::Error::other)?;
        let Ok(credit) = writer.bytes.clone().try_acquire_many_owned(charge) else {
            writer.stats.byte_drop();
            if let Some(plane) = &writer.plane_stats {
                plane.byte_drop();
            }
            metrics.dropped.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        };
        match writer.tx.try_reserve() {
            Ok(slot) => {
                let credit = writer
                    .stats
                    .track(charge, credit, writer.plane_stats.as_ref());
                slot.send(QueuedFrame {
                    frame,
                    queued: if writer.plane_stats.is_some() {
                        metrics.stamp()
                    } else {
                        None
                    },
                    _credit: credit,
                });
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                writer.stats.count_drop();
                if let Some(plane) = &writer.plane_stats {
                    plane.count_drop();
                }
                metrics.dropped.fetch_add(1, Ordering::Relaxed);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Err(invalid("peer writer stopped"));
            }
        }
    }
    Ok(())
}
type PeerWriters = Vec<Option<PeerWriter>>;
async fn dispatch(
    mut outgoing: mpsc::Receiver<NetWork>,
    writers: Arc<[PeerWriters; 3]>,
    metrics: Arc<Metrics>,
    isolated: bool,
) -> io::Result<()> {
    while let Some(work) = outgoing.recv().await {
        let (destination, message) = match work {
            NetWork::Send(peer, m) => (Some(peer), m),
            NetWork::Broadcast(m) => (None, m),
        };
        let plane = if isolated {
            PeerPlane::classify(&message, destination.is_some())
        } else {
            PeerPlane::Control
        };
        let writers = &writers[plane.index()];
        let bytes = wire::encode_framed(&message).map_err(|_| invalid("encoded peer frame"))?;
        let frame = SharedPayload::from_vec(bytes, MAX_FRAME + wire::PEER_PREFIX)
            .ok_or(invalid("encoded frame length"))?;
        if let Some(peer) = destination {
            enqueue(writers, peer, frame, &metrics)?;
        } else {
            for i in 0..writers.len() {
                enqueue(writers, PeerId(i as u16), frame.share(), &metrics)?;
            }
        }
    }
    Err(invalid("network channel closed"))
}
async fn peer_service(
    c: Arc<Cluster>,
    own: PeerId,
    outgoing: Vec<mpsc::Receiver<NetWork>>,
    workers: Arc<LaneSenders>,
    batch: usize,
    metrics: Arc<Metrics>,
    retained: Arc<BytePool>,
) -> io::Result<()> {
    let listener = TcpListener::bind(c.nodes[own.0 as usize].peer).await?;
    let queue = setting("RABIA_QUEUE_CAPACITY", DEFAULT_QUEUE, MAX_QUEUE)?;
    let largest = MAX_FRAME + wire::PEER_PREFIX;
    let plane_count = if c.peer_planes {
        PeerPlane::ALL.len()
    } else {
        1
    };
    if queue < plane_count {
        return Err(invalid("peer queue slots cannot cover all planes"));
    }
    // Preserve the single configured per-destination framed-byte ceiling.
    // Every plane must independently hold at least one largest frame.
    let minimum = largest * plane_count;
    let default_bytes = (queue + batch)
        .saturating_mul(wire::LEGACY_FRAME + wire::PEER_PREFIX)
        .clamp(minimum, DEFAULT_PEER_QUEUE_BYTES.max(minimum));
    let byte_limit = setting_range(
        "RABIA_PEER_QUEUE_BYTES",
        default_bytes,
        minimum,
        MAX_BYTE_SETTING,
    )?;
    let mut writers: [PeerWriters; 3] = std::array::from_fn(|_| Vec::new());
    for plane in PeerPlane::ALL.into_iter().take(plane_count) {
        let (plane_queue, plane_bytes, plane_batch) = if c.peer_planes {
            (
                plane.share(queue),
                plane.share(byte_limit),
                plane.share(batch.max(plane_count)),
            )
        } else {
            (queue, byte_limit, batch)
        };
        let peers = &mut writers[plane.index()];
        for i in 0..c.nodes.len() {
            if i == own.0 as usize {
                peers.push(None);
                continue;
            }
            let (send, recv) = mpsc::channel(plane_queue);
            let stats = c
                .peer_planes
                .then(|| metrics.peer_plane_queues[plane.index()][i].clone());
            peers.push(Some(PeerWriter {
                tx: send,
                bytes: Arc::new(Semaphore::new(plane_bytes)),
                stats: metrics.peer_queues[i].clone(),
                plane_stats: stats.clone(),
            }));
            tokio::spawn(peer_writer(
                c.clone(),
                own,
                PeerId(i as u16),
                plane,
                recv,
                plane_batch,
                stats,
            ));
        }
    }
    let writers = Arc::new(writers);
    // Each consensus worker has its own dispatch task/queue. Tasks may
    // execute concurrently on the peer runtime; per-lane order is preserved
    // within each plane, but no cross-plane arrival order is promised.
    let mut dispatchers = tokio::task::JoinSet::new();
    for rx in outgoing {
        dispatchers.spawn(dispatch(
            rx,
            writers.clone(),
            metrics.clone(),
            c.peer_planes,
        ));
    }
    let slots = Arc::new(Semaphore::new(c.nodes.len() * 2 + 8));
    let readers = c.peer_planes.then(|| {
        Arc::new(std::array::from_fn(|_| {
            Arc::new(Semaphore::new(c.nodes.len() * 2 + 8))
        }))
    });
    let recovery_ms = setting("RABIA_RECOVERY_INTERVAL_MS", 200, 60_000)?;
    let mut tick = interval(Duration::from_millis(recovery_ms as u64));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            accepted=listener.accept()=>{
                let (s,_)=accepted?;
                if let Ok(permit)=slots.clone().try_acquire_owned(){
                    let c=c.clone();let workers=workers.clone();let metrics=metrics.clone();
                    let retained=retained.clone();
                    let admission = if let Some(readers) = &readers {
                        ReaderAdmission::Isolated { handshake: permit, readers: readers.clone() }
                    } else {
                        ReaderAdmission::Legacy(permit)
                    };
                    tokio::spawn(async move{let _=peer_reader(c,own,s,workers,metrics,retained,admission).await;});
                }
            }
            result=dispatchers.join_next()=>{
                match result {
                    Some(Ok(Err(e)))=>return Err(e),
                    Some(Err(e))=>return Err(io::Error::other(e)),
                    _=>return Err(invalid("dispatcher stopped")),
                }
            }
            _=tick.tick()=>{
                // Recovery must run even while the client router waits for
                // a split binary group to apply its previous chunk.
                for tx in workers.iter() {
                    match tx.try_send(LaneWork::Tick) {
                        Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => {},
                        Err(mpsc::error::TrySendError::Closed(_)) => return Err(invalid("ordering stopped")),
                    }
                }
            }
        }
    }
}
async fn client_service(
    addr: SocketAddr,
    admission: Admission,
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
fn setting(name: &str, default: usize, max: usize) -> io::Result<usize> {
    setting_range(name, default, 1, max)
}
fn setting_range(name: &str, default: usize, min: usize, max: usize) -> io::Result<usize> {
    let value = match std::env::var(name) {
        Ok(v) => v.parse::<usize>().map_err(|_| invalid(name))?,
        Err(std::env::VarError::NotPresent) => default,
        Err(_) => return Err(invalid(name)),
    };
    if !(min..=max).contains(&value) {
        return Err(invalid(name));
    }
    Ok(value)
}
fn worker(
    name: &str,
    fault: mpsc::Sender<String>,
    run: impl FnOnce() -> io::Result<()> + Send + 'static,
) -> io::Result<()> {
    let label = name.to_owned();
    std::thread::Builder::new()
        .name(label.clone())
        .spawn(move || {
            let failure = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
                Ok(Ok(())) => "unexpected worker exit".to_owned(),
                Ok(Err(e)) => e.to_string(),
                Err(_) => "worker panicked".to_owned(),
            };
            let _ = fault.blocking_send(format!("{label}: {failure}"));
        })?;
    Ok(())
}
fn io_runtime(name: &str, threads: usize) -> io::Result<tokio::runtime::Runtime> {
    if threads == 1 {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    } else {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name(name)
            .enable_all()
            .build()
    }
}
/// Independent scheduling domains. The binary treats any owner failure as
/// process-terminal; no worker is restarted with lost volatile state.
pub async fn serve(c: Cluster, own: PeerId) -> io::Result<()> {
    serve_mode(c, own, None).await
}

// The private canonical test fixture is the only caller supplying a
// canonical policy. The normal server cannot activate it.
async fn serve_mode(
    mut c: Cluster,
    own: PeerId,
    canonical: Option<crate::v16_policy::Policy>,
) -> io::Result<()> {
    let node = c
        .nodes
        .get(own.0 as usize)
        .ok_or(invalid("local ID"))?
        .clone();
    c.weak_mvc_all = setting_range("RABIA_WEAK_MVC_ALL", 0, 0, 1)? == 1;
    c.peer_planes = setting_range("RABIA_PEER_PLANES", 0, 0, 1)? == 1;
    eprintln!("EXPERIMENT peer_planes={}", u8::from(c.peer_planes));
    let ordered_point = setting_range("RABIA_V16_POINT_BENCH", 0, 0, 1)? == 1;
    if canonical.is_some() && ordered_point {
        return Err(invalid("cannot combine canonical and point backends"));
    }
    c.policy = canonical.or_else(|| ordered_point.then(v16_point::policy));
    let policy = c.policy;
    let canonical_repack = if let Some(policy) = canonical {
        let operations = setting_range(
            "RABIA_CANONICAL_TEST_REPACK_OPS",
            0,
            0,
            policy.commands().operations,
        )?;
        if operations == 0 {
            None
        } else {
            if setting_range("RABIA_CANONICAL_TEST_ENCODER_SLOTS", 0, 0, MAX_QUEUE)? != 0 {
                return Err(invalid("canonical repack requires inline encoding"));
            }
            Some((
                operations,
                setting_range(
                    "RABIA_CANONICAL_TEST_REPACK_BYTES",
                    policy.commands().batch_bytes,
                    crate::v16_wire::MIN_COMMAND_BYTES,
                    policy.commands().batch_bytes,
                )?,
            ))
        }
    } else {
        None
    };
    let canonical_budget = if canonical.is_some() {
        Some(Arc::new(
            crate::v16_reply_budget::ReplyBudget::new(setting_range(
                "RABIA_CANONICAL_TEST_REPLY_BYTES",
                64 * 1024 * 1024,
                1,
                MAX_BYTE_SETTING,
            )?)
            .ok_or(invalid("canonical reply budget"))?,
        ))
    } else {
        None
    };
    eprintln!(
        "EXPERIMENT application_backend={}",
        if canonical.is_some() {
            "v16-canonical-test-only"
        } else if ordered_point {
            "v16-ordered-point"
        } else {
            "v15-fingerprint"
        }
    );
    let config = Config::new(c.nodes.len() as u16)
        .map_err(io::Error::other)?
        .with_all_members(c.weak_mvc_all);
    let recovery_ms = setting("RABIA_RECOVERY_INTERVAL_MS", 200, 60_000)?;
    eprintln!(
        "EXPERIMENT weak_mvc_all={} recovery_interval_ms={recovery_ms}",
        u8::from(c.weak_mvc_all)
    );
    let lanes = setting("RABIA_PIPELINE_LANES", 1, 64)? as u16;
    let worker_count = setting("RABIA_CONSENSUS_WORKERS", 1, lanes as usize)?;
    let rounds = setting("RABIA_PIPELINE_ROUNDS", 2, 64)?;
    let window = rounds * lanes as usize;
    let batch_size = setting("RABIA_CONSENSUS_BATCH", 1, crate::MAX_BATCH)?;
    let binary_target = setting(
        "RABIA_BINARY_BATCH_TARGET_BYTES",
        TARGET_BINARY_BATCH_BYTES,
        binary::MAX_BATCH_BYTES,
    )?;
    let peer_batch = setting("RABIA_PEER_BATCH", 16, 64)?;
    let client_workers = setting("RABIA_CLIENT_WORKERS", 1, 64)?;
    let peer_workers = setting("RABIA_PEER_WORKERS", 1, 64)?;
    let app_window = setting("RABIA_APP_WINDOW", 64, 4096)?;
    let largest_frame = MAX_FRAME + wire::PEER_PREFIX;
    let future_bytes = setting_range(
        "RABIA_FUTURE_CONSENSUS_BYTES_PER_LANE",
        crate::smr::DEFAULT_RECOVERY_BYTES,
        largest_frame,
        MAX_BYTE_SETTING,
    )?;
    let catchup_bytes = setting_range(
        "RABIA_CATCHUP_PAGE_BYTES",
        crate::smr::DEFAULT_RECOVERY_BYTES,
        wire::MAX_DECISION_FRAME,
        MAX_BYTE_SETTING,
    )?;
    let queue = setting("RABIA_QUEUE_CAPACITY", DEFAULT_QUEUE, MAX_QUEUE)?;
    let operation_limit = setting(
        "RABIA_ADMISSION_OPERATIONS",
        DEFAULT_ADMISSION_OPERATIONS,
        MAX_QUEUE,
    )?;
    let admission_byte_limit = setting_range(
        "RABIA_ADMISSION_BYTES",
        DEFAULT_ADMISSION_BYTES,
        1,
        MAX_BYTE_SETTING,
    )?;
    let retained = BytePool::new(setting_range(
        "RABIA_RETAINED_CLIENT_BYTES",
        DEFAULT_RETAINED_BYTES,
        binary::MAX_BATCH_BYTES + BODY_OVERHEAD,
        MAX_BYTE_SETTING,
    )?);
    let retained_peer = BytePool::new(setting_range(
        "RABIA_RETAINED_PEER_BYTES",
        DEFAULT_RETAINED_BYTES,
        binary::MAX_BATCH_BYTES + BODY_OVERHEAD,
        MAX_BYTE_SETTING,
    )?);
    let connections = setting(
        "RABIA_CLIENT_CONNECTIONS",
        DEFAULT_CLIENT_CONNECTIONS,
        MAX_QUEUE,
    )?;
    let wait = Duration::from_micros(setting_range("RABIA_BATCH_WAIT_US", 0, 0, 100_000)? as u64);
    let profile = std::env::var_os("RABIA_PROFILE").is_some_and(|v| v == "1");
    let v16_sample_every = setting_range("RABIA_V16_SAMPLE_EVERY", 0, 0, 65536)?;
    let v16_pool_snapshot = setting_range("RABIA_V16_POOL_SNAPSHOT", 0, 0, 1)? == 1;
    let report = profile
        || v16_sample_every != 0
        || v16_pool_snapshot
        || std::env::var_os("RABIA_STATS").is_some_and(|v| v == "1");
    eprintln!(
        "EXPERIMENT v16_sample_every={v16_sample_every} v16_pool_snapshot={}",
        u8::from(v16_pool_snapshot)
    );
    c.lanes = lanes;
    c.spreader = setting_range("RABIA_BATCH_SPREADER", 0, 0, 1)? == 1;
    c.idle_proposals = setting_range("RABIA_IDLE_PROPOSALS", 1, 0, 1)? == 1;
    let idle_grace =
        Duration::from_micros(setting_range("RABIA_IDLE_GRACE_US", 0, 0, 100_000)? as u64);
    let (idle_timers, alarms) = if c.idle_proposals && c.spreader && !idle_grace.is_zero() {
        let (timers, alarms) = IdleTimers::new(worker_count);
        (Some(timers), alarms)
    } else {
        (None, Vec::new())
    };
    let mut alarms = alarms.into_iter();
    let origin = Origin::new(own)?;
    let c = Arc::new(c);
    let metrics = Arc::new(Metrics {
        handoffs: profile.then(Box::default),
        v16_sample_every,
        v16_pool_snapshot,
        peer_queues: (0..c.nodes.len())
            .map(|_| Arc::new(QueueStats::default()))
            .collect(),
        peer_plane_queues: std::array::from_fn(|_| {
            if c.peer_planes {
                (0..c.nodes.len())
                    .map(|_| Arc::new(QueueStats::default()))
                    .collect()
            } else {
                Vec::new()
            }
        }),
        ..Metrics::default()
    });
    let progress = Arc::new(Progress::default());
    let (input_tx, input_rx) = mpsc::channel(queue);
    let admission = Admission {
        input: input_tx,
        credits: Arc::new(Semaphore::new(operation_limit)),
        bytes: Arc::new(Semaphore::new(admission_byte_limit)),
        retained,
        binary_batch_size: batch_size,
        binary_batch_bytes: binary_target,
        policy,
        metrics: metrics.clone(),
    };
    let (app_tx, app_rx) = mpsc::channel(app_window);
    let (reply_tx, reply_rx) = mpsc::channel(app_window);
    let mut outgoing = Vec::with_capacity(worker_count);
    let (merge_tx, merge_rx) = mpsc::channel(window + lanes as usize);
    let (fault_tx, mut fault_rx) = mpsc::channel(worker_count + 6);
    let mut workers = Vec::new();
    for w in 0..worker_count {
        let mut owned = BTreeMap::new();
        for lane in (w..lanes as usize).step_by(worker_count) {
            let limits = Limits {
                max_log: lane_count_before(GLOBAL_LOG_LIMIT, lane as u16, lanes) as usize,
                ..Limits::default()
            };
            let mut o =
                Orderer::new_stateless(config, own, c.seed, limits).map_err(io::Error::other)?;
            o.configure_lane(lane as u16, lanes);
            if let Some(policy) = policy {
                o.configure_policy(policy);
            }
            o.configure_identity_profile(v16_sample_every);
            o.configure_recovery_bytes(future_bytes, catchup_bytes);
            o.configure_spreader(c.spreader, profile);
            o.configure_idle_proposals(c.idle_proposals);
            o.configure_idle_grace(idle_grace);
            owned.insert(lane as u16, o);
        }
        let (tx, rx) = mpsc::channel(queue);
        let (net_tx, net_rx) = mpsc::channel(queue);
        outgoing.push(net_rx);
        workers.push(tx);
        let owner = LaneWorker {
            lanes,
            window: window as u64,
            owned,
            progress: progress.clone(),
            net: net_tx,
            merge: merge_tx.clone(),
            metrics: metrics.clone(),
            seen: (u64::MAX, u64::MAX),
            idle_alarm: alarms.next(),
        };
        worker(&format!("rabia-lane-{w}"), fault_tx.clone(), move || {
            owner.run(rx)
        })?;
    }
    if let Some(timers) = idle_timers {
        let receivers = workers.iter().map(mpsc::Sender::downgrade).collect();
        worker("rabia-idle-time", fault_tx.clone(), move || {
            timers.run(receivers);
            Ok(())
        })?;
    }
    drop(merge_tx);
    // Opt-in independent backing budget, private fixture only. Zero leaves
    // the previously qualified path unchanged.
    let canonical_pool = if canonical.is_some() {
        let bytes = setting_range("RABIA_CANONICAL_TEST_VALUE_BYTES", 0, 0, MAX_BYTE_SETTING)?;
        (bytes != 0).then(|| BytePool::new_unique(bytes))
    } else {
        None
    };
    let canonical_encoder = if canonical.is_some() {
        let slots = setting_range("RABIA_CANONICAL_TEST_ENCODER_SLOTS", 0, 0, MAX_QUEUE)?;
        if slots == 0 {
            None
        } else {
            let (tx, rx) = mpsc::channel(slots);
            worker("rabia-encode", fault_tx.clone(), move || {
                v16_canonical::run_encoder(rx)
            })?;
            Some(tx)
        }
    } else {
        None
    };
    let canonical_pending = canonical.map(|_| v16_canonical::pending_map());
    let m = metrics.clone();
    if let (Some(policy), Some(pending)) = (canonical, canonical_pending.clone()) {
        let pool = canonical_pool.clone();
        worker("rabia-apply", fault_tx.clone(), move || {
            v16_canonical::run_application(app_rx, pending, m, origin, policy, pool)
        })?;
        drop(reply_rx);
    } else {
        let apply_reply = reply_tx.clone();
        worker("rabia-apply", fault_tx.clone(), move || {
            if let Some(policy) = policy {
                v16_point::run(app_rx, apply_reply, m, origin, policy)
            } else {
                application_loop(app_rx, apply_reply, m, origin)
            }
        })?;
        let m = metrics.clone();
        worker("rabia-reply", fault_tx.clone(), move || {
            reply_loop(reply_rx, &m)
        })?;
    }
    let merger = Merger {
        lanes,
        buffer: MergeBuffer::new(window),
        workers: workers.clone(),
        progress,
        metrics: metrics.clone(),
        app: app_tx,
        own,
        report,
        admission: (operation_limit, admission.credits.clone()),
        admission_bytes: (admission_byte_limit, admission.bytes.clone()),
        retained_client: admission.retained.clone(),
        retained_peer: retained_peer.clone(),
    };
    worker("rabia-merge", fault_tx.clone(), move || {
        merger.run(merge_rx)
    })?;
    let peer_routes = Arc::new(workers.clone());
    if let (Some(policy), Some(pending), Some(budget)) =
        (canonical, canonical_pending, canonical_budget)
    {
        drop(input_rx);
        drop(reply_tx);
        let (input, rx) = mpsc::channel(queue);
        let repack = canonical_repack.map(|(max_operations, max_bytes)| {
            eprintln!(
                "EXPERIMENT canonical_repack_ops={max_operations} canonical_repack_bytes={max_bytes}"
            );
            v16_canonical::RepackResources {
                max_operations,
                max_bytes,
                retained: admission.retained.clone(),
                budget: budget.clone(),
                value_pool: canonical_pool.clone(),
            }
        });
        let ingress = v16_canonical::Ingress::new(
            &admission,
            input,
            policy,
            budget,
            canonical_pool,
            canonical_encoder,
        );
        let m = metrics.clone();
        worker("rabia-router", fault_tx.clone(), move || {
            io_runtime("rabia-router", 1)?.block_on(v16_canonical::run_router(
                rx,
                workers,
                pending,
                m,
                origin,
                lanes,
                (policy, repack),
            ))
        })?;
        worker("rabia-client", fault_tx.clone(), move || {
            io_runtime("rabia-client-io", client_workers)?.block_on(v16_canonical::client_service(
                node.client,
                ingress,
                connections,
            ))
        })?;
    } else {
        let router = Router {
            workers,
            reply: reply_tx,
            origin,
            lanes,
            batch_size,
            wait,
            metrics: metrics.clone(),
            sequence: 0,
            pending: Vec::with_capacity(batch_size),
            binary: BinaryPending::default(),
            binary_target,
            retained: admission.retained.clone(),
            continuations: tokio::task::JoinSet::new(),
            opened: None,
        };
        worker("rabia-router", fault_tx.clone(), move || {
            io_runtime("rabia-router", 1)?.block_on(router.run(input_rx))
        })?;
        worker("rabia-client", fault_tx.clone(), move || {
            io_runtime("rabia-client-io", client_workers)?.block_on(client_service(
                node.client,
                admission,
                connections,
            ))
        })?;
    }
    worker("rabia-peer", fault_tx, move || {
        io_runtime("rabia-peer-io", peer_workers)?.block_on(peer_service(
            c,
            own,
            outgoing,
            peer_routes,
            peer_batch,
            metrics,
            retained_peer,
        ))
    })?;
    Err(io::Error::other(
        fault_rx
            .recv()
            .await
            .unwrap_or_else(|| "all workers stopped".to_owned()),
    ))
}
/// What the client can conclude about a submission after sending it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmissionOutcome {
    RejectedBeforeAdmission,
    Unknown { confirmed_replies: usize },
    AppliedResponseUnrepresentable,
}

/// Available via `io::Error::get_ref` and `downcast_ref` on submission errors.
#[derive(Debug)]
pub struct SubmissionError {
    pub outcome: SubmissionOutcome,
    cause: io::Error,
}

impl std::fmt::Display for SubmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.outcome {
            SubmissionOutcome::Unknown { confirmed_replies } => {
                write!(
                    f,
                    "submission outcome unknown after {confirmed_replies} replies: {}",
                    self.cause
                )
            }
            _ => self.cause.fmt(f),
        }
    }
}

impl std::error::Error for SubmissionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

fn submission_error(outcome: SubmissionOutcome, cause: io::Error) -> io::Error {
    io::Error::new(cause.kind(), SubmissionError { outcome, cause })
}

fn overload() -> io::Error {
    submission_error(
        SubmissionOutcome::RejectedBeforeAdmission,
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "server overloaded before admission",
        ),
    )
}

/// Compatibility wrapper for Rust callers that previously supplied an ID.
pub async fn call(addr: SocketAddr, request: Request) -> io::Result<Response> {
    submit(addr, request.operation).await
}

pub async fn submit(addr: SocketAddr, operation: Operation) -> io::Result<Response> {
    let mut s = timeout(IO_TIMEOUT, TcpStream::connect(addr))
        .await
        .map_err(io::Error::other)??;
    s.set_nodelay(true)?;
    let unknown = |e| {
        submission_error(
            SubmissionOutcome::Unknown {
                confirmed_replies: 0,
            },
            e,
        )
    };
    timeout(
        IO_TIMEOUT,
        write_frame(&mut s, &wire::encode_submission(operation)),
    )
    .await
    .map_err(io::Error::other)
    .and_then(|r| r)
    .map_err(unknown)?;
    let bytes = timeout(Duration::from_secs(35), read_frame(&mut s))
        .await
        .map_err(io::Error::other)
        .and_then(|r| r)
        .map_err(unknown)?;
    if bytes == OVERLOADED {
        return Err(overload());
    }
    if bytes == REPLY_UNREPRESENTABLE {
        return Err(submission_error(
            SubmissionOutcome::AppliedResponseUnrepresentable,
            invalid("previous value is not a scalar u64"),
        ));
    }
    wire::decode_response(&bytes).map_err(|_| unknown(invalid("response")))
}

/// Submit an ordered binary group in one client frame. Return one previous
/// value per operation in the same order.
pub async fn submit_binary(
    addr: SocketAddr,
    operations: &[BinaryOperation],
) -> io::Result<Vec<BinaryResponse>> {
    let body = wire::encode_binary_submission(operations).map_err(|_| invalid("binary request"))?;
    let deadline = Instant::now() + Duration::from_secs(35);
    let mut stream = timeout_at(deadline, async {
        let mut stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        stream.write_u16(0).await?;
        stream.write_all(BINARY_CLIENT_MAGIC).await?;
        Ok::<_, io::Error>(stream)
    })
    .await
    .map_err(io::Error::other)??;

    let mut replies = Vec::with_capacity(operations.len());
    let result = timeout_at(deadline, async {
        write_binary_frame(&mut stream, &body).await?;
        for _ in operations {
            let len = stream.read_u32().await? as usize;
            if !valid_frame_length(len, 5 + binary::MAX_VALUE_BYTES) {
                return Err(invalid("binary response length"));
            }
            let mut bytes = vec![0; len];
            stream.read_exact(&mut bytes).await?;
            if replies.is_empty() && bytes == OVERLOADED {
                return Err(overload());
            }
            replies.push(
                wire::decode_binary_response(&bytes).map_err(|_| invalid("binary response"))?,
            );
        }
        Ok(())
    })
    .await
    .map_err(io::Error::other)
    .and_then(|r| r);
    match result {
        Ok(()) => Ok(replies),
        Err(e)
            if e.get_ref()
                .and_then(|e| e.downcast_ref::<SubmissionError>())
                .is_some() =>
        {
            Err(e)
        }
        Err(e) => Err(submission_error(
            SubmissionOutcome::Unknown {
                confirmed_replies: replies.len(),
            },
            e,
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request::Operation;

    #[tokio::test]
    async fn peer_prefix_rejects_oversize_without_resize() {
        let mut scratch = vec![42];
        let header = ((MAX_FRAME as u32) + 1).to_be_bytes();
        let mut bytes = header.as_slice();
        assert!(
            read_peer_frame_into(&mut bytes, &mut scratch)
                .await
                .is_err()
        );
        assert_eq!(scratch, vec![42]);
        let header = 0u32.to_be_bytes();
        let mut bytes = header.as_slice();
        assert!(
            read_peer_frame_into(&mut bytes, &mut scratch)
                .await
                .is_err()
        );
        assert_eq!(scratch, vec![42]);
        let mut bytes: &[u8] = &[0, 0, 0, 3, 1, 2, 3];
        read_peer_frame_into(&mut bytes, &mut scratch)
            .await
            .unwrap();
        assert_eq!(scratch, vec![1, 2, 3]);
    }

    #[test]
    fn peer_byte_permits_survive_dequeue_and_release_on_drop() {
        let (tx, mut rx) = mpsc::channel(2);
        let budget = Arc::new(Semaphore::new(10));
        let writers = vec![Some(PeerWriter {
            tx,
            bytes: budget.clone(),
            stats: Arc::new(QueueStats::default()),
            plane_stats: None,
        })];
        let metrics = Metrics::default();
        let frame = SharedPayload::from_vec(vec![1; 6], 10).unwrap();
        enqueue(&writers, PeerId(0), frame.share(), &metrics).unwrap();
        assert_eq!(budget.available_permits(), 4);
        let inflight = rx.try_recv().unwrap();
        enqueue(&writers, PeerId(0), frame.share(), &metrics).unwrap();
        assert_eq!(metrics.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(budget.available_permits(), 4);
        drop(inflight);
        assert_eq!(budget.available_permits(), 10);
        enqueue(&writers, PeerId(0), frame, &metrics).unwrap();
        drop(rx);
        assert_eq!(budget.available_permits(), 10);
    }

    #[test]
    fn isolated_plane_queues_partition_budget_and_preserve_control_credit() {
        let budget = 30;
        let aggregate = Arc::new(QueueStats::default());
        let metrics = Metrics::default();
        let mut writers: [PeerWriters; 3] = std::array::from_fn(|_| Vec::new());
        let mut readers = Vec::new();
        let mut stats = Vec::new();
        for plane in PeerPlane::ALL {
            let (tx, rx) = mpsc::channel(1);
            let plane_stats = Arc::new(QueueStats::default());
            writers[plane.index()].push(Some(PeerWriter {
                tx,
                bytes: Arc::new(Semaphore::new(plane.share(budget))),
                stats: aggregate.clone(),
                plane_stats: Some(plane_stats.clone()),
            }));
            readers.push(rx);
            stats.push(plane_stats);
        }
        for total in [3, 4, 5, 16, 1024, budget] {
            assert_eq!(
                PeerPlane::ALL
                    .into_iter()
                    .map(|plane| plane.share(total))
                    .sum::<usize>(),
                total
            );
        }
        let bulk = SharedPayload::from_vec(vec![1; 10], 10).unwrap();
        for plane in [PeerPlane::Data, PeerPlane::Recovery] {
            enqueue(&writers[plane.index()], PeerId(0), bulk.share(), &metrics).unwrap();
            // These receivers are intentionally not draining.
            enqueue(&writers[plane.index()], PeerId(0), bulk.share(), &metrics).unwrap();
        }
        enqueue(
            &writers[PeerPlane::Control.index()],
            PeerId(0),
            bulk,
            &metrics,
        )
        .unwrap();
        assert_eq!(metrics.dropped.load(Ordering::Relaxed), 2);
        let control = readers[PeerPlane::Control.index()].try_recv().unwrap();
        let total = peer_queue::fields(&[Arc::new(QueueStats::default()), aggregate.clone()], 0);
        assert!(total.contains(" peerq_1_live_bytes=30 "));
        let control_stats =
            peer_queue::fields(&[Arc::new(QueueStats::default()), stats[0].clone()], 0);
        assert!(control_stats.contains(" peerq_1_byte_drops=0 "));
        drop(control);
        drop(readers);
        let total = peer_queue::fields(&[Arc::new(QueueStats::default()), aggregate], 0);
        assert!(total.contains(" peerq_1_live_bytes=0 "));
    }

    #[test]
    fn peer_plane_classes_distinguish_live_and_recovery_decisions() {
        let command = batch::build(&[test_request(1)], PeerId(0), 0).unwrap();
        let id = BatchId::of(&command);
        for (message, directed, plane) in [
            (
                PeerMessage::Request(command.clone()),
                false,
                PeerPlane::Data,
            ),
            (PeerMessage::BatchAck(id), true, PeerPlane::Control),
            (PeerMessage::BatchReady(id), false, PeerPlane::Control),
            (PeerMessage::BatchFetch(id), true, PeerPlane::Control),
            (
                PeerMessage::Consensus {
                    slot: Slot(0),
                    message: crate::Message::Proposal(command),
                },
                false,
                PeerPlane::Control,
            ),
            (
                PeerMessage::Decision {
                    slot: Slot(0),
                    value: Value::Empty,
                },
                false,
                PeerPlane::Control,
            ),
            (
                PeerMessage::Decision {
                    slot: Slot(0),
                    value: Value::Empty,
                },
                true,
                PeerPlane::Recovery,
            ),
            (
                PeerMessage::CatchUp { from: Slot(0) },
                true,
                PeerPlane::Recovery,
            ),
        ] {
            assert_eq!(PeerPlane::classify(&message, directed), plane);
            assert!(plane.accepts(&message));
        }
        assert!(!PeerPlane::Data.accepts(&PeerMessage::BatchAck(id)));
        assert!(!PeerPlane::Control.accepts(&PeerMessage::CatchUp { from: Slot(0) }));
    }

    #[test]
    fn peer_stats_classify_count_and_byte_refusals() {
        let (tx, mut rx) = mpsc::channel(1);
        let stats = Arc::new(QueueStats::default());
        let writers = vec![
            None,
            Some(PeerWriter {
                tx,
                bytes: Arc::new(Semaphore::new(10)),
                stats: stats.clone(),
                plane_stats: None,
            }),
        ];
        let metrics = Metrics::default();
        let frame = SharedPayload::from_vec(vec![1; 4], 4).unwrap();
        enqueue(&writers, PeerId(1), frame.share(), &metrics).unwrap();
        enqueue(&writers, PeerId(1), frame.share(), &metrics).unwrap();
        let first = rx.try_recv().unwrap();
        enqueue(&writers, PeerId(1), frame.share(), &metrics).unwrap();
        enqueue(&writers, PeerId(1), frame, &metrics).unwrap();
        let fields = peer_queue::fields(&[Arc::new(QueueStats::default()), stats.clone()], 0);
        assert!(fields.contains(" peerq_1_count_drops=1 "));
        assert!(fields.contains(" peerq_1_byte_drops=1 "));
        assert!(fields.contains(" peerq_1_live_bytes=8 "));
        assert!(fields.contains(" peerq_1_peak_messages=2 "));
        drop(first);
        drop(rx);
        let fields = peer_queue::fields(&[Arc::new(QueueStats::default()), stats], 0);
        assert!(fields.contains(" outbound_live_bytes=0 outbound_peak_bytes=8 "));
    }

    #[tokio::test]
    async fn binary_submission_preserves_confirmed_reply_count_on_disconnect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = async {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut hello = [0; 6];
            s.read_exact(&mut hello).await.unwrap();
            assert_eq!(&hello, b"\0\0RC01");
            let size = s.read_u32().await.unwrap();
            let mut request = vec![0; size as usize];
            s.read_exact(&mut request).await.unwrap();
            write_binary_frame(&mut s, &[0]).await.unwrap();
        };
        let ops = [
            BinaryOperation::Get { key: vec![0] },
            BinaryOperation::Get { key: vec![1] },
        ];
        let (result, ()) = tokio::join!(submit_binary(addr, &ops), server);
        let error = result.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        let detail = error
            .get_ref()
            .unwrap()
            .downcast_ref::<SubmissionError>()
            .unwrap();
        assert_eq!(
            detail.outcome,
            SubmissionOutcome::Unknown {
                confirmed_replies: 1
            }
        );
    }

    fn test_request(sequence: u64) -> Request {
        Request {
            id: RequestId {
                client: 1,
                sequence,
            },
            operation: Operation::Put {
                key: sequence as u32,
                value: sequence,
            },
        }
    }

    #[tokio::test]
    async fn peer_handshake_rejects_previous_scalar_protocol() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cluster = Cluster::parse("1\n2\n127.0.0.1:10000 127.0.0.1:10001\n").unwrap();
        let mut older = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        older.write_all(b"RB10").await.unwrap();
        let (mut accepted, _) = listener.accept().await.unwrap();
        let error = timeout(
            Duration::from_secs(2),
            inbound_hello(&cluster, PeerId(0), &mut accepted),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.to_string(), "bad handshake");
    }

    #[tokio::test]
    async fn plane_handshake_negotiates_mode_and_binds_each_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut legacy = Cluster::parse(
            "1\n2\n127.0.0.1:10000 127.0.0.1:10001\n127.0.0.1:10002 127.0.0.1:10003\n127.0.0.1:10004 127.0.0.1:10005\n",
        )
        .unwrap();
        legacy.nodes[1].peer = listener.local_addr().unwrap();
        let mut isolated = legacy.clone();
        isolated.peer_planes = true;
        for plane in PeerPlane::ALL {
            let (sent, accepted) = tokio::join!(
                outbound_connect_plane(&isolated, PeerId(0), PeerId(1), plane),
                listener.accept()
            );
            let _sent = sent.unwrap();
            let (mut stream, _) = accepted.unwrap();
            assert_eq!(
                inbound_hello_plane(&isolated, PeerId(1), &mut stream)
                    .await
                    .unwrap(),
                (PeerId(0), plane)
            );
        }
        for (sender, receiver) in [(&legacy, &isolated), (&isolated, &legacy)] {
            let (sent, accepted) = tokio::join!(
                outbound_connect_plane(sender, PeerId(0), PeerId(1), PeerPlane::Control),
                listener.accept()
            );
            let _sent = sent.unwrap();
            let (mut stream, _) = accepted.unwrap();
            assert!(
                inbound_hello_plane(receiver, PeerId(1), &mut stream)
                    .await
                    .is_err()
            );
        }
        assert!(PeerPlane::from_wire(3).is_err());
    }

    #[tokio::test]
    async fn isolated_peer_reader_rejects_wrong_plane_before_lane_delivery() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cluster = Cluster::parse(
            "1\n2\n127.0.0.1:10000 127.0.0.1:10001\n127.0.0.1:10002 127.0.0.1:10003\n127.0.0.1:10004 127.0.0.1:10005\n",
        )
        .unwrap();
        cluster.peer_planes = true;
        cluster.nodes[1].peer = listener.local_addr().unwrap();
        let (sent, accepted) = tokio::join!(
            outbound_connect_plane(&cluster, PeerId(0), PeerId(1), PeerPlane::Data),
            listener.accept()
        );
        let mut sent = sent.unwrap();
        let (stream, _) = accepted.unwrap();
        let command = batch::build(&[test_request(1)], PeerId(0), 0).unwrap();
        sent.write_all(
            &wire::encode_framed(&PeerMessage::BatchAck(BatchId::of(&command))).unwrap(),
        )
        .await
        .unwrap();
        let (worker, mut events) = mpsc::channel(1);
        let handshakes = Arc::new(Semaphore::new(1));
        let readers = Arc::new(std::array::from_fn(|_| Arc::new(Semaphore::new(1))));
        let error = timeout(
            IO_TIMEOUT,
            peer_reader(
                Arc::new(cluster),
                PeerId(1),
                stream,
                Arc::new(vec![worker]),
                Arc::new(Metrics::default()),
                BytePool::new(MAX_FRAME + BODY_OVERHEAD),
                ReaderAdmission::Isolated {
                    handshake: handshakes.clone().try_acquire_owned().unwrap(),
                    readers: readers.clone(),
                },
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.to_string(), "message on wrong peer plane");
        assert!(events.try_recv().is_err());
        assert_eq!(handshakes.available_permits(), 1);
        assert_eq!(readers[PeerPlane::Data.index()].available_permits(), 1);
    }

    #[tokio::test]
    async fn point_backend_handshake_rejects_mixed_modes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut legacy = Cluster::parse("1\n2\n127.0.0.1:10000 127.0.0.1:10001\n127.0.0.1:10002 127.0.0.1:10003\n127.0.0.1:10004 127.0.0.1:10005\n").unwrap();
        legacy.nodes[1].peer = listener.local_addr().unwrap();
        let mut ordered = legacy.clone();
        ordered.policy = Some(v16_point::policy());
        let policy = ordered.policy.unwrap();
        let mut mismatch = ordered.clone();
        mismatch.policy = crate::v16_policy::Policy::point(
            policy.application(),
            crate::v16_wire::CommandLimits {
                key_bytes: policy.commands().key_bytes - 1,
                ..policy.commands()
            },
        );
        assert!(mismatch.policy.is_some());
        let mut canonical = ordered.clone();
        canonical.policy = crate::v16_policy::Policy::new(policy.application(), policy.commands());
        assert!(canonical.policy.is_some());
        for (sender, receiver, expected) in [
            (&legacy, &ordered, false),
            (&ordered, &legacy, false),
            (&ordered, &ordered, true),
            (&mismatch, &ordered, false),
            (&canonical, &ordered, false),
            (&ordered, &ordered, true),
        ] {
            let (sent, accepted) = tokio::join!(
                outbound_connect(sender, PeerId(0), PeerId(1)),
                listener.accept()
            );
            let _sent = sent.unwrap();
            let (mut stream, _) = accepted.unwrap();
            let result = timeout(IO_TIMEOUT, inbound_hello(receiver, PeerId(1), &mut stream))
                .await
                .unwrap();
            assert_eq!(result.is_ok(), expected);
        }
    }

    #[tokio::test]
    async fn point_handshake_rejects_old_magic_and_codec_version() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cluster = Cluster::parse(
            "1\n2\n127.0.0.1:10000 127.0.0.1:10001\n127.0.0.1:10002 127.0.0.1:10003\n127.0.0.1:10004 127.0.0.1:10005\n",
        )
        .unwrap();
        cluster.nodes[1].peer = listener.local_addr().unwrap();
        let policy = v16_point::policy();
        cluster.policy = Some(policy);
        for (magic, codec_delta, expected) in [
            (*b"R16P", 0, false),
            (POINT_BENCH_MAGIC, 1, false),
            (POINT_BENCH_MAGIC, 0, true),
        ] {
            let mut sender = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (mut receiver, _) = listener.accept().await.unwrap();
            let mut descriptor = policy.peer_descriptor().to_vec();
            descriptor[6] ^= codec_delta;
            let mut hello = Vec::new();
            hello.extend(magic);
            hello.extend(cluster.id.to_be_bytes());
            hello.extend(cluster.seed.to_be_bytes());
            hello.extend((cluster.nodes.len() as u16).to_be_bytes());
            hello.extend(cluster.lanes.to_be_bytes());
            hello.push(cluster.proposal_mode());
            hello.extend(0u16.to_be_bytes());
            hello.extend(1u16.to_be_bytes());
            hello.extend(descriptor);
            sender.write_all(&hello).await.unwrap();
            let result = timeout(
                IO_TIMEOUT,
                inbound_hello(&cluster, PeerId(1), &mut receiver),
            )
            .await
            .unwrap();
            assert_eq!(result.is_ok(), expected);
        }
    }

    #[tokio::test]
    async fn peer_handshake_requires_matching_idle_mode() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut enabled = Cluster::parse(
            "1\n2\n127.0.0.1:10000 127.0.0.1:10001\n127.0.0.1:10002 127.0.0.1:10003\n127.0.0.1:10004 127.0.0.1:10005\n",
        )
        .unwrap();
        enabled.nodes[1].peer = listener.local_addr().unwrap();
        enabled.spreader = true;
        let mut disabled = enabled.clone();
        disabled.idle_proposals = false;
        assert_eq!(enabled.proposal_mode(), 1);
        assert_eq!(disabled.proposal_mode(), 3);

        for (sender, receiver) in [
            (&enabled, &disabled),
            (&disabled, &enabled),
            (&disabled, &disabled),
        ] {
            let (sent, accepted) =
                tokio::join!(outbound_connect(sender, PeerId(0), PeerId(1)), async {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    inbound_hello(receiver, PeerId(1), &mut socket).await
                });
            assert!(sent.is_ok());
            match accepted {
                Ok(peer) => {
                    assert_eq!(sender.idle_proposals, receiver.idle_proposals);
                    assert_eq!(peer, PeerId(0));
                }
                Err(error) => {
                    assert_ne!(sender.idle_proposals, receiver.idle_proposals);
                    assert_eq!(error.to_string(), "bad handshake");
                }
            }
        }
    }

    #[tokio::test]
    async fn idle_timer_wakes_a_quiet_lane_worker() {
        let (tx, rx) = mpsc::channel(4);
        let (timers, mut alarms) = IdleTimers::new(1);
        let weak = tx.downgrade();
        let timer = std::thread::spawn(move || timers.run(vec![weak]));
        let (net, mut sent) = mpsc::channel(8);
        let (merge, _merged) = mpsc::channel(8);
        let progress = Arc::new(Progress::default());
        let grace = Duration::from_millis(10);
        let mut lane =
            Orderer::new_stateless(Config::new(3).unwrap(), PeerId(1), 1, Limits::default())
                .unwrap();
        lane.configure_lane(0, 2);
        lane.configure_spreader(true, false);
        lane.configure_idle_grace(grace);
        let owner = LaneWorker {
            lanes: 2,
            window: 4,
            owned: BTreeMap::from([(0, lane)]),
            progress: progress.clone(),
            net,
            merge,
            metrics: Arc::new(Metrics::default()),
            seen: (u64::MAX, u64::MAX),
            idle_alarm: alarms.pop(),
        };
        let lane = std::thread::spawn(move || owner.run(rx));
        let key = test_origin().batch(0);
        let command =
            batch::build_submission([Operation::Get { key: 7 }].into_iter(), key).unwrap();
        tx.send(LaneWork::Event(
            0,
            Box::new(Event::Peer(
                PeerId(0),
                PeerMessage::Request(command.clone()),
            )),
            None,
        ))
        .await
        .unwrap();
        let ack = timeout(Duration::from_secs(2), sent.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(ack, NetWork::Send(PeerId(0), m) if *m == PeerMessage::BatchAck(key)));

        let before_wake = std::time::Instant::now();
        progress.demand.store(1, Ordering::Release);
        tx.send(LaneWork::Wake).await.unwrap();
        let proposal = timeout(Duration::from_secs(2), sent.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(proposal, NetWork::Broadcast(m) if matches!(&*m,
            PeerMessage::Consensus { slot: Slot(0), message: crate::Message::Proposal(c) }
            if pipeline::is_idle(c, 0))));
        assert!(before_wake.elapsed() >= grace);
        drop(tx);
        assert!(lane.join().unwrap().is_err());
        timer.join().unwrap();
    }

    #[tokio::test]
    async fn full_worker_mailbox_does_not_block_other_timer_delivery() {
        let (full, mut full_rx) = mpsc::channel(1);
        let (empty, mut empty_rx) = mpsc::channel(1);
        full.try_send(LaneWork::Wake).ok().unwrap();
        let (timers, mut alarms) = IdleTimers::new(2);
        let now = std::time::Instant::now();
        alarms[0].set(Some(now));
        alarms[1].set(Some(now + Duration::from_millis(1)));
        let receivers = vec![full.downgrade(), empty.downgrade()];
        let timer = std::thread::spawn(move || timers.run(receivers));
        assert!(matches!(
            timeout(Duration::from_secs(2), empty_rx.recv())
                .await
                .unwrap(),
            Some(LaneWork::Wake)
        ));
        assert!(matches!(full_rx.try_recv(), Ok(LaneWork::Wake)));
        assert!(full_rx.try_recv().is_err());
        drop(alarms);
        timer.join().unwrap();
    }

    #[test]
    fn stateless_and_legacy_frames_decode_to_operations() {
        let request = test_request(19);
        for operation in [
            request.operation,
            Operation::Get { key: 0 },
            Operation::Delete { key: u32::MAX },
        ] {
            let frame = wire::encode_submission(operation);
            assert_eq!(wire::decode_submission(&frame), Ok(operation));
            assert!(wire::decode_submission(&frame[..13]).is_err());
        }
        let mut frame = wire::encode_submission(Operation::Get { key: 0 });
        frame[13] = 1;
        assert!(wire::decode_submission(&frame).is_err());
        assert_eq!(
            wire::decode_submission(&wire::encode_client(request)),
            Ok(request.operation)
        );
    }

    #[test]
    fn merge_pairs_decoded_requests_with_the_exact_slot_across_gaps_and_wrap() {
        let mut merge = MergeBuffer::new(2);
        let a = test_request(1);
        let b = test_request(2);
        let ac = crate::batch::build(&[a], PeerId(0), 0).unwrap();
        let bc = crate::batch::build(&[b], PeerId(0), 1).unwrap();
        let a_batch = DecodedBatch::decode(&ac).unwrap();
        let b_batch = DecodedBatch::decode(&bc).unwrap();
        merge
            .offer(1, Value::Command(ac.clone()), a_batch.clone())
            .unwrap();
        assert!(merge.pop().unwrap().is_none());
        assert!(
            merge
                .offer(1, Value::Command(bc.clone()), b_batch.clone())
                .is_err()
        );
        assert!(
            merge
                .offer(2, Value::Command(bc.clone()), b_batch.clone())
                .is_err()
        );
        let empty = DecodedBatch::default();
        merge.offer(0, Value::Empty, empty.clone()).unwrap();
        assert_eq!(merge.pop().unwrap(), Some((0, Value::Empty, empty)));
        merge
            .offer(2, Value::Command(bc.clone()), b_batch.clone())
            .unwrap();
        assert_eq!(
            merge.pop().unwrap(),
            Some((1, Value::Command(ac.clone()), a_batch))
        );
        assert_eq!(
            merge.pop().unwrap(),
            Some((2, Value::Command(bc.clone()), b_batch))
        );
    }

    #[test]
    fn handoff_metrics_are_opt_in_and_count_only_stamped_work() {
        let plain = Metrics::default();
        assert!(plain.stamp().is_none());
        assert!(plain.profile_fields().is_empty());

        let profile = Metrics {
            handoffs: Some(Box::default()),
            ..Metrics::default()
        };
        profile.observe(Handoff::Ingress, profile.stamp());
        profile.observe(Handoff::Ingress, None);
        let fields = profile.profile_fields();
        assert!(fields.contains(" profile_unix_ns="));
        assert!(fields.contains(" q_ingress_count=1 "));
        assert!(fields.contains(" q_apply_count=0 q_apply_ns=0"));
    }

    fn test_origin() -> Origin {
        Origin {
            peer: PeerId(0),
            incarnation: RequestId {
                client: 321,
                sequence: 654,
            },
        }
    }

    fn apply_work(slot: u64, id: BatchId, operations: &[Operation]) -> AppWork {
        let command = batch::build_submission(operations.iter().copied(), id).unwrap();
        AppWork {
            slot: Slot(slot),
            batch: Some(id),
            requests: DecodedBatch::decode(&command).unwrap(),
            queued: None,
        }
    }

    fn register(batch: BatchId, group: ClientGroup) -> ReplyWork {
        ReplyWork::Register {
            batch,
            replies: group
                .replies
                .into_iter()
                .map(|reply| PendingReply {
                    reply,
                    _credit: group.credit.clone(),
                    applied: None,
                })
                .collect(),
            queued: None,
        }
    }

    #[test]
    fn admission_rejects_entire_group_and_cancellation_keeps_work_reserved() {
        let (input, mut accepted) = mpsc::channel(1);
        let metrics = Arc::new(Metrics::default());
        let admission = Admission {
            input,
            credits: Arc::new(Semaphore::new(2)),
            bytes: Arc::new(Semaphore::new(DEFAULT_ADMISSION_BYTES)),
            retained: BytePool::new(DEFAULT_RETAINED_BYTES),
            binary_batch_size: crate::MAX_BATCH,
            binary_batch_bytes: TARGET_BINARY_BATCH_BYTES,
            policy: None,
            metrics: metrics.clone(),
        };
        let operations = vec![Operation::Get { key: 1 }, Operation::Get { key: 2 }];
        assert!(
            admission
                .try_submit(vec![operations[0]; 3])
                .unwrap()
                .is_none()
        );
        assert!(accepted.try_recv().is_err());
        drop(admission.try_submit(operations.clone()).unwrap().unwrap());
        let Some(group) = accepted.blocking_recv() else {
            panic!("expected admitted group")
        };

        let (app, rx) = mpsc::channel(1);
        let (reply, reply_rx) = mpsc::channel(1);
        let reply_metrics = metrics.clone();
        let dispatch = std::thread::spawn(move || reply_loop(reply_rx, &reply_metrics));
        let origin = test_origin();
        let id = origin.batch(0);
        reply.blocking_send(register(id, group)).unwrap();
        let thread = std::thread::spawn(move || application_loop(rx, reply, metrics, origin));
        assert!(admission.try_submit(vec![operations[0]]).unwrap().is_none());
        assert!(accepted.try_recv().is_err());

        app.blocking_send(apply_work(0, id, &operations)).unwrap();
        drop(app);
        assert!(thread.join().unwrap().is_err());
        assert!(dispatch.join().unwrap().is_err());
        assert_eq!(admission.credits.available_permits(), 2);
        let _first = admission.try_submit(vec![operations[0]]).unwrap().unwrap();
        assert!(admission.try_submit(vec![operations[1]]).unwrap().is_none());
        assert_eq!(admission.credits.available_permits(), 1);
    }

    #[test]
    fn admission_byte_refusal_is_atomic_and_credit_lasts_until_all_replies_drop() {
        let (input, mut rx) = mpsc::channel(2);
        let metrics = Arc::new(Metrics::default());
        let retained = BytePool::new(1024);
        let admission = Admission {
            input,
            credits: Arc::new(Semaphore::new(10)),
            bytes: Arc::new(Semaphore::new(20)),
            retained: retained.clone(),
            binary_batch_size: 2,
            binary_batch_bytes: TARGET_BINARY_BATCH_BYTES,
            policy: None,
            metrics,
        };
        let group = |len| ClientOperations::Binary {
            batches: vec![retained.copy(&vec![1; len]).unwrap()],
            count: 2,
        };
        assert!(admission.try_group(group(17)).unwrap().is_none());
        assert_eq!(admission.credits.available_permits(), 10);
        assert!(rx.try_recv().is_err());

        drop(admission.try_group(group(16)).unwrap().unwrap());
        let group = rx.try_recv().unwrap();
        let ReplyWork::Register { mut replies, .. } = register(test_origin().batch(0), group)
        else {
            unreachable!()
        };
        replies.pop();
        assert_eq!(admission.bytes.available_permits(), 0);
        assert_eq!(admission.credits.available_permits(), 8);
        drop(replies);
        assert_eq!(admission.bytes.available_permits(), 20);
        assert_eq!(admission.credits.available_permits(), 10);
    }

    #[tokio::test]
    async fn router_flushes_across_groups_by_size_and_when_idle_by_deadline() {
        let (input, rx) = mpsc::channel(4);
        let (reply, mut registrations) = mpsc::channel(4);
        let (worker, mut commands) = mpsc::channel(4);
        let metrics = Arc::new(Metrics::default());
        let admission = Admission {
            input,
            credits: Arc::new(Semaphore::new(crate::MAX_BATCH + 1)),
            bytes: Arc::new(Semaphore::new(DEFAULT_ADMISSION_BYTES)),
            retained: BytePool::new(DEFAULT_RETAINED_BYTES),
            binary_batch_size: crate::MAX_BATCH,
            binary_batch_bytes: TARGET_BINARY_BATCH_BYTES,
            policy: None,
            metrics: metrics.clone(),
        };
        let full: Vec<_> = (0..crate::MAX_BATCH)
            .map(|i| test_request(i as u64).operation)
            .collect();
        let third = Operation::Put { key: 3, value: 4 };
        for group in full.chunks(MAX_CLIENT_BATCH) {
            assert!(admission.try_submit(group.to_vec()).unwrap().is_some());
        }
        let origin = test_origin();
        let owner = Router {
            workers: vec![worker],
            reply,
            origin,
            lanes: 1,
            batch_size: crate::MAX_BATCH,
            wait: Duration::from_millis(250),
            metrics,
            sequence: 0,
            pending: Vec::with_capacity(crate::MAX_BATCH),
            binary: BinaryPending::default(),
            binary_target: TARGET_BINARY_BATCH_BYTES,
            retained: admission.retained.clone(),
            continuations: tokio::task::JoinSet::new(),
            opened: None,
        };
        let task = tokio::spawn(owner.run(rx));
        for (sequence, expected) in [full, vec![third]].into_iter().enumerate() {
            let work = timeout(Duration::from_secs(3), commands.recv())
                .await
                .unwrap()
                .unwrap();
            let LaneWork::Event(0, event, _) = work else {
                panic!("expected local batch")
            };
            let Event::Admit(command) = *event else {
                panic!("expected admission")
            };
            let id = origin.batch(sequence as u64);
            assert_eq!(BatchId::of(&command), id);
            assert_eq!(
                batch::requests(command)
                    .unwrap()
                    .iter()
                    .map(|r| r.operation)
                    .collect::<Vec<_>>(),
                expected
            );
            let ReplyWork::Register { batch, replies, .. } = registrations.try_recv().unwrap()
            else {
                panic!("reply must be registered before proposal submission")
            };
            assert_eq!(batch, id);
            assert_eq!(replies.len(), expected.len());
            if sequence == 0 {
                let _third = admission.try_submit(vec![third]).unwrap().unwrap();
            }
        }
        assert!(commands.try_recv().is_err());
        drop(admission);
        assert!(task.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn binary_router_aggregates_and_falls_back_when_copy_has_no_credit() {
        for fallback in [false, true] {
            let (input, rx) = mpsc::channel(4);
            let (reply, mut registrations) = mpsc::channel(4);
            let (worker, mut commands) = mpsc::channel(4);
            // Two seven-byte singleton bodies each carry a 192-byte charge.
            let retained = BytePool::new(if fallback { 398 } else { 4096 });
            let metrics = Arc::new(Metrics::default());
            let admission = Admission {
                input,
                credits: Arc::new(Semaphore::new(8)),
                bytes: Arc::new(Semaphore::new(4096)),
                retained: retained.clone(),
                binary_batch_size: 2,
                binary_batch_bytes: 4096,
                policy: None,
                metrics: metrics.clone(),
            };
            for key in *b"ab" {
                let body =
                    wire::encode_binary_submission(&[BinaryOperation::Get { key: vec![key] }])
                        .unwrap();
                let body = retained.copy(&body).unwrap();
                admission
                    .try_group(ClientOperations::Binary {
                        batches: vec![body],
                        count: 1,
                    })
                    .unwrap()
                    .unwrap();
            }
            let router = Router {
                workers: vec![worker],
                reply,
                origin: test_origin(),
                lanes: 1,
                batch_size: 2,
                wait: Duration::from_millis(250),
                metrics: metrics.clone(),
                sequence: 0,
                pending: Vec::new(),
                binary: BinaryPending::default(),
                binary_target: 4096,
                retained,
                continuations: tokio::task::JoinSet::new(),
                opened: None,
            };
            let task = tokio::spawn(router.run(rx));
            let sizes: &[usize] = if fallback { &[1, 1] } else { &[2] };
            for &count in sizes {
                let work = timeout(Duration::from_secs(3), commands.recv())
                    .await
                    .unwrap()
                    .unwrap();
                let LaneWork::Event(_, event, _) = work else {
                    panic!("expected submission")
                };
                let Event::Admit(command) = *event else {
                    panic!("expected admission")
                };
                let ReplyWork::Register { batch, replies, .. } = registrations.try_recv().unwrap()
                else {
                    panic!("expected registration")
                };
                assert_eq!(BatchId::of(&command), batch);
                assert_eq!(crate::batch::len(&command), count);
                assert_eq!(replies.len(), count);
            }
            assert!(commands.try_recv().is_err());
            assert_eq!(
                metrics.binary_combined_batches.load(Ordering::Relaxed),
                u64::from(!fallback)
            );
            assert_eq!(
                metrics.binary_merge_fallbacks.load(Ordering::Relaxed),
                u64::from(fallback)
            );
            drop(admission);
            assert!(task.await.unwrap().is_err());
        }
    }

    #[tokio::test]
    async fn split_binary_continuation_waits_for_apply_without_blocking_scalar_admission() {
        let (input, rx) = mpsc::channel(4);
        let (reply, mut registrations) = mpsc::channel(8);
        let (worker, mut commands) = mpsc::channel(8);
        let metrics = Arc::new(Metrics::default());
        let retained = BytePool::new(4096);
        let admission = Admission {
            input,
            credits: Arc::new(Semaphore::new(8)),
            bytes: Arc::new(Semaphore::new(4096)),
            retained: retained.clone(),
            binary_batch_size: 1,
            binary_batch_bytes: 4096,
            policy: None,
            metrics: metrics.clone(),
        };
        let chunks = (*b"ab").map(|key| {
            let body =
                wire::encode_binary_submission(&[BinaryOperation::Get { key: vec![key] }]).unwrap();
            retained.copy(&body).unwrap()
        });
        let _results = admission
            .try_group(ClientOperations::Binary {
                batches: chunks.into(),
                count: 2,
            })
            .unwrap()
            .unwrap();
        let owner = Router {
            workers: vec![worker],
            reply,
            origin: test_origin(),
            lanes: 2,
            batch_size: 1,
            wait: Duration::ZERO,
            metrics,
            sequence: 0,
            pending: Vec::new(),
            binary: BinaryPending::default(),
            binary_target: 4096,
            retained,
            continuations: tokio::task::JoinSet::new(),
            opened: None,
        };
        let task = tokio::spawn(owner.run(rx));
        let first = timeout(Duration::from_secs(1), commands.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(first, LaneWork::Event(0, _, _)));
        let ReplyWork::Register { mut replies, .. } = registrations.try_recv().unwrap() else {
            panic!("expected registration")
        };
        let applied = replies[0].applied.take().unwrap();
        let _scalar = admission
            .try_submit(vec![Operation::Get { key: 31 }])
            .unwrap()
            .unwrap();
        let independent = timeout(Duration::from_secs(1), commands.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(independent, LaneWork::Event(1, event, _)
            if matches!(&*event, Event::Admit(c) if c.tail.binary().is_none())));
        assert!(commands.try_recv().is_err());
        applied.send(()).unwrap();
        let next = timeout(Duration::from_secs(1), commands.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(next, LaneWork::Event(0, event, _)
            if matches!(&*event, Event::Admit(c) if c.tail.binary().is_some())));
        drop(admission);
        assert!(task.await.unwrap().is_err());
    }

    #[test]
    fn retry_and_old_incarnation_cannot_claim_another_batch_waiter() {
        let (app, rx) = mpsc::channel(1);
        let (reply, reply_rx) = mpsc::channel(8);
        let metrics = Arc::new(Metrics::default());
        let m = metrics.clone();
        let origin = test_origin();
        let result_tx = reply.clone();
        let thread = std::thread::spawn(move || application_loop(rx, result_tx, m, origin));
        let earlier = origin.batch(0);
        let retry = origin.batch(1);
        let read = origin.batch(2);
        let mut old = retry;
        old.incarnation.client += 1;
        let put = Operation::Put { key: 9, value: 42 };
        let overwrite = vec![Operation::Put { key: 9, value: 99 }; crate::MAX_BATCH];
        let credits = Arc::new(Semaphore::new(3));
        let bytes = Arc::new(Semaphore::new(3));
        let register_waiter = |batch| {
            let (tx, rx) = oneshot::channel();
            let credit = credits.clone().try_acquire_owned().unwrap();
            reply
                .blocking_send(ReplyWork::Register {
                    batch,
                    replies: vec![PendingReply {
                        reply: tx,
                        _credit: Arc::new(AdmissionCredit {
                            _operations: credit,
                            _bytes: bytes.clone().try_acquire_owned().unwrap(),
                        }),
                        applied: None,
                    }],
                    queued: None,
                })
                .unwrap();
            rx
        };
        drop(register_waiter(earlier)); // Client times out; the batch can still apply.
        let retry_rx = register_waiter(retry);
        let read_rx = register_waiter(read);
        app.blocking_send(apply_work(0, earlier, &[put])).unwrap();
        app.blocking_send(apply_work(1, old, &overwrite)).unwrap();
        app.blocking_send(apply_work(2, retry, &[put])).unwrap();
        app.blocking_send(apply_work(3, old, &overwrite)).unwrap();
        app.blocking_send(apply_work(4, read, &[Operation::Get { key: 9 }]))
            .unwrap();
        app.blocking_send(apply_work(6, read, &[Operation::Get { key: 9 }]))
            .unwrap();
        drop(reply);
        assert_eq!(
            thread.join().unwrap().unwrap_err().to_string(),
            "application slot out of order"
        );
        assert_eq!(metrics.applied.load(Ordering::Relaxed), 5);
        assert_eq!(
            metrics.executed.load(Ordering::Relaxed),
            crate::MAX_BATCH as u64 + 3
        );
        assert_eq!(metrics.batch_replays.load(Ordering::Relaxed), 1);
        assert_eq!(credits.available_permits(), 0);
        assert_eq!(reply_rx.len(), 6);
        assert_eq!(
            reply_loop(reply_rx, &metrics).unwrap_err().to_string(),
            "reply channel closed"
        );
        assert_eq!(
            retry_rx.blocking_recv().unwrap().scalar(),
            Some(Response::Value(Some(99)))
        );
        assert_eq!(
            read_rx.blocking_recv().unwrap().scalar(),
            Some(Response::Value(Some(42)))
        );
        assert_eq!(credits.available_permits(), 3);
    }
}
