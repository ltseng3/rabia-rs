//! Trusted Tokio I/O adapter. Only the Engine owns consensus/application state.
//! Connection identity is checked against static configuration; this is NOT
//! cryptographic authentication. Use only a private trusted experiment LAN.
use crate::batch_apply::OrderedMachine;
use crate::request::{Request, RequestId, Response};
use crate::smr::{Event, Limits, OrderEffect, Orderer, PeerMessage};
use crate::wire::{self, MAX_FRAME};
use crate::{Config, PeerId, Slot, Value};
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc, oneshot},
    time::{MissedTickBehavior, interval, sleep, timeout},
};

const QUEUE: usize = 4096;
const MAX_WAITERS: usize = 4096;
const MAX_CLIENT_BATCH: usize = 64;
const CLIENT_BATCH_TAG: u8 = 6;
const IO_TIMEOUT: Duration = Duration::from_secs(10);
const MAGIC: [u8; 4] = *b"RB04";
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
        Ok(Self { id, seed, nodes })
    }
}
#[allow(clippy::large_enum_variant)] // Deliberate bounded inline payload; preserve Copy.
enum Input {
    Peer(PeerId, PeerMessage),
    ClientBatch(Vec<(Request, oneshot::Sender<Response>)>),
    Tick,
}
async fn read_frame(s: &mut TcpStream) -> io::Result<Vec<u8>> {
    let n = s.read_u16().await? as usize;
    if n == 0 || n > MAX_FRAME {
        return Err(invalid("frame length"));
    }
    let mut b = vec![0; n];
    s.read_exact(&mut b).await?;
    Ok(b)
}
async fn write_frame(s: &mut TcpStream, b: &[u8]) -> io::Result<()> {
    if b.is_empty() || b.len() > MAX_FRAME {
        return Err(invalid("frame length"));
    }
    s.write_u16(b.len() as u16).await?;
    s.write_all(b).await
}
async fn outbound_connect(c: &Cluster, own: PeerId, peer: PeerId) -> io::Result<TcpStream> {
    let mut s = TcpStream::connect(c.nodes[peer.0 as usize].peer).await?;
    s.set_nodelay(true)?;
    s.write_all(&MAGIC).await?;
    s.write_u64(c.id).await?;
    s.write_u64(c.seed).await?;
    s.write_u16(c.nodes.len() as u16).await?;
    s.write_u16(own.0).await?;
    s.write_u16(peer.0).await?;
    Ok(s)
}
async fn inbound_hello(c: &Cluster, own: PeerId, s: &mut TcpStream) -> io::Result<PeerId> {
    let mut magic = [0; 4];
    s.read_exact(&mut magic).await?;
    let cluster = s.read_u64().await?;
    let seed = s.read_u64().await?;
    let n = s.read_u16().await?;
    let sender = PeerId(s.read_u16().await?);
    let recipient = s.read_u16().await?;
    if magic != MAGIC
        || cluster != c.id
        || seed != c.seed
        || n as usize != c.nodes.len()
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
    Ok(sender)
}
async fn peer_writer(
    c: Arc<Cluster>,
    own: PeerId,
    peer: PeerId,
    mut rx: mpsc::Receiver<Arc<[u8]>>,
    batch: usize,
) {
    let mut stream = None;
    while let Some(first) = rx.recv().await {
        // The dispatcher frames each broadcast once, then shares the immutable bytes.
        let mut coalesced = Vec::new();
        for _ in 1..batch {
            match rx.try_recv() {
                Ok(frame) => {
                    if coalesced.is_empty() {
                        coalesced.extend_from_slice(&first);
                    }
                    coalesced.extend_from_slice(&frame);
                }
                Err(_) => break,
            }
        }
        let bytes = if coalesced.is_empty() {
            first.as_ref()
        } else {
            coalesced.as_slice()
        };
        loop {
            if stream.is_none() {
                match timeout(IO_TIMEOUT, outbound_connect(&c, own, peer)).await {
                    Ok(Ok(s)) => stream = Some(s),
                    _ => {
                        sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
            }
            let Some(s) = stream.as_mut() else {
                continue;
            };
            if matches!(timeout(IO_TIMEOUT, s.write_all(bytes)).await, Ok(Ok(()))) {
                break;
            }
            // May have delivered a partial/complete frame. Retry is duplicate-safe.
            stream = None;
        }
    }
}
async fn peer_reader(
    c: Arc<Cluster>,
    own: PeerId,
    mut s: TcpStream,
    tx: mpsc::Sender<Input>,
) -> io::Result<()> {
    let sender = timeout(IO_TIMEOUT, inbound_hello(&c, own, &mut s))
        .await
        .map_err(io::Error::other)??;
    loop {
        let bytes = timeout(Duration::from_secs(30), read_frame(&mut s))
            .await
            .map_err(io::Error::other)??;
        let m = wire::decode(&bytes).map_err(|_| invalid("peer frame"))?;
        tx.send(Input::Peer(sender, m))
            .await
            .map_err(io::Error::other)?;
    }
}
async fn client_connection(mut s: TcpStream, tx: mpsc::Sender<Input>) -> io::Result<()> {
    s.set_nodelay(true)?;
    loop {
        // Legacy single request frames remain valid. A batch header is a
        // three-byte payload: tag 6, big-endian u16 count. It is followed by
        // count ordinary request frames. Bound and validate before admission.
        let first = timeout(Duration::from_secs(30), read_frame(&mut s))
            .await
            .map_err(io::Error::other)??;
        let mut requests = Vec::new();
        if let [CLIENT_BATCH_TAG, hi, lo] = first.as_slice() {
            let count = u16::from_be_bytes([*hi, *lo]) as usize;
            if count == 0 || count > MAX_CLIENT_BATCH {
                return Err(invalid("client batch count"));
            }
            timeout(IO_TIMEOUT, async {
                for _ in 0..count {
                    let bytes = read_frame(&mut s).await?;
                    requests
                        .push(wire::decode_client(&bytes).map_err(|_| invalid("client request"))?);
                }
                Ok::<(), io::Error>(())
            })
            .await
            .map_err(io::Error::other)??;
        } else {
            requests.push(wire::decode_client(&first).map_err(|_| invalid("client request"))?);
        }

        // Admit the entire group before waiting. The ordering owner
        // forms immutable consensus batches. Ordered responses
        // preserve correspondence without changing the response wire format.
        let mut responses = Vec::with_capacity(requests.len());
        let mut group = Vec::with_capacity(requests.len());
        for req in requests {
            let (send, recv) = oneshot::channel();
            group.push((req, send));
            responses.push(recv);
        }
        timeout(IO_TIMEOUT, tx.send(Input::ClientBatch(group)))
            .await
            .map_err(io::Error::other)?
            .map_err(io::Error::other)?;
        let output = timeout(Duration::from_secs(30), async {
            let mut output = Vec::with_capacity(responses.len() * 11);
            for recv in responses {
                let response = recv.await.map_err(io::Error::other)?;
                append_frame(&mut output, &wire::encode_response(response))?;
            }
            Ok::<_, io::Error>(output)
        })
        .await
        .map_err(io::Error::other)??;
        timeout(IO_TIMEOUT, s.write_all(&output))
            .await
            .map_err(io::Error::other)??;
    }
}
fn append_frame(out: &mut Vec<u8>, payload: &[u8]) -> io::Result<()> {
    if payload.is_empty() || payload.len() > MAX_FRAME {
        return Err(invalid("frame length"));
    }
    out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    out.extend_from_slice(payload);
    Ok(())
}
// Every queue is bounded. Application messages are never dropped; the
// ordering owner blocks on an exhausted application window. Peer overload
// remains the explicitly lossy/replayed transport of the original adapter.
type Waiters = BTreeMap<RequestId, Vec<(Request, oneshot::Sender<Response>)>>;
#[allow(clippy::large_enum_variant)]
enum AppWork {
    Register(Vec<(Request, oneshot::Sender<Response>)>),
    Apply(Slot, Value),
    Tick,
}
#[allow(clippy::large_enum_variant)]
enum NetWork {
    Send(PeerId, PeerMessage),
    Broadcast(PeerMessage),
}
#[derive(Default)]
struct Metrics {
    applied: AtomicU64,
    executed: AtomicU64,
    dropped: AtomicU64,
}
fn application_loop(mut rx: mpsc::Receiver<AppWork>, metrics: Arc<Metrics>) -> io::Result<()> {
    let mut app = OrderedMachine::new();
    let mut waiting = Waiters::new();
    let mut wait_count = 0usize;
    while let Some(work) = rx.blocking_recv() {
        match work {
            AppWork::Register(group) => {
                for (request, reply) in group {
                    if let Some(result) = app.completed(request) {
                        let _ = reply.send(result);
                    } else if wait_count < MAX_WAITERS && !reply.is_closed() {
                        waiting
                            .entry(request.id)
                            .or_default()
                            .push((request, reply));
                        wait_count += 1;
                    }
                    // Overloaded client gets an unknown outcome, never false success.
                }
            }
            AppWork::Apply(slot, value) => {
                let requests = match value {
                    Value::Empty => Vec::new(),
                    Value::Command(c) => {
                        crate::batch::requests(c).ok_or(invalid("invalid decided batch"))?
                    }
                };
                let replies = app
                    .apply(slot.0, &requests)
                    .ok_or(invalid("application slot out of order"))?;
                metrics.applied.store(app.next(), Ordering::Relaxed);
                metrics
                    .executed
                    .store(app.completed_count() as u64, Ordering::Relaxed);
                for (id, _) in replies {
                    if let Some(entries) = waiting.remove(&id) {
                        wait_count -= entries.len();
                        for (request, reply) in entries {
                            let result = app
                                .completed(request)
                                .ok_or(invalid("missing applied response"))?;
                            let _ = reply.send(result);
                        }
                    }
                }
            }
            AppWork::Tick => {
                waiting.retain(|_, entries| {
                    let before = entries.len();
                    entries.retain(|(_, tx)| !tx.is_closed());
                    wait_count -= before - entries.len();
                    !entries.is_empty()
                });
            }
        }
    }
    Err(invalid("application channel closed"))
}
fn ordering_loop(
    mut orderer: Orderer,
    mut rx: mpsc::Receiver<Input>,
    app: mpsc::Sender<AppWork>,
    net: mpsc::Sender<NetWork>,
    metrics: Arc<Metrics>,
    own: PeerId,
    report_stats: bool,
) -> io::Result<()> {
    let mut last_stats = std::time::Instant::now();
    let mut reported_dropped = 0;
    while let Some(input) = rx.blocking_recv() {
        let event = match input {
            Input::Peer(sender, message) => Event::Peer(sender, message),
            Input::ClientBatch(group) => {
                let requests = group.iter().map(|(r, _)| *r).collect();
                // FIFO: registration precedes all decisions caused by this event.
                app.blocking_send(AppWork::Register(group))
                    .map_err(io::Error::other)?;
                Event::ClientBatch(requests)
            }
            Input::Tick => {
                app.blocking_send(AppWork::Tick).map_err(io::Error::other)?;
                let dropped = metrics.dropped.load(Ordering::Relaxed);
                if dropped != reported_dropped {
                    eprintln!(
                        "replica {}: outbound queue drops (cumulative): {}",
                        own.0, dropped
                    );
                    reported_dropped = dropped;
                }
                if report_stats && last_stats.elapsed() >= Duration::from_secs(1) {
                    let s = orderer.stats();
                    let applied = metrics.applied.load(Ordering::Relaxed);
                    let executed = metrics.executed.load(Ordering::Relaxed);
                    eprintln!(
                        "rabia_stats replica={} installed={} nonempty={} empty={} batch_entries={} new_requests={} local_decisions={} local_fast={} local_slow={} local_phases={} coin_requests={} learned={} applied={} executed={}",
                        own.0,
                        s.installed,
                        s.nonempty,
                        s.empty,
                        s.batch_entries,
                        s.new_requests,
                        s.local_decisions,
                        s.local_fast,
                        s.local_slow,
                        s.local_phases,
                        s.coin_requests,
                        s.learned,
                        applied,
                        executed
                    );
                    last_stats = std::time::Instant::now();
                }
                Event::Tick
            }
        };
        for effect in orderer.step(event).map_err(io::Error::other)? {
            match effect {
                OrderEffect::Apply(slot, value) => app
                    .blocking_send(AppWork::Apply(slot, value))
                    .map_err(io::Error::other)?,
                OrderEffect::Send(peer, message) => net
                    .blocking_send(NetWork::Send(peer, message))
                    .map_err(io::Error::other)?,
                OrderEffect::Broadcast(message) => net
                    .blocking_send(NetWork::Broadcast(message))
                    .map_err(io::Error::other)?,
                // Registration already consults the application cache. Because
                // all Apply/Register messages use the same FIFO producer,
                // an ordered retry's prior Apply precedes its registration.
                OrderEffect::Lookup(_) => {}
            }
        }
    }
    Err(invalid("ordering channel closed"))
}
fn enqueue(
    writers: &[Option<mpsc::Sender<Arc<[u8]>>>],
    peer: PeerId,
    frame: Arc<[u8]>,
    metrics: &Metrics,
) -> io::Result<()> {
    let tx = writers
        .get(peer.0 as usize)
        .ok_or(invalid("effect destination"))?;
    if let Some(tx) = tx {
        match tx.try_send(frame) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                metrics.dropped.fetch_add(1, Ordering::Relaxed);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Err(invalid("peer writer stopped"));
            }
        }
    }
    Ok(())
}
async fn peer_service(
    c: Arc<Cluster>,
    own: PeerId,
    tx: mpsc::Sender<Input>,
    mut outgoing: mpsc::Receiver<NetWork>,
    batch: usize,
    metrics: Arc<Metrics>,
) -> io::Result<()> {
    let listener = TcpListener::bind(c.nodes[own.0 as usize].peer).await?;
    let mut writers = Vec::new();
    for i in 0..c.nodes.len() {
        if i == own.0 as usize {
            writers.push(None);
            continue;
        }
        let (send, recv) = mpsc::channel(QUEUE);
        writers.push(Some(send));
        tokio::spawn(peer_writer(c.clone(), own, PeerId(i as u16), recv, batch));
    }
    let slots = Arc::new(Semaphore::new(c.nodes.len() * 2 + 8));
    let mut tick = interval(Duration::from_millis(200));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            accepted=listener.accept()=>{
                let (s,_) = accepted?;
                if let Ok(permit)=slots.clone().try_acquire_owned() {
                    let c=c.clone(); let tx=tx.clone();
                    tokio::spawn(async move {let _permit=permit;let _=peer_reader(c,own,s,tx).await;});
                }
            }
            work=outgoing.recv()=>{
                let work=work.ok_or(invalid("network channel closed"))?;
                let (destination,message)=match work {
                    NetWork::Send(peer,m)=>(Some(peer),m),
                    NetWork::Broadcast(m)=>(None,m),
                };
                let mut bytes=Vec::new();
                append_frame(&mut bytes,&wire::encode(message))?;
                let frame:Arc<[u8]>=bytes.into();
                if let Some(peer)=destination {enqueue(&writers,peer,frame,&metrics)?;}
                else {for i in 0..writers.len(){enqueue(&writers,PeerId(i as u16),frame.clone(),&metrics)?;}}
            }
            _=tick.tick()=>{
                // Never wait on the inbound queue from the outbound dispatcher:
                // that would create an ordering/network channel deadlock.
                match tx.try_send(Input::Tick) {
                    Ok(()) | Err(mpsc::error::TrySendError::Full(_))=>{},
                    Err(mpsc::error::TrySendError::Closed(_))=>return Err(invalid("ordering stopped")),
                }
            }
        }
    }
}
async fn client_service(addr: SocketAddr, tx: mpsc::Sender<Input>) -> io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    let slots = Arc::new(Semaphore::new(MAX_WAITERS));
    loop {
        let (s, _) = listener.accept().await?;
        if let Ok(permit) = slots.clone().try_acquire_owned() {
            let tx = tx.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let _ = client_connection(s, tx).await;
            });
        }
    }
}
fn setting(name: &str, default: usize, max: usize) -> io::Result<usize> {
    let value = match std::env::var(name) {
        Ok(v) => v.parse::<usize>().map_err(|_| invalid(name))?,
        Err(std::env::VarError::NotPresent) => default,
        Err(_) => return Err(invalid(name)),
    };
    if !(1..=max).contains(&value) {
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
    let node = c
        .nodes
        .get(own.0 as usize)
        .ok_or(invalid("local ID"))?
        .clone();
    let config = Config::new(c.nodes.len() as u16).map_err(io::Error::other)?;
    let mut orderer =
        Orderer::new(config, own, c.seed, Limits::default()).map_err(io::Error::other)?;
    orderer
        .set_batch_size(setting("RABIA_CONSENSUS_BATCH", 1, crate::MAX_BATCH)?)
        .map_err(io::Error::other)?;
    let peer_batch = setting("RABIA_PEER_BATCH", 1, 64)?;
    let client_workers = setting("RABIA_CLIENT_WORKERS", 1, 64)?;
    let peer_workers = setting("RABIA_PEER_WORKERS", 1, 64)?;
    let app_window = setting("RABIA_APP_WINDOW", 64, 4096)?;
    let report_stats = std::env::var_os("RABIA_STATS").is_some_and(|v| v == "1");
    let c = Arc::new(c);
    let metrics = Arc::new(Metrics::default());
    let (input_tx, input_rx) = mpsc::channel(QUEUE);
    let (app_tx, app_rx) = mpsc::channel(app_window);
    let (net_tx, net_rx) = mpsc::channel(QUEUE);
    let (fault_tx, mut fault_rx) = mpsc::channel(4);
    let m = metrics.clone();
    worker("rabia-apply", fault_tx.clone(), move || {
        application_loop(app_rx, m)
    })?;
    let m = metrics.clone();
    worker("rabia-order", fault_tx.clone(), move || {
        ordering_loop(orderer, input_rx, app_tx, net_tx, m, own, report_stats)
    })?;
    let tx = input_tx.clone();
    worker("rabia-client", fault_tx.clone(), move || {
        io_runtime("rabia-client-io", client_workers)?.block_on(client_service(node.client, tx))
    })?;
    worker("rabia-peer", fault_tx, move || {
        io_runtime("rabia-peer-io", peer_workers)?
            .block_on(peer_service(c, own, input_tx, net_rx, peer_batch, metrics))
    })?;
    Err(io::Error::other(
        fault_rx
            .recv()
            .await
            .unwrap_or_else(|| "all workers stopped".to_owned()),
    ))
}
pub async fn call(addr: SocketAddr, request: Request) -> io::Result<Response> {
    let mut s = timeout(IO_TIMEOUT, TcpStream::connect(addr))
        .await
        .map_err(io::Error::other)??;
    s.set_nodelay(true)?;
    timeout(
        IO_TIMEOUT,
        write_frame(&mut s, &wire::encode_client(request)),
    )
    .await
    .map_err(io::Error::other)??;
    let bytes = timeout(Duration::from_secs(35), read_frame(&mut s))
        .await
        .map_err(io::Error::other)??;
    wire::decode_response(&bytes).map_err(|_| invalid("response"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request::Operation;

    #[test]
    fn application_fifo_resolves_waiters_before_and_after_decision() {
        let (tx, rx) = mpsc::channel(1);
        let metrics = Arc::new(Metrics::default());
        let m = metrics.clone();
        let thread = std::thread::spawn(move || application_loop(rx, m));
        let put = Request {
            id: RequestId {
                client: 1,
                sequence: 1,
            },
            operation: Operation::Put { key: 9, value: 42 },
        };
        let conflict = Request {
            operation: Operation::Delete { key: 9 },
            ..put
        };
        let (early, mut early_rx) = oneshot::channel();
        let (other, other_rx) = oneshot::channel();
        tx.blocking_send(AppWork::Register(vec![(put, early), (conflict, other)]))
            .unwrap();
        assert!(matches!(
            early_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        let c = crate::batch::build(&[put], PeerId(0), 0).unwrap();
        tx.blocking_send(AppWork::Apply(Slot(0), Value::Command(c)))
            .unwrap();
        assert_eq!(early_rx.blocking_recv().unwrap(), Response::Value(None));
        assert_eq!(other_rx.blocking_recv().unwrap(), Response::IdConflict);
        let (late, late_rx) = oneshot::channel();
        tx.blocking_send(AppWork::Register(vec![(put, late)]))
            .unwrap();
        assert_eq!(late_rx.blocking_recv().unwrap(), Response::Value(None));
        assert_eq!(metrics.applied.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.executed.load(Ordering::Relaxed), 1);
        tx.blocking_send(AppWork::Apply(Slot(0), Value::Command(c)))
            .unwrap();
        assert!(thread.join().unwrap().is_err());
        assert_eq!(metrics.applied.load(Ordering::Relaxed), 1);
    }
}
