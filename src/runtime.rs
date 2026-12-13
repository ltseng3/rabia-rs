//! Trusted Tokio I/O adapter. Only the Engine owns consensus/application state.
//! Connection identity is checked against static configuration; this is NOT
//! cryptographic authentication. Use only a private trusted experiment LAN.
use crate::request::{Request, RequestId, Response};
use crate::smr::{Effect, Engine, Event, Limits, PeerMessage};
use crate::wire::{self, MAX_FRAME};
use crate::{Config, PeerId};
use std::{collections::BTreeMap, io, net::SocketAddr, sync::Arc, time::Duration};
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
    mut rx: mpsc::Receiver<PeerMessage>,
    batch: usize,
) {
    let mut stream = None;
    while let Some(m) = rx.recv().await {
        let mut bytes = Vec::with_capacity(batch * (MAX_FRAME + 2));
        // encode() produces bounded nonempty frames for all PeerMessage variants.
        if append_frame(&mut bytes, &wire::encode(m)).is_err() {
            return;
        }
        for _ in 1..batch {
            match rx.try_recv() {
                Ok(m) => {
                    if append_frame(&mut bytes, &wire::encode(m)).is_err() {
                        return;
                    }
                }
                Err(_) => break,
            }
        }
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
            if matches!(timeout(IO_TIMEOUT, s.write_all(&bytes)).await, Ok(Ok(()))) {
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

        // Admit the entire group before waiting. Every request still goes
        // through Engine::step and its own consensus slot. Ordered responses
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
fn enqueue(
    writers: &[Option<mpsc::Sender<PeerMessage>>],
    peer: PeerId,
    m: PeerMessage,
    dropped: &mut u64,
) -> io::Result<()> {
    let tx = writers
        .get(peer.0 as usize)
        .ok_or(invalid("effect destination"))?;
    if let Some(tx) = tx {
        // Never block the owner on a crashed peer. Tick replays active
        // consensus and pending messages; catch-up replays decided history.
        // Queue-full loss is counted, not hidden. No liveness proof.
        match tx.try_send(m) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                *dropped = dropped.saturating_add(1);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Err(invalid("peer writer stopped unexpectedly"));
            }
        }
    }
    Ok(())
}
type Waiters = BTreeMap<RequestId, Vec<(Request, oneshot::Sender<Response>)>>;
fn dispatch(
    engine: &Engine,
    writers: &[Option<mpsc::Sender<PeerMessage>>],
    waiting: &mut Waiters,
    effects: Vec<Effect>,
    dropped: &mut u64,
) -> io::Result<()> {
    for e in effects {
        match e {
            Effect::Send(peer, m) => enqueue(writers, peer, m, dropped)?,
            Effect::Broadcast(m) => {
                for i in 0..writers.len() {
                    enqueue(writers, PeerId(i as u16), m, dropped)?;
                }
            }
            Effect::Reply(id, _) => {
                if let Some(entries) = waiting.remove(&id) {
                    for (request, tx) in entries {
                        // Bind reply to the actual request, not merely its ID.
                        // A conflicting concurrent reuse receives IdConflict.
                        if let Some(r) = engine.completed(request) {
                            let _ = tx.send(r);
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
pub async fn serve(c: Cluster, own: PeerId) -> io::Result<()> {
    let node = c
        .nodes
        .get(own.0 as usize)
        .ok_or(invalid("local ID"))?
        .clone();
    let config = Config::new(c.nodes.len() as u16).map_err(io::Error::other)?;
    let mut engine =
        Engine::new(config, own, c.seed, Limits::default()).map_err(io::Error::other)?;
    let batch_size = match std::env::var("RABIA_CONSENSUS_BATCH") {
        Ok(v) => v
            .parse::<usize>()
            .map_err(|_| invalid("RABIA_CONSENSUS_BATCH"))?,
        Err(std::env::VarError::NotPresent) => 1,
        Err(_) => return Err(invalid("RABIA_CONSENSUS_BATCH")),
    };
    engine
        .set_batch_size(batch_size)
        .map_err(io::Error::other)?;
    let report_stats = std::env::var_os("RABIA_STATS").is_some_and(|v| v == "1");
    let mut last_stats = std::time::Instant::now();
    let c = Arc::new(c);
    let peer_listener = TcpListener::bind(node.peer).await?;
    let client_listener = TcpListener::bind(node.client).await?;
    let (tx, mut rx) = mpsc::channel(QUEUE);
    let peer_batch = match std::env::var("RABIA_PEER_BATCH") {
        Ok(v) => v
            .parse::<usize>()
            .map_err(|_| invalid("RABIA_PEER_BATCH"))?,
        Err(std::env::VarError::NotPresent) => 1,
        Err(_) => return Err(invalid("RABIA_PEER_BATCH")),
    };
    if !(1..=64).contains(&peer_batch) {
        return Err(invalid("RABIA_PEER_BATCH must be 1..=64"));
    }
    let mut writers = Vec::new();
    for i in 0..config.replicas() {
        if i == own.0 {
            writers.push(None);
            continue;
        }
        let (send, recv) = mpsc::channel(QUEUE);
        writers.push(Some(send));
        tokio::spawn(peer_writer(c.clone(), own, PeerId(i), recv, peer_batch));
    }
    let peer_slots = Arc::new(Semaphore::new(c.nodes.len() * 2 + 8));
    let client_slots = Arc::new(Semaphore::new(MAX_WAITERS));
    let mut waiting = Waiters::new();
    let mut dropped = 0u64;
    let mut reported_dropped = 0u64;
    let mut tick = interval(Duration::from_millis(200));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let event = tokio::select! {
            accepted=peer_listener.accept()=>{
                let (s,_)=accepted?;
                if let Ok(permit)=peer_slots.clone().try_acquire_owned(){
                    let c=c.clone();let tx=tx.clone();
                    tokio::spawn(async move {let _permit=permit;let _=peer_reader(c,own,s,tx).await;});
                }
                continue;
            }
            accepted=client_listener.accept()=>{
                let (s,_)=accepted?;
                if let Ok(permit)=client_slots.clone().try_acquire_owned(){
                    let tx=tx.clone();
                    tokio::spawn(async move {let _permit=permit;let _=client_connection(s,tx).await;});
                }
                continue;
            }
            msg=rx.recv()=>{
                match msg.ok_or(invalid("event queue closed"))? {
                    Input::Peer(sender,m)=>Event::Peer(sender,m),
                    Input::ClientBatch(group)=>{
                        if waiting.values().map(Vec::len).sum::<usize>() + group.len() > MAX_WAITERS {continue;}
                        let mut requests = Vec::with_capacity(group.len());
                        for (r,reply) in group {
                            waiting.entry(r.id).or_default().push((r,reply));
                            requests.push(r);
                        }
                        Event::ClientBatch(requests)
                    }
                }
            }
            _=tick.tick()=>{
                waiting.retain(|_,v|{v.retain(|(_,s)|!s.is_closed());!v.is_empty()});
                if dropped != reported_dropped {
                    eprintln!("replica {}: outbound queue drops (cumulative): {}", own.0, dropped);
                    reported_dropped = dropped;
                }
                if report_stats && last_stats.elapsed() >= Duration::from_secs(1) {
                    let s = engine.stats();
                    eprintln!("rabia_stats replica={} installed={} nonempty={} empty={} batch_entries={} new_requests={} local_decisions={} local_fast={} local_slow={} local_phases={} coin_requests={} learned={}",own.0,s.installed,s.nonempty,s.empty,s.batch_entries,s.new_requests,s.local_decisions,s.local_fast,s.local_slow,s.local_phases,s.coin_requests,s.learned);
                    last_stats = std::time::Instant::now();
                }
                Event::Tick
            }
        };
        let effects = engine.step(event).map_err(io::Error::other)?;
        dispatch(&engine, &writers, &mut waiting, effects, &mut dropped)?;
    }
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
