//! Closed-loop load for the private canonical TCP fixture, not etcd or
//! a linearizability oracle. Each connection owns disjoint exact keys.
use crate::payload::SharedPayload;
use crate::v16_application::{Operation, Span};
use crate::v16_wire::{CommandBatch, CommandLimits};
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

const LIMITS: CommandLimits = CommandLimits {
    batch_bytes: 1024 * 1024,
    operations: 128,
    key_bytes: 64,
    value_bytes: 4096,
};
const BIN_US: u64 = 25;
const BINS: usize = 4096;
const IO_LIMIT: Duration = Duration::from_secs(35);

fn bad(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[derive(Clone, Copy, Debug)]
enum Workload {
    Read,
    Put,
    Mixed,
}

struct Config {
    targets: Vec<SocketAddr>,
    clients: usize,
    group: usize,
    value: usize,
    workload: Workload,
    warmup: Duration,
    measure: Duration,
    workers: usize,
}

impl Config {
    fn parse(args: &[String]) -> io::Result<Self> {
        if args.len() != 8 {
            return Err(bad(
                "usage: rabia-canonical-load IP:PORT[,IP:PORT] clients group value_bytes read|put|mixed warmup_secs measure_secs workers",
            ));
        }
        let number = |i: usize| args[i].parse::<usize>().map_err(io::Error::other);
        let targets = args[0]
            .split(',')
            .map(str::parse)
            .collect::<Result<Vec<SocketAddr>, _>>()
            .map_err(io::Error::other)?;
        let clients = number(1)?;
        let group = number(2)?;
        let value = number(3)?;
        let workload = match args[4].as_str() {
            "read" => Workload::Read,
            "put" => Workload::Put,
            "mixed" => Workload::Mixed,
            _ => return Err(bad("invalid workload")),
        };
        let warmup = number(5)?;
        let measure = number(6)?;
        let workers = number(7)?;
        if targets.is_empty()
            || targets.len() > 5
            || !(1..=1024).contains(&clients)
            || !(1..=128).contains(&group)
            || !(1..=4096).contains(&value)
            || warmup > 60
            || !(1..=120).contains(&measure)
            || !(1..=32).contains(&workers)
        {
            return Err(bad("load configuration outside bounded test range"));
        }
        Ok(Self {
            targets,
            clients,
            group,
            value,
            workload,
            warmup: Duration::from_secs(warmup as u64),
            measure: Duration::from_secs(measure as u64),
            workers,
        })
    }
}

#[derive(Clone, Copy, Default)]
struct KeyState {
    create: i64,
    modified: i64,
    version: i64,
}

struct Client {
    socket: BufReader<TcpStream>,
    keys: Vec<[u8; 16]>,
    value: Vec<u8>,
    state: Vec<KeyState>,
    last_revision: i64,
    // Prebuilt immutable bodies; no command serialization in measured loop.
    requests: [Request; 4],
    reply: Vec<u8>,
    workload: Workload,
}

#[derive(Clone, Copy)]
enum Outcome {
    Complete,
    Busy,
    TooLarge,
}

fn writes(pattern: usize, offset: usize) -> bool {
    match pattern {
        0 => false,
        1 => true,
        2 => offset.is_multiple_of(2),
        3 => !offset.is_multiple_of(2),
        _ => unreachable!(),
    }
}

struct Request {
    bytes: Vec<u8>,
    value_offsets: Vec<Option<usize>>,
}

fn version_prefix(version: i64, value: &mut [u8]) {
    let encoded = version.to_be_bytes();
    let length = value.len().min(encoded.len());
    value[..length].copy_from_slice(&encoded[encoded.len() - length..]);
}

impl Request {
    fn refresh(&mut self, states: &[KeyState], value_len: usize) {
        let prefix = value_len.min(8);
        for (offset, state) in self.value_offsets.iter().zip(states) {
            if let Some(offset) = offset {
                version_prefix(
                    state.version + 1,
                    &mut self.bytes[*offset..*offset + prefix],
                );
            }
        }
    }
}

fn request(keys: &[[u8; 16]], value: &SharedPayload, pattern: usize) -> io::Result<Request> {
    let operations: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(offset, key)| {
            if writes(pattern, offset) {
                Operation::Put {
                    key,
                    value,
                    prev_kv: false,
                }
            } else {
                Operation::Range {
                    span: Span::Exact(key),
                    limit: 0,
                    keys_only: false,
                    count_only: false,
                }
            }
        })
        .collect();
    let command = CommandBatch::encode(&operations, LIMITS).map_err(|e| bad(&format!("{e:?}")))?;
    let body = command.payload().as_slice();
    let mut framed = Vec::with_capacity(4 + body.len());
    framed.extend_from_slice(&(body.len() as u32).to_be_bytes());
    framed.extend_from_slice(body);
    // Fixed exact-key command layout, with all offsets checked against
    // the original serialized body before using them in the hot loop.
    let mut cursor = 9usize;
    let mut value_offsets = Vec::with_capacity(keys.len());
    for (offset, key) in keys.iter().enumerate() {
        if writes(pattern, offset) {
            let start = cursor + 2 + 4 + key.len() + 4;
            let end = start + value.as_slice().len();
            if framed.get(start..end) != Some(value.as_slice()) {
                return Err(bad("Put patch offset disagrees with codec"));
            }
            value_offsets.push(Some(start));
            cursor = end;
        } else {
            value_offsets.push(None);
            cursor += 2 + 8 + 1 + 4 + key.len();
        }
    }
    if cursor != framed.len() {
        return Err(bad("command patch layout length mismatch"));
    }
    Ok(Request {
        bytes: framed,
        value_offsets,
    })
}

struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if n > self.0.len() {
            return Err(bad("short reply"));
        }
        let (head, tail) = self.0.split_at(n);
        self.0 = tail;
        Ok(head)
    }

    fn byte(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn i64(&mut self) -> io::Result<i64> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn field(&mut self) -> io::Result<&'a [u8]> {
        let length = self.u32()? as usize;
        self.take(length)
    }
}

// Independent strict result parser. Private key ownership makes the expected
// value, create/mod revisions and versions known without global time ordering.
fn validate(
    body: &[u8],
    key: &[u8],
    value: &[u8],
    state: &mut KeyState,
    last_revision: &mut i64,
    put: bool,
) -> io::Result<()> {
    let mut r = Reader(body);
    if r.take(4)? != b"R16\x01" || r.byte()? != u8::from(put) {
        return Err(bad(
            "unexpected result type or deterministic application error",
        ));
    }
    let revision = r.i64()?;
    if revision < *last_revision || revision < 2 || (put && revision <= *last_revision) {
        return Err(bad("nonmonotonic revision"));
    }
    if put {
        if r.byte()? != 0 {
            return Err(bad("unexpected previous value"));
        }
        if state.version == 0 {
            state.create = revision;
        }
        state.modified = revision;
        state.version += 1;
    } else if r.u64()? != 1
        || r.byte()? != 0
        || r.u32()? != 1
        || r.field()? != key
        || r.byte()? != 1
        || r.field()? != value
        || r.i64()? != state.create
        || r.i64()? != state.modified
        || r.i64()? != state.version
        || revision < state.modified
        || state.version == 0
    {
        return Err(bad("incorrect exact Range result or metadata"));
    }
    if !r.0.is_empty() {
        return Err(bad("trailing result bytes"));
    }
    *last_revision = revision;
    Ok(())
}

impl Client {
    async fn connect(c: &Config, id: usize) -> io::Result<Self> {
        let mut socket = timeout(
            IO_LIMIT,
            TcpStream::connect(c.targets[id % c.targets.len()]),
        )
        .await
        .map_err(io::Error::other)??;
        socket.set_nodelay(true)?;
        timeout(IO_LIMIT, socket.write_all(b"\0\0R16C"))
            .await
            .map_err(io::Error::other)??;
        let keys: Vec<[u8; 16]> = (0..c.group)
            .map(|offset| {
                let mut key = [0; 16];
                key[..4].copy_from_slice(b"load");
                key[4..12].copy_from_slice(&(id as u64).to_be_bytes());
                key[12..].copy_from_slice(&(offset as u32).to_be_bytes());
                key
            })
            .collect();
        let value = vec![(id % 251 + 1) as u8; c.value];
        let payload = SharedPayload::from_vec(value.clone(), c.value).unwrap();
        let requests = [
            request(&keys, &payload, 0)?,
            request(&keys, &payload, 1)?,
            request(&keys, &payload, 2)?,
            request(&keys, &payload, 3)?,
        ];
        Ok(Self {
            socket: BufReader::with_capacity(64 * 1024, socket),
            keys,
            value,
            state: vec![KeyState::default(); c.group],
            last_revision: 0,
            requests,
            reply: vec![0; c.value + 128],
            workload: c.workload,
        })
    }

    async fn exchange(&mut self, pattern: usize) -> io::Result<Outcome> {
        let request = &mut self.requests[pattern];
        request.refresh(&self.state, self.value.len());
        self.socket.get_mut().write_all(&request.bytes).await?;
        for (offset, state) in self.state.iter_mut().enumerate() {
            let length = self.socket.read_u32().await? as usize;
            if length == 0 || length > self.reply.len() {
                return Err(bad("oversize or empty reply"));
            }
            self.socket.read_exact(&mut self.reply[..length]).await?;
            let body = &self.reply[..length];
            if length == 1 && offset == 0 {
                return match body[0] {
                    3 => Ok(Outcome::Busy),
                    4 => Ok(Outcome::TooLarge),
                    _ => Err(bad("unknown pre-order refusal")),
                };
            }
            if !writes(pattern, offset) {
                version_prefix(state.version, &mut self.value);
            }
            validate(
                body,
                &self.keys[offset],
                &self.value,
                state,
                &mut self.last_revision,
                writes(pattern, offset),
            )?;
        }
        Ok(Outcome::Complete)
    }

    async fn group(&mut self, pattern: usize) -> io::Result<Outcome> {
        timeout(IO_LIMIT, self.exchange(pattern))
            .await
            .map_err(io::Error::other)?
    }

    async fn initialize(&mut self) -> io::Result<()> {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match self.group(1).await? {
                Outcome::Complete => return Ok(()),
                Outcome::Busy if Instant::now() < deadline => {
                    sleep(Duration::from_millis(2)).await;
                }
                _ => return Err(bad("initialization refused")),
            }
        }
    }

    async fn run(mut self, start: Instant, measure: Instant, end: Instant) -> io::Result<Stats> {
        let mut stats = Stats::new();
        let mut iteration = 0usize;
        tokio::time::sleep_until(start.into()).await;
        while Instant::now() < end {
            let sent = Instant::now();
            let measured = sent >= measure;
            let pattern = match self.workload {
                Workload::Read => 0,
                Workload::Put => 1,
                Workload::Mixed => 2 + iteration % 2,
            };
            let outcome = self.group(pattern).await?;
            let finished = Instant::now();
            if measured {
                stats.attempted += 1;
                match outcome {
                    Outcome::Complete if finished <= end => {
                        stats.record(finished.duration_since(sent));
                    }
                    Outcome::Complete => stats.late += 1,
                    Outcome::Busy => stats.busy += 1,
                    Outcome::TooLarge => stats.too_large += 1,
                }
            }
            match outcome {
                Outcome::Complete => iteration = iteration.wrapping_add(1),
                Outcome::Busy | Outcome::TooLarge => {
                    // Explicit whole-group pre-order refusal is unambiguous;
                    // avoid spin on a saturated resource. Never retry I/O faults.
                    sleep(Duration::from_millis(1)).await;
                }
            }
        }
        Ok(stats)
    }
}

struct Stats {
    attempted: u64,
    completed: u64,
    late: u64,
    busy: u64,
    too_large: u64,
    maximum_us: u64,
    bins: Box<[u64]>,
}

impl Stats {
    fn new() -> Self {
        Self {
            attempted: 0,
            completed: 0,
            late: 0,
            busy: 0,
            too_large: 0,
            maximum_us: 0,
            bins: vec![0; BINS + 1].into_boxed_slice(),
        }
    }

    fn record(&mut self, elapsed: Duration) {
        let us = elapsed.as_micros().min(u64::MAX as u128) as u64;
        self.maximum_us = self.maximum_us.max(us);
        self.bins[(us / BIN_US).min(BINS as u64) as usize] += 1;
        self.completed += 1;
    }

    fn merge(&mut self, other: Self) {
        self.attempted += other.attempted;
        self.completed += other.completed;
        self.late += other.late;
        self.busy += other.busy;
        self.too_large += other.too_large;
        self.maximum_us = self.maximum_us.max(other.maximum_us);
        for (sum, value) in self.bins.iter_mut().zip(other.bins.iter()) {
            *sum += value;
        }
    }

    // Upper edge of the selected fixed-width bin; overflow is explicit.
    fn quantile(&self, percentile: u64) -> Option<u64> {
        if self.completed == 0 {
            return None;
        }
        let rank = (self.completed * percentile).div_ceil(100);
        let mut seen = 0;
        for (index, count) in self.bins.iter().enumerate() {
            seen += count;
            if seen >= rank {
                return (index < BINS).then_some((index as u64 + 1) * BIN_US);
            }
        }
        None
    }
}

async fn execute(c: Config) -> io::Result<()> {
    let c = std::sync::Arc::new(c);
    let mut setup = JoinSet::new();
    for id in 0..c.clients {
        let c = c.clone();
        setup.spawn(async move {
            let mut client = Client::connect(&c, id).await?;
            client.initialize().await?;
            Ok::<_, io::Error>(client)
        });
    }
    let mut clients = Vec::with_capacity(c.clients);
    while let Some(result) = setup.join_next().await {
        clients.push(result.map_err(io::Error::other)??);
    }
    let start = Instant::now() + Duration::from_millis(100);
    let measure = start + c.warmup;
    let end = measure + c.measure;
    let mut running = JoinSet::new();
    for client in clients {
        running.spawn(client.run(start, measure, end));
    }
    let mut stats = Stats::new();
    while let Some(result) = running.join_next().await {
        stats.merge(result.map_err(io::Error::other)??);
    }
    let group = c.group as u64;
    if stats.attempted != stats.completed + stats.late + stats.busy + stats.too_large
        || stats.bins.iter().sum::<u64>() != stats.completed
        || stats.completed == 0
    {
        return Err(bad("invalid or zero-completion measurement"));
    }
    let quantile = |q| {
        stats
            .quantile(q)
            .map_or_else(|| "null".to_owned(), |v| v.to_string())
    };
    let histogram = stats
        .bins
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    println!(
        "{{\"result\":\"PASS\",\"clients\":{},\"group\":{group},\"value_bytes\":{},\"workload\":\"{:?}\",\"seconds\":{},\"attempted_ops\":{},\"completed_ops\":{},\"late_ops\":{},\"busy_ops\":{},\"too_large_ops\":{},\"ops_per_second\":{:.3},\"p50_group_us\":{},\"p99_group_us\":{},\"max_group_us\":{},\"bin_us\":{BIN_US},\"overflow_groups\":{},\"group_histogram\":[{histogram}]}}",
        c.clients,
        c.value,
        c.workload,
        c.measure.as_secs(),
        stats.attempted * group,
        stats.completed * group,
        stats.late * group,
        stats.busy * group,
        stats.too_large * group,
        (stats.completed * group) as f64 / c.measure.as_secs_f64(),
        quantile(50),
        quantile(99),
        stats.maximum_us,
        stats.bins[BINS]
    );
    Ok(())
}

/// Run the experimental native client. No production server activation.
pub fn run(args: &[String]) -> io::Result<()> {
    let config = Config::parse(args)?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.workers)
        .enable_all()
        .build()?
        .block_on(execute(config))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_response_parser_checks_metadata_and_identity() {
        let mut state = KeyState::default();
        let mut rev = 0;
        let mut put = b"R16\x01\x01".to_vec();
        put.extend_from_slice(&2i64.to_be_bytes());
        put.push(0);
        validate(&put, b"k", b"v", &mut state, &mut rev, true).unwrap();
        let mut range = b"R16\x01\x00".to_vec();
        range.extend_from_slice(&3i64.to_be_bytes());
        range.extend_from_slice(&1u64.to_be_bytes());
        range.push(0);
        range.extend_from_slice(&1u32.to_be_bytes());
        range.extend_from_slice(&1u32.to_be_bytes());
        range.push(b'k');
        range.push(1);
        range.extend_from_slice(&1u32.to_be_bytes());
        range.push(b'v');
        for n in [2i64, 2, 1] {
            range.extend_from_slice(&n.to_be_bytes());
        }
        validate(&range, b"k", b"v", &mut state, &mut rev, false).unwrap();
        assert!(validate(&range, b"x", b"v", &mut state, &mut rev, false).is_err());
        assert!(validate(&range, b"k", b"w", &mut state, &mut rev, false).is_err());
        assert!(validate(&put, b"k", b"v", &mut state, &mut rev, true).is_err());
        range.push(0);
        assert!(validate(&range, b"k", b"v", &mut state, &mut rev, false).is_err());
    }

    #[test]
    fn patch_changes_only_original_put_value_fields() {
        for size in [1, 8, 256, 4096] {
            let keys = [[3; 16], [4; 16], [5; 16]];
            let value = SharedPayload::from_vec(vec![9; size], size).unwrap();
            let states = [
                KeyState {
                    version: 1,
                    ..KeyState::default()
                },
                KeyState {
                    version: 2,
                    ..KeyState::default()
                },
                KeyState {
                    version: 3,
                    ..KeyState::default()
                },
            ];
            for pattern in 0..4 {
                let mut request = request(&keys, &value, pattern).unwrap();
                request.refresh(&states, size);
                let body = &request.bytes[4..];
                let decoded = CommandBatch::decode(
                    SharedPayload::from_vec(body.to_vec(), body.len()).unwrap(),
                    LIMITS,
                )
                .unwrap();
                for (offset, op) in decoded.operations().enumerate() {
                    if writes(pattern, offset) {
                        let Operation::Put {
                            key,
                            value,
                            prev_kv,
                        } = op
                        else {
                            panic!("expected Put");
                        };
                        let mut expected = vec![9; size];
                        version_prefix(states[offset].version + 1, &mut expected);
                        assert_eq!(key, keys[offset]);
                        assert_eq!(value.as_slice(), expected);
                        assert!(!prev_kv);
                    } else {
                        assert!(
                            matches!(op, Operation::Range { span: Span::Exact(key), limit: 0, keys_only: false, count_only: false } if key == keys[offset])
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn histogram_merge_preserves_counts_and_reports_overflow() {
        let mut a = Stats::new();
        let mut b = Stats::new();
        a.record(Duration::from_micros(25));
        b.record(Duration::from_millis(200));
        a.merge(b);
        assert_eq!(a.completed, 2);
        assert_eq!(a.quantile(50), Some(50));
        assert_eq!(a.quantile(99), None);
        assert_eq!(a.bins[BINS], 1);
    }
}
