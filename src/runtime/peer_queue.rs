//! Per-destination counters for framed allocations in the queue and writer.
use std::{
    fmt::Write,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};
use tokio::sync::OwnedSemaphorePermit;

#[derive(Default)]
pub(super) struct QueueStats {
    count_drops: AtomicU64,
    byte_drops: AtomicU64,
    // Live bytes occupy the low word, live messages the high word. Senders
    // reserve actual byte permits first and limits keep both below 2^32.
    live: AtomicU64,
    peak_bytes: AtomicU64,
    peak_messages: AtomicU64,
    sent_frames: AtomicU64,
    sent_bytes: AtomicU64,
    service_ns: AtomicU64,
    queue_ns: AtomicU64,
    queue_samples: AtomicU64,
    connect_retries: AtomicU64,
    write_retries: AtomicU64,
}

impl QueueStats {
    pub(super) fn count_drop(&self) {
        self.count_drops.fetch_add(1, Relaxed);
    }

    pub(super) fn byte_drop(&self) {
        self.byte_drops.fetch_add(1, Relaxed);
    }

    fn add(&self, charge: u64) {
        let live = self.live.fetch_add(charge, Relaxed) + charge;
        let (bytes, messages) = unpack(live);
        // Avoid a contended read-modify-write on steady-state traffic.
        if bytes > self.peak_bytes.load(Relaxed) {
            self.peak_bytes.fetch_max(bytes, Relaxed);
        }
        if messages > self.peak_messages.load(Relaxed) {
            self.peak_messages.fetch_max(messages, Relaxed);
        }
    }

    pub(super) fn track(
        self: &Arc<Self>,
        bytes: u32,
        permit: OwnedSemaphorePermit,
        plane: Option<&Arc<Self>>,
    ) -> QueueCredit {
        let charge = (1u64 << 32) | u64::from(bytes);
        self.add(charge);
        if let Some(plane) = plane {
            plane.add(charge);
        }
        QueueCredit {
            stats: self.clone(),
            plane: plane.cloned(),
            charge,
            _permit: permit,
        }
    }

    pub(super) fn sent(&self, frames: usize, bytes: usize, elapsed_ns: u128) {
        self.sent_frames.fetch_add(frames as u64, Relaxed);
        self.sent_bytes.fetch_add(bytes as u64, Relaxed);
        self.service_ns
            .fetch_add(elapsed_ns.min(u64::MAX as u128) as u64, Relaxed);
    }

    pub(super) fn queued(&self, elapsed_ns: u128) {
        self.queue_samples.fetch_add(1, Relaxed);
        self.queue_ns
            .fetch_add(elapsed_ns.min(u64::MAX as u128) as u64, Relaxed);
    }

    pub(super) fn connect_retry(&self) {
        self.connect_retries.fetch_add(1, Relaxed);
    }

    pub(super) fn write_retry(&self) {
        self.write_retries.fetch_add(1, Relaxed);
    }

    fn writer_sample(&self) -> [u64; 7] {
        [
            self.sent_frames.load(Relaxed),
            self.sent_bytes.load(Relaxed),
            self.service_ns.load(Relaxed),
            self.queue_ns.load(Relaxed),
            self.queue_samples.load(Relaxed),
            self.connect_retries.load(Relaxed),
            self.write_retries.load(Relaxed),
        ]
    }

    fn sample(&self) -> [u64; 6] {
        let (bytes, messages) = unpack(self.live.load(Relaxed));
        [
            self.count_drops.load(Relaxed),
            self.byte_drops.load(Relaxed),
            bytes,
            self.peak_bytes.load(Relaxed),
            messages,
            self.peak_messages.load(Relaxed),
        ]
    }
}

fn unpack(live: u64) -> (u64, u64) {
    (live & u64::from(u32::MAX), live >> 32)
}

pub(super) struct QueueCredit {
    stats: Arc<QueueStats>,
    plane: Option<Arc<QueueStats>>,
    charge: u64,
    _permit: OwnedSemaphorePermit,
}

impl Drop for QueueCredit {
    fn drop(&mut self) {
        // Decrement before returning capacity to another sender.
        self.stats.live.fetch_sub(self.charge, Relaxed);
        if let Some(plane) = &self.plane {
            plane.live.fetch_sub(self.charge, Relaxed);
        }
    }
}

pub(super) fn fields(queues: &[Arc<QueueStats>], own: u16) -> String {
    named_fields(queues, own, "peerq", "outbound")
}

pub(super) fn named_fields(
    queues: &[Arc<QueueStats>],
    own: u16,
    peer_prefix: &str,
    total_prefix: &str,
) -> String {
    const NAMES: [&str; 6] = [
        "count_drops",
        "byte_drops",
        "live_bytes",
        "peak_bytes",
        "live_messages",
        "peak_messages",
    ];
    let mut totals = [0; 6];
    let mut fields = String::new();
    for (peer, queue) in queues.iter().enumerate() {
        if peer == own as usize {
            continue;
        }
        for (i, value) in queue.sample().into_iter().enumerate() {
            write!(fields, " {peer_prefix}_{peer}_{}={value}", NAMES[i]).unwrap();
            totals[i] = if i == 3 || i == 5 {
                totals[i].max(value)
            } else {
                totals[i] + value
            };
        }
    }
    for (name, value) in NAMES.into_iter().zip(totals) {
        write!(fields, " {total_prefix}_{name}={value}").unwrap();
    }
    fields
}

pub(super) fn writer_fields(queues: &[Arc<QueueStats>], own: u16, prefix: &str) -> String {
    const NAMES: [&str; 7] = [
        "sent_frames",
        "sent_bytes",
        "service_ns",
        "queue_ns",
        "queue_samples",
        "connect_retries",
        "write_retries",
    ];
    let mut totals = [0u64; 7];
    for (peer, queue) in queues.iter().enumerate() {
        if peer != own as usize {
            for (total, value) in totals.iter_mut().zip(queue.writer_sample()) {
                *total = total.saturating_add(value);
            }
        }
    }
    let mut fields = String::new();
    for (name, value) in NAMES.into_iter().zip(totals) {
        write!(fields, " {prefix}_{name}={value}").unwrap();
    }
    fields
}
