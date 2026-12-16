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
}

impl QueueStats {
    pub(super) fn count_drop(&self) {
        self.count_drops.fetch_add(1, Relaxed);
    }

    pub(super) fn byte_drop(&self) {
        self.byte_drops.fetch_add(1, Relaxed);
    }

    pub(super) fn track(self: &Arc<Self>, bytes: u32, permit: OwnedSemaphorePermit) -> QueueCredit {
        let charge = (1u64 << 32) | u64::from(bytes);
        let live = self.live.fetch_add(charge, Relaxed) + charge;
        let (bytes, messages) = unpack(live);
        // Avoid a contended read-modify-write on steady-state traffic.
        if bytes > self.peak_bytes.load(Relaxed) {
            self.peak_bytes.fetch_max(bytes, Relaxed);
        }
        if messages > self.peak_messages.load(Relaxed) {
            self.peak_messages.fetch_max(messages, Relaxed);
        }
        QueueCredit {
            stats: self.clone(),
            charge,
            _permit: permit,
        }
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
    charge: u64,
    _permit: OwnedSemaphorePermit,
}

impl Drop for QueueCredit {
    fn drop(&mut self) {
        // Decrement before returning capacity to another sender.
        self.stats.live.fetch_sub(self.charge, Relaxed);
    }
}

pub(super) fn fields(queues: &[Arc<QueueStats>], own: u16) -> String {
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
            write!(fields, " peerq_{peer}_{}={value}", NAMES[i]).unwrap();
            totals[i] = if i == 3 || i == 5 {
                totals[i].max(value)
            } else {
                totals[i] + value
            };
        }
    }
    for (name, value) in NAMES.into_iter().zip(totals) {
        write!(fields, " outbound_{name}={value}").unwrap();
    }
    fields
}
