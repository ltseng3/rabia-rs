//! Owner-local, sampled elapsed-time diagnostics. No application or protocol
//! state participates in these measurements. The disabled path reads no clock.
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub(super) fn unix_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

#[derive(Default)]
pub(super) struct Stages {
    every: usize,
    remaining: usize,
    samples: u64,
    last_report: u64,
    count: [u64; 8],
    ns: [u64; 8],
}

impl Stages {
    pub(super) fn new(every: usize) -> Self {
        Self {
            every,
            ..Self::default()
        }
    }

    pub(super) fn begin(&mut self) -> Option<Instant> {
        if self.every == 0 {
            return None;
        }
        if self.remaining != 0 {
            self.remaining -= 1;
            return None;
        }
        self.remaining = self.every - 1;
        self.samples = self.samples.saturating_add(1);
        Some(Instant::now())
    }

    pub(super) fn end(&mut self, stage: usize, started: Option<Instant>) {
        if let Some(started) = started {
            self.count[stage] = self.count[stage].saturating_add(1);
            self.ns[stage] = self.ns[stage].saturating_add(started.elapsed().as_nanos() as u64);
        }
    }

    pub(super) fn next(started: Option<Instant>) -> Option<Instant> {
        started.map(|_| Instant::now())
    }

    pub(super) fn due(&mut self) -> bool {
        if self.samples != self.last_report
            && (self.samples == 1 || self.samples.is_multiple_of(16))
        {
            self.last_report = self.samples;
            true
        } else {
            false
        }
    }

    pub(super) fn report(&mut self, owner: &str) {
        if self.due() {
            self.emit(owner);
        }
    }

    pub(super) fn emit(&self, owner: &str) {
        eprintln!(
            "rabia_v16_stage owner={owner} unix_ns={} samples={} count={:?} ns={:?}",
            unix_ns(),
            self.samples,
            self.count,
            self.ns
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_has_no_samples_and_enabled_samples_exactly() {
        let mut disabled = Stages::new(0);
        for _ in 0..100 {
            assert!(disabled.begin().is_none());
            assert!(!disabled.due());
        }
        let mut enabled = Stages::new(4);
        for i in 0..65 {
            let sample = enabled.begin();
            assert_eq!(sample.is_some(), i % 4 == 0);
            enabled.end(2, sample);
            assert_eq!(enabled.due(), i == 0 || i == 60);
        }
        assert_eq!(enabled.count[2], 17);
        assert_eq!(enabled.samples, 17);
    }
}
