use super::LaneWork;
use std::{
    sync::{Arc, Condvar, Mutex},
    time::Instant,
};
use tokio::sync::mpsc;

struct State {
    deadlines: Vec<Option<Instant>>,
    owners: usize,
}

struct Shared {
    state: Mutex<State>,
    changed: Condvar,
}

pub(super) struct IdleTimers(Arc<Shared>);

/// One registration per worker. The worker still owns every lane deadline.
pub(super) struct IdleAlarm {
    shared: Arc<Shared>,
    index: usize,
    armed: Option<Instant>,
}

impl IdleTimers {
    pub(super) fn new(workers: usize) -> (Self, Vec<IdleAlarm>) {
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                deadlines: vec![None; workers],
                owners: workers,
            }),
            changed: Condvar::new(),
        });
        let alarms = (0..workers)
            .map(|index| IdleAlarm {
                shared: shared.clone(),
                index,
                armed: None,
            })
            .collect();
        (Self(shared), alarms)
    }

    /// Use a timed OS wait. The regular recovery tick and Tokio's time wheel
    /// do not provide a microsecond wait for the blocking lane workers.
    pub(super) fn run(self, workers: Vec<mpsc::WeakSender<LaneWork>>) {
        let shared = self.0;
        let mut state = shared.state.lock().unwrap();
        while state.owners != 0 {
            let next = state
                .deadlines
                .iter()
                .enumerate()
                .filter_map(|(index, deadline)| deadline.map(|time| (time, index)))
                .min();
            let Some((deadline, index)) = next else {
                state = shared.changed.wait(state).unwrap();
                continue;
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !remaining.is_zero() {
                (state, _) = shared.changed.wait_timeout(state, remaining).unwrap();
                continue;
            }
            state.deadlines[index] = None;
            drop(state);
            if let Some(worker) = workers[index].upgrade() {
                // A full mailbox already guarantees work for this worker. It
                // checks due deadlines after each item, so one wake suffices.
                let _ = worker.try_send(LaneWork::Wake);
            }
            state = shared.state.lock().unwrap();
        }
    }
}

impl IdleAlarm {
    pub(super) fn set(&mut self, deadline: Option<Instant>) {
        if self.armed == deadline {
            return;
        }
        self.armed = deadline;
        self.shared.state.lock().unwrap().deadlines[self.index] = deadline;
        self.shared.changed.notify_one();
    }
}

impl Drop for IdleAlarm {
    fn drop(&mut self) {
        let mut state = self.shared.state.lock().unwrap();
        state.deadlines[self.index] = None;
        state.owners -= 1;
        self.shared.changed.notify_one();
    }
}
