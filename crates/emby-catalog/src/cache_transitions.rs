//! Prevent a late Redis SET from overtaking invalidation. Each cache owns
//! its own admission state. Never hold the mutex while waiting for Redis.
use emby_core::concurrency::lock_unpoisoned;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::watch;

#[derive(Default)]
pub(crate) struct Transitions {
    pending: usize,

    // Each in-flight shared fill owns a receiver. Revocation stops admission
    // before draining them, so a late SET cannot follow the critical DEL.
    fills: Option<watch::Sender<()>>,
}

impl Transitions {
    pub(crate) fn bypass_shared(&self) -> bool {
        self.pending != 0
    }

    pub(crate) fn admit_fill(&mut self) -> Option<watch::Receiver<()>> {
        if self.bypass_shared() {
            return None;
        }
        Some(
            self.fills
                .get_or_insert_with(|| watch::channel(()).0)
                .subscribe(),
        )
    }
}

pub(crate) struct Revocation<'a> {
    transitions: &'a Mutex<Transitions>,
    fills: Option<watch::Sender<()>>,
    complete: bool,
    generation: &'a AtomicU64,
}

impl<'a> Revocation<'a> {
    pub(crate) fn begin(
        transitions: &'a Mutex<Transitions>,
        generation: &'a AtomicU64,
        clear: impl FnOnce(),
    ) -> Self {
        let mut state = lock_unpoisoned(transitions);
        state.pending += 1;
        clear();
        Self {
            transitions,
            fills: state.fills.clone(),
            complete: false,
            generation,
        }
    }

    pub(crate) fn finish(mut self, success: bool) {
        self.complete = success;
    }

    pub(crate) async fn drain(&self) {
        if let Some(fills) = &self.fills {
            fills.closed().await;
        }
    }
}

impl Drop for Revocation<'_> {
    fn drop(&mut self) {
        let mut state = lock_unpoisoned(self.transitions);
        state.pending -= 1;
        if !self.complete {
            // A cancelled or failed UNLINK must never expose the old namespace.
            self.generation.fetch_add(1, Ordering::AcqRel);
        }
    }
}
