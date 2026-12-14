//! Leases on the segment slots of the ring memory.
//!
//! A lease keeps the writer from reusing a slot while another thread reads it. Only the ring
//! thread takes leases and checks them; any thread may return one.

use std::task::Waker;

use crate::loom::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use crate::loom::sync::{Arc, Mutex};

pub(crate) struct Leases {
    /// Number of leases on each slot.
    counts: Box<[AtomicU32]>,
    /// An append may be waiting. Lets the return of a lease skip the lock otherwise.
    armed: AtomicBool,
    /// Several tasks can wait in `append`, and any of them can be cancelled, so one waker is not
    /// enough.
    waiting: Mutex<Vec<Waker>>,
}

impl Leases {
    pub fn new(slots: usize) -> Leases {
        Leases {
            counts: (0..slots).map(|_| AtomicU32::new(0)).collect(),
            armed: AtomicBool::new(false),
            waiting: Mutex::new(Vec::new()),
        }
    }

    /// Nobody holds a lease on `slot`, and every read through a returned one happened before
    /// this. Only on the ring thread, so it stays free until the ring thread leases it again.
    pub fn is_free(&self, slot: usize) -> bool {
        self.counts[slot].load(Ordering::Acquire) == 0
    }

    /// Wakes `waker` when a slot becomes free. Call before checking `is_free`: a lease returned
    /// before this call does not wake, but the check sees it.
    pub fn wake_on_return(&self, waker: &Waker) {
        {
            let mut waiting = self.waiting.lock().unwrap();
            if !waiting.iter().any(|w| w.will_wake(waker)) {
                waiting.push(waker.clone());
            }
        }
        // A swap, not a store: if a returning thread found this unarmed and did not wake, reading
        // the value its swap left makes its return visible to the check that follows.
        self.armed.swap(true, Ordering::AcqRel);
    }

    fn wake_waiting(&self) {
        if self.armed.swap(false, Ordering::AcqRel) {
            let waiting = std::mem::take(&mut *self.waiting.lock().unwrap());
            for w in waiting {
                w.wake();
            }
        }
    }
}

/// Keeps the writer out of a slot until dropped, on any thread.
pub(crate) struct Lease {
    leases: Arc<Leases>,
    slot: usize,
}

impl Lease {
    /// Takes a lease on `slot`. Only on the ring thread.
    pub fn new(leases: &Arc<Leases>, slot: usize) -> Lease {
        // no ordering needed: the ring thread itself checks the count
        leases.counts[slot].fetch_add(1, Ordering::Relaxed);
        Lease {
            leases: leases.clone(),
            slot,
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        // Release: what this thread read happens before the writer reuses the slot
        if self.leases.counts[self.slot].fetch_sub(1, Ordering::Release) == 1 {
            self.leases.wake_waiting();
        }
    }
}
