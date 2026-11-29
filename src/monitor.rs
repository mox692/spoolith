//! Positions of the ring published for other threads (metrics, lag monitoring).
//!
//! The ring thread owns the positions in `Cell`s; it mirrors them here with Relaxed stores. They
//! are for observation only: a value may lag behind, and nothing read here makes the ring memory
//! safe to access.

use crate::loom::sync::atomic::{AtomicU64, Ordering};
use crate::loom::sync::{Arc, Mutex};

#[derive(Default)]
pub(crate) struct Mirror {
    pub write: AtomicU64,
    pub durable: AtomicU64,
    pub tail: AtomicU64,
    pub mem_low: AtomicU64,
    /// Touched only when a named reader is first created and by `RingMonitor::readers`.
    pub readers: Mutex<Vec<ReaderMirror>>,
}

pub(crate) struct ReaderMirror {
    pub name: String,
    pub pos: Arc<AtomicU64>,
    pub committed: Arc<AtomicU64>,
}

/// Observes the positions of a ring from any thread. Send + Sync + Clone.
///
/// The values are snapshots that may lag slightly behind the ring thread.
#[derive(Clone)]
pub struct RingMonitor {
    pub(crate) mirror: Arc<Mirror>,
}

/// The position of a named reader.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReaderPosition {
    pub name: String,
    /// The next record the reader reads. After a restart and until a reader with this name is
    /// created again, this is the committed position.
    pub pos: u64,
    pub committed: u64,
}

impl RingMonitor {
    pub fn write_pos(&self) -> u64 {
        self.mirror.write.load(Ordering::Relaxed)
    }

    pub fn durable_pos(&self) -> u64 {
        self.mirror.durable.load(Ordering::Relaxed)
    }

    /// The oldest readable position.
    pub fn tail(&self) -> u64 {
        self.mirror.tail.load(Ordering::Relaxed)
    }

    /// The oldest position in the memory window.
    pub fn mem_low(&self) -> u64 {
        self.mirror.mem_low.load(Ordering::Relaxed)
    }

    /// The named readers, in the order they were first created.
    pub fn readers(&self) -> Vec<ReaderPosition> {
        let readers = self.mirror.readers.lock().unwrap();
        readers
            .iter()
            .map(|r| ReaderPosition {
                name: r.name.clone(),
                pos: r.pos.load(Ordering::Relaxed),
                committed: r.committed.load(Ordering::Relaxed),
            })
            .collect()
    }
}

impl std::fmt::Debug for RingMonitor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RingMonitor")
            .field("write", &self.write_pos())
            .field("durable", &self.durable_pos())
            .field("tail", &self.tail())
            .field("mem_low", &self.mem_low())
            .finish_non_exhaustive()
    }
}
