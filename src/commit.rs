//! Committed positions of named readers. They are written to the header with every flush, so a
//! reader can resume where it left off after a restart.

use std::cell::Cell;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::sync::Notify;

use crate::config::invalid;
use crate::core::RingCore;
use crate::header::{READER_NAME_LEN, ReaderSlot};
use crate::monitor::{Mirror, ReaderMirror};
use crate::ring::Inner;

/// Wakes the driver when a commit changes, so that a header-only flush persists it. Any thread
/// may commit, hence the atomics.
#[derive(Default)]
pub(crate) struct CommitWake {
    pub notify: Notify,
    /// The driver is (about to be) waiting and wants to hear about a commit. Lets commits skip
    /// the notify, which takes a lock, until the driver waits again.
    pub armed: AtomicBool,
}

pub(crate) struct CommitSlot {
    committed: Arc<AtomicU64>,
    /// The position of the reader, mirrored for `RingMonitor`.
    pos: Arc<AtomicU64>,
    /// A live `Reader` uses this name.
    active: Cell<bool>,
}

/// A commit slot claimed by a live reader.
pub(crate) struct Claim {
    pub index: usize,
    pub handle: CommitHandle,
    pub pos: Arc<AtomicU64>,
}

/// Commits the position of a named reader. Send + Clone, so a consumer on another thread can
/// commit what it has processed.
#[derive(Clone)]
pub struct CommitHandle {
    committed: Arc<AtomicU64>,
    wake: Arc<CommitWake>,
}

impl CommitHandle {
    /// Records that every record before `pos` has been processed; pass `Record::next_pos`. Never
    /// moves backwards. Persisted by the next flush, at most `flush_interval` later.
    pub fn commit(&self, pos: u64) {
        if self.committed.fetch_max(pos, Ordering::Release) < pos
            && self.wake.armed.swap(false, Ordering::AcqRel)
        {
            self.wake.notify.notify_one();
        }
    }

    /// The last committed position.
    pub fn committed(&self) -> u64 {
        self.committed.load(Ordering::Acquire)
    }
}

impl std::fmt::Debug for CommitHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitHandle")
            .field("committed", &self.committed())
            .finish()
    }
}

/// A name in the header: 1 to 32 bytes without NUL (the slot is NUL-padded).
pub(crate) fn encode_name(name: &str) -> io::Result<[u8; READER_NAME_LEN]> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > READER_NAME_LEN || bytes.contains(&0) {
        return Err(invalid("a reader name must be 1 to 32 bytes without NUL"));
    }
    let mut out = [0; READER_NAME_LEN];
    out[..bytes.len()].copy_from_slice(bytes);
    Ok(out)
}

fn decode_name(name: &[u8; READER_NAME_LEN]) -> String {
    let len = name.iter().position(|&b| b == 0).unwrap_or(READER_NAME_LEN);
    String::from_utf8_lossy(&name[..len]).into_owned()
}

/// A slot whose reader has not been created yet in this run: its position is the commit.
fn new_slot(mirror: &Mirror, slot: &ReaderSlot) -> CommitSlot {
    let committed = Arc::new(AtomicU64::new(slot.committed));
    let pos = Arc::new(AtomicU64::new(slot.committed));
    mirror.readers.lock().unwrap().push(ReaderMirror {
        name: decode_name(&slot.name),
        pos: pos.clone(),
        committed: committed.clone(),
    });
    CommitSlot {
        committed,
        pos,
        active: Cell::new(false),
    }
}

/// The slots restored from the header.
pub(crate) fn commit_slots(core: &RingCore) -> Vec<CommitSlot> {
    core.reader_slots()
        .iter()
        .map(|s| new_slot(core.mirror(), s))
        .collect()
}

impl Inner {
    /// The committed position of `name` if it has a slot.
    pub(crate) fn committed(&self, name: &[u8; READER_NAME_LEN]) -> Option<u64> {
        let index = self.slot_index(name)?;
        Some(
            self.commits.borrow()[index]
                .committed
                .load(Ordering::Acquire),
        )
    }

    /// Claims the slot of `name` for a new reader at `pos`, creating the slot if needed.
    pub(crate) fn claim_commit_slot(
        &self,
        name: &[u8; READER_NAME_LEN],
        pos: u64,
    ) -> io::Result<Claim> {
        let index = match self.slot_index(name) {
            Some(i) => i,
            None => {
                let slot = ReaderSlot {
                    name: *name,
                    committed: pos,
                };
                let i = self
                    .core
                    .add_reader_slot(slot)
                    .ok_or_else(|| invalid("too many named readers"))?;
                self.commits
                    .borrow_mut()
                    .push(new_slot(self.core.mirror(), &slot));
                i
            }
        };
        let commits = self.commits.borrow();
        let slot = &commits[index];
        if slot.active.replace(true) {
            return Err(invalid("a reader with this name already exists"));
        }
        slot.pos.store(pos, Ordering::Relaxed);
        Ok(Claim {
            index,
            handle: CommitHandle {
                committed: slot.committed.clone(),
                wake: self.commit_wake.clone(),
            },
            pos: slot.pos.clone(),
        })
    }

    pub(crate) fn release_commit_slot(&self, index: usize) {
        self.commits.borrow()[index].active.set(false);
    }

    /// Copies the commits into the next header. Returns whether any changed. A commit past the
    /// write position is meaningless and is clamped.
    pub(crate) fn refresh_commits(&self) -> bool {
        let write = self.core.write_pos();
        let mut changed = false;
        for (i, slot) in self.commits.borrow().iter().enumerate() {
            let committed = slot.committed.load(Ordering::Acquire).min(write);
            changed |= self.core.set_committed(i, committed);
        }
        changed
    }

    fn slot_index(&self, name: &[u8; READER_NAME_LEN]) -> Option<usize> {
        self.core
            .reader_slots()
            .iter()
            .position(|s| s.name == *name)
    }
}
