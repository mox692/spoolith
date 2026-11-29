//! Records shared with other threads without copying.

use std::fmt;

use crate::frame::{Frame, decode, frame_len};
use crate::lease::Lease;
use crate::loom::sync::Arc;
use crate::memory::RingMemory;
use crate::ring::Record;

/// Consecutive records of one segment, borrowed from the ring memory. Send + Sync, so it can be
/// processed on another thread without copying.
///
/// While it is alive, the writer cannot reuse the memory of its segment, whatever the kind of
/// the reader: **holding it for long stops the writer**. Drop it as soon as the records are
/// processed, and copy the ones to keep. It stays valid after the ring is closed.
pub struct SharedSlice {
    mem: Arc<RingMemory>,
    /// Offset of `start` in `mem`.
    off: usize,
    start: u64,
    end: u64,
    _lease: Lease,
}

impl SharedSlice {
    /// # Safety
    /// `[start, end)` is at `off` in `mem`, lies within the segment leased by `lease`, and
    /// consists of whole record frames that are already written.
    pub(crate) unsafe fn new(
        mem: Arc<RingMemory>,
        off: usize,
        start: u64,
        end: u64,
        lease: Lease,
    ) -> Self {
        SharedSlice {
            mem,
            off,
            start,
            end,
            _lease: lease,
        }
    }

    /// The records, in order. There is at least one.
    pub fn records(&self) -> impl Iterator<Item = Record<'_>> {
        let bytes = self.bytes();
        let mut pos = self.start;
        std::iter::from_fn(move || {
            if pos == self.end {
                return None;
            }
            let Ok(Frame::Record { payload, .. }) = decode(&bytes[(pos - self.start) as usize..])
            else {
                unreachable!("checked when the slice was made");
            };
            let record = Record { pos, data: payload };
            pos += frame_len(payload.len());
            Some(record)
        })
    }

    /// The position of the first record.
    pub fn start_pos(&self) -> u64 {
        self.start
    }

    /// The position after the last record: commit this once the records are processed.
    pub fn end_pos(&self) -> u64 {
        self.end
    }

    fn bytes(&self) -> &[u8] {
        // SAFETY: the frames were written before the slice was made. The writer writes only at or
        // after its position, which is past them, until it reuses the slot. It does that only
        // after the lease is returned, which is after this borrow ends.
        unsafe { self.mem.slice(self.off, (self.end - self.start) as usize) }
    }
}

impl fmt::Debug for SharedSlice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedSlice")
            .field("start", &self.start)
            .field("end", &self.end)
            .finish_non_exhaustive()
    }
}
