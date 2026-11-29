//! Records shared with other threads without copying.

use std::fmt;

use crossbeam_queue::ArrayQueue;

use crate::frame::{Frame, decode, frame_len};
use crate::lease::Lease;
use crate::loom::sync::Arc;
use crate::memory::RingMemory;
use crate::ring::Record;

/// Consecutive records of one segment, shared without copying. Send + Sync, so it can be
/// processed on another thread.
///
/// Drop it as soon as the records are processed, and copy the ones to keep:
///
/// - Records in the memory window are borrowed from it. While the slice is alive, the writer
///   cannot reuse the memory of its segment, whatever the kind of the reader: **holding it for
///   long stops the writer**.
/// - Records read from disk do not stop the writer. But even a small slice keeps a buffer of a
///   whole segment, and `Config::cold_max_inflight` does not limit how many are kept.
///
/// It stays valid after the ring is closed.
pub struct SharedSlice {
    backing: Backing,
    /// Offset of `start` in the backing memory.
    off: usize,
    start: u64,
    end: u64,
}

enum Backing {
    Hot { mem: Arc<RingMemory>, _lease: Lease },
    Cold(Arc<ColdChunk>),
}

impl SharedSlice {
    /// # Safety
    /// `[start, end)` is at `off` in `mem`, lies within the segment leased by `lease`, and
    /// consists of whole record frames that are already written.
    pub(crate) unsafe fn hot(
        mem: Arc<RingMemory>,
        off: usize,
        start: u64,
        end: u64,
        lease: Lease,
    ) -> Self {
        SharedSlice {
            backing: Backing::Hot { mem, _lease: lease },
            off,
            start,
            end,
        }
    }

    /// `[start, end)` consists of whole record frames of the chunk.
    pub(crate) fn cold(chunk: Arc<ColdChunk>, start: u64, end: u64) -> Self {
        SharedSlice {
            off: (start - chunk.seg) as usize,
            backing: Backing::Cold(chunk),
            start,
            end,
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
        let len = (self.end - self.start) as usize;
        match &self.backing {
            // SAFETY: the frames were written before the slice was made. The writer writes only
            // at or after its position, which is past them, until it reuses the slot. It does
            // that only after the lease is returned, which is after this borrow ends.
            Backing::Hot { mem, .. } => unsafe { mem.slice(self.off, len) },
            Backing::Cold(chunk) => &chunk.bytes()[self.off..][..len],
        }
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

/// Segment-sized buffers for reading from disk, reused. Any thread may return one.
pub(crate) struct BufPool {
    free: ArrayQueue<Box<[u8]>>,
    buf_len: usize,
}

impl BufPool {
    /// Keeps at most `max_free` unused buffers.
    pub fn new(buf_len: usize, max_free: usize) -> BufPool {
        BufPool {
            free: ArrayQueue::new(max_free),
            buf_len,
        }
    }

    /// The contents are arbitrary.
    pub fn take(&self) -> Box<[u8]> {
        // TODO: allocate the buffers aligned to the block size once reads use O_DIRECT, which
        // requires it. Buffered reads do not care.
        self.free
            .pop()
            .unwrap_or_else(|| vec![0; self.buf_len].into_boxed_slice())
    }

    #[cfg(test)]
    pub fn free(&self) -> usize {
        self.free.len()
    }
}

/// A segment read from disk. Its buffer returns to the pool with the last reference, which can be
/// on another thread.
pub(crate) struct ColdChunk {
    /// The start of the segment.
    pub seg: u64,
    /// Empty only while being dropped.
    buf: Box<[u8]>,
    pool: Arc<BufPool>,
}

impl ColdChunk {
    pub fn new(seg: u64, buf: Box<[u8]>, pool: &Arc<BufPool>) -> ColdChunk {
        ColdChunk {
            seg,
            buf,
            pool: pool.clone(),
        }
    }

    pub fn bytes(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for ColdChunk {
    fn drop(&mut self) {
        // if the pool is full, the buffer is freed
        let _ = self.pool.free.push(std::mem::take(&mut self.buf));
    }
}
