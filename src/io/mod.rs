//! I/O backend.
//!
//! - `Storage`: positioned read / write and sync. There is a regular file (`FileStorage`) and
//!   a crash-simulating disk for tests (`sim::SimStorage`).
//! - `IoBackend`: receives a FlushJob, runs it outside the ring thread, and signals completion.

pub(crate) mod prealloc;
#[cfg(test)]
pub(crate) mod sim;
pub(crate) mod thread;

use std::io;

use tokio::sync::oneshot;

use crate::header::{Header, HeaderBuf, slot_offset};
use crate::memory::RingMemory;
use crate::pos::Pieces;

pub(crate) trait Storage: Send + 'static {
    fn write_at(&mut self, buf: &[u8], off: u64) -> io::Result<()>;
    fn read_at(&mut self, buf: &mut [u8], off: u64) -> io::Result<()>;
    /// Persists according to the configured SyncMode.
    fn sync(&mut self) -> io::Result<()>;
    /// Called after an I/O error. Linux may treat a dirty page that failed fsync as clean, so
    /// we do not trust a retry on the same fd; we reopen and rewrite.
    fn reopen(&mut self) -> io::Result<()> {
        Ok(())
    }
    /// Another handle to the same storage, for reading on another thread.
    fn read_handle(&self) -> io::Result<Self>
    where
        Self: Sized;
}

/// Reads one segment from disk into `buf`, which comes back with the result.
pub(crate) struct ReadJob {
    pub disk_off: u64,
    pub buf: Box<[u8]>,
    pub done: oneshot::Sender<io::Result<Box<[u8]>>>,
}

pub(crate) type ReadDone = oneshot::Receiver<io::Result<Box<[u8]>>>;

/// Runs reads from disk outside the ring thread, on a queue separate from flushes.
pub(crate) trait ColdReads {
    /// Does not block.
    fn submit_read(&self, disk_off: u64, buf: Box<[u8]>) -> ReadDone;
}

/// A loan of the ring-memory range `[prev_head, head)` and a snapshot of the header.
pub(crate) struct FlushJob {
    pub pieces: Pieces,
    /// The I/O backend fills in `range_crc` as it computes it while writing data.
    pub header: Header,
}

/// On completion, returns the persisted head.
pub(crate) type FlushDone = oneshot::Receiver<io::Result<u64>>;

pub(crate) trait IoBackend {
    /// Does not block.
    fn submit_flush(&self, job: FlushJob) -> FlushDone;
}

/// Runs flush jobs on one Storage. After a failed job, the next one reopens the storage first:
/// the retry must not trust the fd that reported the error.
pub(crate) struct Flusher<S> {
    pub storage: S,
    hdr_buf: Box<HeaderBuf>,
    failed: bool,
}

impl<S: Storage> Flusher<S> {
    pub fn new(storage: S) -> Self {
        Flusher {
            storage,
            hdr_buf: Box::new([0; crate::header::HEADER_SIZE]),
            failed: false,
        }
    }

    pub fn flush(&mut self, mem: &RingMemory, job: FlushJob) -> io::Result<u64> {
        let res = if self.failed {
            self.storage.reopen()
        } else {
            Ok(())
        }
        .and_then(|()| run_flush(&mut self.storage, mem, job, &mut self.hdr_buf));
        self.failed = res.is_err();
        res
    }
}

/// Write data -> write header -> sync once. A crash may persist the header without the data;
/// recovery detects that with `range_crc`.
fn run_flush<S: Storage>(
    storage: &mut S,
    mem: &RingMemory,
    mut job: FlushJob,
    hdr_buf: &mut HeaderBuf,
) -> io::Result<u64> {
    let mut crc = 0u32;
    for p in job.pieces.iter() {
        // SAFETY: [durable, inflight_end) is on loan. The writer writes only after it, and does not
        // reuse its memory before it is durable. References ring memory directly (no copy).
        let src = unsafe { mem.slice(p.mem_off, p.len) };
        storage.write_at(src, p.disk_off)?;
        crc = crc32c::crc32c_append(crc, src);
    }
    job.header.range_crc = crc;
    job.header.encode_into(hdr_buf);
    storage.write_at(hdr_buf, slot_offset(job.header.seq))?;
    storage.sync()?;
    Ok(job.header.head)
}

/// Reads the two slots in `[0x0000, 0x2000)`.
pub(crate) fn read_header_slots<S: Storage>(storage: &mut S) -> io::Result<Box<[HeaderBuf; 2]>> {
    let mut slots = Box::new([[0u8; crate::header::HEADER_SIZE]; 2]);
    storage.read_at(&mut slots[0], slot_offset(0))?;
    storage.read_at(&mut slots[1], slot_offset(1))?;
    Ok(slots)
}
