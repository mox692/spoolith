//! RingCore: the ring state. Owned solely by the ring thread (`Cell`, !Send), and position updates
//! use neither locks nor atomic RMW.

use std::cell::{Cell, RefCell};
use std::io;
use std::rc::{Rc, Weak};

use crate::config::{ChecksumMode, Config, invalid};
use crate::frame::{CorruptFrame, FRAME_HDR, Frame, decode, frame_len, record_crc};
use crate::header::{
    FLAG_CHECKSUM_PER_RECORD, FLAG_CLEAN_SHUTDOWN, Header, MAX_READERS, ReaderSlot,
};
use crate::io::{FlushJob, Storage};
use crate::lease::{Lease, Leases};
use crate::loom::sync::Arc;
use crate::loom::sync::atomic::{AtomicU64, Ordering};
use crate::memory::RingMemory;
use crate::monitor::Mirror;
use crate::pos::Geometry;
use crate::recovery::{self, Recovered};
use crate::shared::SharedSlice;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AppendError {
    Stall(Stall),
    /// The frame does not fit in a segment (payload is at most S - 8).
    TooLarge,
    /// Appends are blocked (`set_appends_blocked`).
    Blocked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stall {
    /// The runway, the limit on unpersisted data, is full. Wait for a flush to complete.
    Durability,
    /// Moving to the next segment would move `tail` past a blocking reader: its next flush would
    /// overwrite records the reader has not read, on disk. Wait for the reader to reach
    /// `reader_stall_at`. A reader behind the memory window only reads from disk; it does not
    /// stop the writer.
    Reader,
    /// The memory of the next segment is leased to a `SharedSlice`. Wait for it to be dropped.
    Lease,
}

impl From<Stall> for AppendError {
    fn from(s: Stall) -> Self {
        AppendError::Stall(s)
    }
}

/// The result of a hot read.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HotRead<R> {
    Record {
        next: u64,
        out: R,
    },
    /// Segment-end marker. `next` is the start of the next segment.
    SegmentEnd {
        next: u64,
    },
}

/// What recovery found when the ring was opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryInfo {
    /// Number of bytes lost because the range_crc of the last flush did not match and recovery
    /// rolled back to the previous head (the header reached the disk but the data did not).
    pub lost_bytes: u64,
    /// The previous run ended with a clean shutdown (everything was durable).
    pub clean_shutdown: bool,
}

#[derive(Clone, Copy)]
struct Inflight {
    end: u64,
    tail: u64,
    /// This is the header-only flush that sets CLEAN_SHUTDOWN.
    clean: bool,
}

pub(crate) struct RingCore {
    geo: Geometry,
    mem: Arc<RingMemory>,
    checksum: bool,
    max_flush_bytes: u64,
    instance_id: [u8; 16],
    /// Flags written to the header (does not include CLEAN_SHUTDOWN).
    flags: u32,
    recovery_info: RecoveryInfo,

    /// The next position to write.
    write: Cell<u64>,
    /// The end of the segment the writer is in. `write == seg_end` means "this segment
    /// is used up, but we have not yet entered the next segment"; the next append takes
    /// the slow path.
    seg_end: Cell<u64>,
    /// Upper bound the fast path may write to: `min(seg_end, durable + R*S)`.
    limit: Cell<u64>,
    /// The position synced so far (= the head of the on-disk header).
    durable: Cell<u64>,
    /// The range lent out to the I/O backend. At most one at a time.
    inflight: Cell<Option<Inflight>>,
    /// The oldest readable position.
    tail: Cell<u64>,
    tail_floor: u64,
    /// The lower bound of the memory window.
    mem_low: Cell<u64>,
    mem_valid_low: u64,
    /// The tail of the header that most recently became durable.
    disk_tail: Cell<u64>,
    next_seq: Cell<u64>,
    /// The header must be written even if there is no data.
    header_dirty: Cell<bool>,
    /// Perform one header-only flush before writing data: after a restart with a larger R, or
    /// after recovery dropped the last flush.
    header_only_first: Cell<bool>,
    readers: RefCell<Vec<ReaderSlot>>,
    flush_failures: Cell<u32>,
    appends_blocked: Cell<bool>,
    /// Once everything is durable, write a header-only flush with CLEAN_SHUTDOWN.
    clean_requested: Cell<bool>,
    clean_written: Cell<bool>,
    /// Positions of the blocking readers. A reader unregisters by dropping its `Rc`.
    blocking_readers: RefCell<Vec<Weak<Cell<u64>>>>,
    /// The commits that the writer must not move `tail` past, by reader slot.
    retained: RefCell<Vec<(usize, Arc<AtomicU64>)>>,
    /// A slot was changed to retain records, or not to, since `take_retain_changed`.
    retain_changed: Cell<bool>,
    /// Set while the writer is stalled on a blocking reader or a retained commit: the position
    /// they must reach.
    reader_stall_at: Cell<Option<u64>>,
    leases: Arc<Leases>,
    /// Set while the writer is stalled on a lease: the start of the segment it wants to enter.
    lease_stall_at: Cell<Option<u64>>,
    /// The positions above, for other threads.
    mirror: Arc<Mirror>,
}

impl RingCore {
    /// Recover by reading the header. storage must already be created with an initial header written.
    pub fn open<S: Storage>(storage: &mut S, cfg: &Config) -> io::Result<RingCore> {
        let geo = cfg.geometry()?;
        let mem = Arc::new(RingMemory::new(geo.mem_len() as usize));
        // SAFETY: mem was just created and has not been shared with any other thread.
        let rec = unsafe { recovery::recover(storage, cfg, &geo, &mem)? };
        let recovered_tail = rec.tail;
        let core = RingCore::from_recovered(cfg, geo, mem, rec);
        // A larger R leaves less history, which can move tail past records that must be kept.
        // Nothing is overwritten yet. A commit that was already behind tail is no reason to
        // refuse: its records are lost, and its reader will get an error.
        let kept = recovered_tail..core.tail();
        let readers = core.readers.borrow();
        if readers
            .iter()
            .any(|r| r.retain && kept.contains(&r.committed))
        {
            return Err(invalid(
                "runway_segments is too large to keep the records retained for a reader",
            ));
        }
        drop(readers);
        Ok(core)
    }

    fn from_recovered(
        cfg: &Config,
        geo: Geometry,
        mem: Arc<RingMemory>,
        rec: Recovered,
    ) -> RingCore {
        let Recovered {
            header,
            head,
            tail: tail_floor,
            mem_valid_low,
            lost_bytes,
        } = rec;
        // If head is on a segment boundary, the writer starts having used up the previous segment.
        let seg_end = if head == geo.seg_start(head) {
            head
        } else {
            geo.seg_end(head)
        };
        let cur_seg = seg_end.saturating_sub(geo.seg_size());
        let tail = geo.tail(tail_floor, cur_seg);
        let readers = header
            .readers
            .iter()
            .map(|r| ReaderSlot {
                name: r.name,
                // not raised to tail: a commit older than tail tells that records may be lost
                committed: r.committed.min(head),
                retain: r.retain,
            })
            .collect();
        let core = RingCore {
            geo,
            mem,
            checksum: cfg.checksum == ChecksumMode::PerRecord,
            max_flush_bytes: cfg.max_flush_bytes,
            instance_id: header.instance_id,
            flags: header.flags & FLAG_CHECKSUM_PER_RECORD,
            recovery_info: RecoveryInfo {
                lost_bytes,
                clean_shutdown: header.flags & FLAG_CLEAN_SHUTDOWN != 0,
            },
            write: Cell::new(head),
            seg_end: Cell::new(seg_end),
            limit: Cell::new(0),
            durable: Cell::new(head),
            inflight: Cell::new(None),
            tail: Cell::new(tail),
            tail_floor,
            mem_low: Cell::new(geo.mem_low(mem_valid_low, cur_seg)),
            mem_valid_low,
            disk_tail: Cell::new(tail_floor),
            next_seq: Cell::new(header.seq + 1),
            header_dirty: Cell::new(false),
            // After dropping the last flush, its header is still the newest on disk. New data in
            // its range could, torn by a crash, put back exactly its old content: the header would
            // then pass its range_crc and bring back records that were dropped. So a newer header
            // goes to disk before any data does.
            header_only_first: Cell::new(
                u64::from(header.runway_segments) < geo.runway_segs() || lost_bytes > 0,
            ),
            readers: RefCell::new(readers),
            flush_failures: Cell::new(0),
            appends_blocked: Cell::new(false),
            clean_requested: Cell::new(false),
            clean_written: Cell::new(false),
            blocking_readers: RefCell::new(Vec::new()),
            retained: RefCell::default(),
            retain_changed: Cell::new(false),
            reader_stall_at: Cell::new(None),
            leases: Arc::new(Leases::new(geo.mem_segs() as usize)),
            lease_stall_at: Cell::new(None),
            mirror: Arc::default(),
        };
        core.publish_positions();
        core.recompute_limit();
        core
    }

    /// Append one record and return its position. Per-record work is just one comparison + an 8B header + memcpy.
    #[inline]
    pub fn try_append(&self, payload: &[u8]) -> Result<u64, AppendError> {
        let need = frame_len(payload.len());
        if self.write.get() + need > self.limit.get() {
            self.slow_path(need)?;
        }
        let pos = self.write.get();
        let crc = if self.checksum {
            record_crc(pos, payload)
        } else {
            0
        };
        // SAFETY: [pos, pos + need) lies within the writer's segment at or after write, and is
        // referenced by neither the I/O backend (which reads only [durable, inflight_end)) nor any
        // reader. The slot had no leases when the writer entered the segment, and a SharedSlice
        // made since then ends at or before write.
        unsafe { self.mem.write_frame(self.geo.mem_off(pos), crc, payload) };
        self.write.set(pos + need);
        self.mirror.write.store(pos + need, Ordering::Relaxed);
        Ok(pos)
    }

    /// Called at most a few times per segment.
    #[cold]
    fn slow_path(&self, need: u64) -> Result<(), AppendError> {
        if self.appends_blocked.get() {
            return Err(AppendError::Blocked);
        }
        if need > self.geo.seg_size() {
            return Err(AppendError::TooLarge);
        }
        self.reader_stall_at.set(None);
        self.lease_stall_at.set(None);
        self.recompute_limit();
        let w = self.write.get();
        if w + need <= self.limit.get() {
            return Ok(());
        }
        let seg_end = self.seg_end.get();
        if w + need <= seg_end {
            // It fits in the current segment, but the runway is insufficient.
            return Err(Stall::Durability.into());
        }
        // Check whether we can enter the next segment before moving. The runway is judged at the
        // post-move position, because the move alone must not exceed it.
        let budget = self.durable.get() + self.geo.runway_bytes();
        if seg_end > budget {
            return Err(Stall::Durability.into());
        }
        let tail = self.geo.tail(self.tail_floor, seg_end);
        if tail > self.min_blocking_pos() {
            self.reader_stall_at.set(Some(tail));
            return Err(Stall::Reader.into());
        }
        if !self.leases.is_free(self.geo.mem_slot(seg_end)) {
            self.lease_stall_at.set(Some(seg_end));
            return Err(Stall::Lease.into());
        }
        let mem_low = self.geo.mem_low(self.mem_valid_low, seg_end);
        if w < seg_end {
            // SAFETY: [w, w + 8) is at or after write and within the current segment (by alignment the remainder is 0 or >= 8).
            unsafe { self.mem.write_end_marker(self.geo.mem_off(w)) };
        }
        self.write.set(seg_end);
        self.mirror.write.store(seg_end, Ordering::Relaxed);
        self.seg_end.set(seg_end + self.geo.seg_size());
        self.tail.set(tail);
        self.mem_low.set(mem_low);
        self.mirror.tail.store(self.tail.get(), Ordering::Relaxed);
        self.mirror.mem_low.store(mem_low, Ordering::Relaxed);
        self.recompute_limit();
        if seg_end + need > budget {
            // We moved but the record still does not fit (happens with R = 1). Stalling without
            // moving would get stuck: when write == durable there is nothing to flush, so no progress.
            // Flushing up through the end marker makes `durable = seg_end`, and then it fits.
            return Err(Stall::Durability.into());
        }
        Ok(())
    }

    /// The writer must not move `tail` past this.
    fn min_blocking_pos(&self) -> u64 {
        let retained = self.retained.borrow();
        let commits = retained.iter().map(|(_, c)| c.load(Ordering::Acquire));
        let mut min = commits.min().unwrap_or(u64::MAX);
        self.blocking_readers
            .borrow_mut()
            .retain(|r| match r.upgrade() {
                Some(pos) => {
                    min = min.min(pos.get());
                    true
                }
                None => false,
            });
        min
    }

    /// Registers a blocking reader at `pos`, which must be at or after `tail`.
    pub fn register_blocking_reader(&self, pos: &Rc<Cell<u64>>) {
        debug_assert!(pos.get() >= self.tail.get());
        self.blocking_readers.borrow_mut().push(Rc::downgrade(pos));
    }

    /// While the writer is stalled on a blocking reader: the position it is waiting for.
    pub fn reader_stall_at(&self) -> Option<u64> {
        self.reader_stall_at.get()
    }

    /// The writer is stalled on a blocking reader or a retained commit, but need not be any more.
    pub fn reader_stall_ended(&self) -> bool {
        let at = self.reader_stall_at.get();
        at.is_some_and(|at| self.min_blocking_pos() >= at)
    }

    /// `reader_stall_at` may have been reached, or no longer matter; the writer may retry.
    pub fn clear_reader_stall(&self) {
        self.reader_stall_at.set(None);
    }

    pub fn leases(&self) -> &Leases {
        &self.leases
    }

    /// While the writer is stalled on a lease: the start of the segment it wants to enter.
    pub fn lease_stall_at(&self) -> Option<u64> {
        self.lease_stall_at.get()
    }

    /// The writer still cannot enter the segment at `seg_start` because of a lease.
    pub fn is_lease_stalled(&self, seg_start: u64) -> bool {
        // once the writer is in the segment, leases on the slot are on its new records
        self.seg_end.get() == seg_start && !self.leases.is_free(self.geo.mem_slot(seg_start))
    }

    fn publish_positions(&self) {
        let m = &self.mirror;
        m.write.store(self.write.get(), Ordering::Relaxed);
        m.durable.store(self.durable.get(), Ordering::Relaxed);
        m.tail.store(self.tail.get(), Ordering::Relaxed);
        m.mem_low.store(self.mem_low.get(), Ordering::Relaxed);
    }

    pub fn mirror(&self) -> &Arc<Mirror> {
        &self.mirror
    }

    fn recompute_limit(&self) {
        self.limit.set(if self.appends_blocked.get() {
            0
        } else {
            self.seg_end
                .get()
                .min(self.durable.get() + self.geo.runway_bytes())
        });
    }

    /// While blocked, `try_append` fails with `AppendError::Blocked`. The fast path is unchanged:
    /// `limit` is pinned to 0, so every append takes the slow path, which checks the flag.
    pub fn set_appends_blocked(&self, blocked: bool) {
        self.appends_blocked.set(blocked);
        self.recompute_limit();
    }

    /// Once everything up to `write` is durable, the next flush is header-only and sets
    /// CLEAN_SHUTDOWN. Appends must be blocked first, so that nothing follows the flag.
    pub fn request_clean_shutdown(&self) {
        debug_assert!(self.appends_blocked.get());
        self.clean_requested.set(true);
    }

    pub fn clean_requested(&self) -> bool {
        self.clean_requested.get()
    }

    /// The CLEAN_SHUTDOWN header is durable.
    pub fn clean_shutdown_written(&self) -> bool {
        self.clean_written.get()
    }

    /// Build a FlushJob that lends out `[durable, end)`. None if a flush is in flight or there is nothing to write.
    pub fn prepare_flush(&self) -> Option<FlushJob> {
        if self.inflight.get().is_some() {
            return None;
        }
        let start = self.durable.get();
        // We cut at write or at a segment boundary, so either way it is a record boundary.
        let end = if self.header_only_first.get() {
            start
        } else {
            self.write
                .get()
                .min(self.geo.seg_start(start) + self.max_flush_bytes)
        };
        // Set the flag only on a header-only flush after all data is durable. Data and header share
        // one sync, so a crash could otherwise leave the flag on disk without the data.
        let clean = self.clean_requested.get()
            && !self.header_only_first.get()
            && start == self.write.get();
        if end == start
            && !self.header_dirty.get()
            && !self.header_only_first.get()
            && !(clean && !self.clean_written.get())
        {
            return None;
        }
        // Determine tail from the segment containing the byte just before end. It is at most the writer's tail.
        let tail = self
            .geo
            .tail(self.disk_tail.get(), self.geo.last_seg_start(end));
        let header = Header {
            instance_id: self.instance_id,
            seq: self.next_seq.get(),
            segment_size: self.geo.seg_size() as u32,
            disk_segments: self.geo.disk_segs() as u32,
            runway_segments: self.geo.runway_segs() as u32,
            flags: self.flags | if clean { FLAG_CLEAN_SHUTDOWN } else { 0 },
            head: end,
            prev_head: start,
            tail,
            range_crc: 0,
            readers: self.readers.borrow().clone(),
        };
        self.inflight.set(Some(Inflight { end, tail, clean }));
        self.header_dirty.set(false);
        Some(FlushJob {
            pieces: self.geo.pieces(start, end),
            header,
        })
    }

    /// Apply a completion notification from the I/O backend. On failure, do not advance durable;
    /// rewrite on the next flush.
    pub fn complete_flush(&self, res: io::Result<u64>) -> io::Result<u64> {
        let inflight = self
            .inflight
            .take()
            .expect("complete_flush without a flush in flight");
        match res {
            Ok(head) => {
                assert_eq!(
                    head, inflight.end,
                    "flush completed with an unexpected head"
                );
                self.durable.set(head);
                self.mirror.durable.store(head, Ordering::Relaxed);
                self.disk_tail.set(inflight.tail);
                self.next_seq.set(self.next_seq.get() + 1);
                self.header_only_first.set(false);
                self.clean_written.set(inflight.clean);
                self.flush_failures.set(0);
                self.recompute_limit();
                Ok(head)
            }
            Err(e) => {
                self.header_dirty.set(true);
                self.flush_failures.set(self.flush_failures.get() + 1);
                Err(e)
            }
        }
    }

    /// Read the frame at `pos` (`mem_low <= pos < write`, a record boundary) from memory.
    /// `f` receives a borrow of the payload. Do not append inside `f`.
    pub fn read_hot<R>(
        &self,
        pos: u64,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<HotRead<R>, CorruptFrame> {
        let write = self.write.get();
        assert!(
            self.mem_low.get() <= pos && pos < write,
            "pos {pos} is outside the hot range"
        );
        let seg_end = self.geo.seg_end(pos);
        let len = (seg_end.min(write) - pos) as usize;
        // SAFETY: [pos, min(seg_end, write)) is already written, and a slot is reused only
        // when the writer moves segments (which does not happen inside f).
        let buf = unsafe { self.mem.slice(self.geo.mem_off(pos), len) };
        Ok(match self.decode_at(pos, buf)? {
            None => HotRead::SegmentEnd { next: seg_end },
            Some(payload) => HotRead::Record {
                next: pos + frame_len(payload.len()),
                out: f(payload),
            },
        })
    }

    /// No record is left from `pos` (a record boundary) on: at most the padding of its segment is.
    /// False if its segment is not in memory. Any `pos` is safe to pass.
    pub fn nothing_after(&self, pos: u64) -> bool {
        let write = self.write.get();
        pos >= write
            || pos >= self.mem_low.get()
                && pos.is_multiple_of(FRAME_HDR)
                && self.geo.seg_end(pos) == write
                && matches!(self.read_hot(pos, |_| ()), Ok(HotRead::SegmentEnd { .. }))
    }

    /// Shares records from `pos` (`mem_low <= pos < end <= write`, a record boundary) that are in
    /// its segment and before `end` (a record boundary), as in `record_run`. Returns None for a
    /// segment-end marker.
    pub fn share_hot(
        &self,
        pos: u64,
        end: u64,
        max_bytes: usize,
    ) -> Result<Option<SharedSlice>, CorruptFrame> {
        assert!(
            self.mem_low.get() <= pos && pos < end && end <= self.write.get(),
            "[{pos}, {end}) is outside the hot range"
        );
        let off = self.geo.mem_off(pos);
        let len = (end.min(self.geo.seg_end(pos)) - pos) as usize;
        // SAFETY: the range is already written, and its slot is not reused while this borrows it:
        // only an append on this thread does that.
        let run = self.record_run(pos, unsafe { self.mem.slice(off, len) }, max_bytes)?;
        if run == pos {
            return Ok(None);
        }
        let lease = Lease::new(&self.leases, self.geo.mem_slot(pos));
        // SAFETY: [pos, run) was just read as whole record frames of the leased segment, all
        // before write.
        let slice = unsafe { SharedSlice::hot(self.mem.clone(), off, pos, run, lease) };
        Ok(Some(slice))
    }

    /// The end of the records from `pos` until their payloads add up to at least `max_bytes` (at
    /// least one record). Stops at a segment-end marker (right away if it is at `pos`), at the
    /// end of `buf`, or before a corrupt frame that is not the first. `buf` holds the bytes from
    /// `pos` to a record boundary or the end of its segment.
    pub fn record_run(&self, pos: u64, buf: &[u8], max_bytes: usize) -> Result<u64, CorruptFrame> {
        let end = pos + buf.len() as u64;
        let (mut next, mut bytes) = (pos, 0);
        while next < end && (next == pos || bytes < max_bytes) {
            match self.decode_at(next, &buf[(next - pos) as usize..]) {
                Ok(Some(payload)) => {
                    bytes += payload.len();
                    next += frame_len(payload.len());
                }
                Ok(None) => break,
                Err(e) if next == pos => return Err(e),
                // reading on from there reports it
                Err(_) => break,
            }
        }
        Ok(next)
    }

    /// Decodes the frame at `pos`; `buf` holds the bytes from `pos` to the end of its segment.
    /// Returns the payload, or None for a segment-end marker.
    pub fn decode_at<'b>(&self, pos: u64, buf: &'b [u8]) -> Result<Option<&'b [u8]>, CorruptFrame> {
        match decode(buf)? {
            Frame::End => Ok(None),
            Frame::Record { payload, crc } => {
                if self.checksum && crc != record_crc(pos, payload) {
                    return Err(CorruptFrame);
                }
                Ok(Some(payload))
            }
        }
    }

    pub fn geometry(&self) -> &Geometry {
        &self.geo
    }

    pub fn memory(&self) -> &Arc<RingMemory> {
        &self.mem
    }

    pub fn write_pos(&self) -> u64 {
        self.write.get()
    }

    pub fn durable(&self) -> u64 {
        self.durable.get()
    }

    pub fn tail(&self) -> u64 {
        self.tail.get()
    }

    /// The start of the segment the writer is in. With `write` on a segment boundary, that is
    /// the previous segment until the writer moves on.
    pub fn writer_seg(&self) -> u64 {
        self.seg_end.get().saturating_sub(self.geo.seg_size())
    }

    /// `tail` once the writer has moved on by `segments`.
    pub fn tail_after(&self, segments: u64) -> u64 {
        let seg_start = self.writer_seg() + segments * self.geo.seg_size();
        self.geo.tail(self.tail_floor, seg_start)
    }

    pub fn mem_low(&self) -> u64 {
        self.mem_low.get()
    }

    #[cfg(test)]
    pub fn flush_in_flight(&self) -> bool {
        self.inflight.get().is_some()
    }

    pub fn flush_failures(&self) -> u32 {
        self.flush_failures.get()
    }

    pub fn recovery_info(&self) -> RecoveryInfo {
        self.recovery_info
    }

    /// The committed positions of the named readers, in header order.
    pub fn reader_slots(&self) -> Vec<ReaderSlot> {
        self.readers.borrow().clone()
    }

    /// Adds a named reader and returns its index, or None if the header has no room.
    pub fn add_reader_slot(&self, slot: ReaderSlot) -> Option<usize> {
        let mut readers = self.readers.borrow_mut();
        if readers.len() == MAX_READERS {
            return None;
        }
        readers.push(slot);
        self.header_dirty.set(true);
        Some(readers.len() - 1)
    }

    /// Sets the committed position written to the next header. Returns whether it changed.
    pub fn set_committed(&self, index: usize, committed: u64) -> bool {
        let slot = &mut self.readers.borrow_mut()[index];
        if slot.committed == committed {
            return false;
        }
        slot.committed = committed;
        self.header_dirty.set(true);
        true
    }

    /// Keeps the records after `commit`, the commit of slot `index`, or no longer (None).
    pub fn set_retained(&self, index: usize, commit: Option<Arc<AtomicU64>>) {
        let retain = commit.is_some();
        let mut retained = self.retained.borrow_mut();
        retained.retain(|(i, _)| *i != index);
        retained.extend(commit.map(|c| (index, c)));
        let slot = &mut self.readers.borrow_mut()[index];
        if slot.retain != retain {
            slot.retain = retain;
            self.header_dirty.set(true);
            self.retain_changed.set(true);
        }
    }

    pub fn take_retain_changed(&self) -> bool {
        self.retain_changed.take()
    }

    /// The tail of the on-disk header (`[disk_tail, durable)` is readable on disk).
    #[cfg(test)]
    pub fn disk_tail(&self) -> u64 {
        self.disk_tail.get()
    }

    /// Check the invariants that keep lent memory and the valid data on disk from being overwritten.
    #[cfg(test)]
    pub fn check_invariants(&self) {
        let s = self.geo.seg_size();
        let (tail, mem_low, durable, write) = (
            self.tail(),
            self.mem_low(),
            self.durable(),
            self.write_pos(),
        );
        let inflight_end = self.inflight.get().map_or(durable, |i| i.end);
        assert!(
            tail <= mem_low
                && mem_low <= durable
                && durable <= inflight_end
                && inflight_end <= write,
            "positions out of order: tail={tail} mem_low={mem_low} durable={durable} inflight_end={inflight_end} write={write}"
        );
        assert!(
            write - durable <= self.geo.runway_bytes(),
            "unpersisted data exceeds the runway: write={write} durable={durable}"
        );
        let seg_end = self.seg_end.get();
        assert!(seg_end.is_multiple_of(s) && write <= seg_end && write + s >= seg_end);
        assert!(tail.is_multiple_of(s) && mem_low.is_multiple_of(s) && write.is_multiple_of(8));
        let limit = if self.appends_blocked.get() {
            0
        } else {
            seg_end.min(durable + self.geo.runway_bytes())
        };
        assert_eq!(self.limit.get(), limit);
        for r in self.blocking_readers.borrow().iter() {
            if let Some(pos) = r.upgrade() {
                assert!(
                    pos.get() >= tail,
                    "blocking reader at {} < tail={tail}",
                    pos.get()
                );
            }
        }
    }
}
