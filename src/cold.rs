//! Reading from disk for a reader behind the memory window.
//!
//! A reader at `tail <= pos < mem_low` reads whole segments from disk ("chunks") into buffers
//! of its own, and reads ahead a few of them. Only segments before `mem_low` are read: they are
//! complete and durable, and stay so until the writer overwrites their place on disk.
//!
//! The writer overwrites the disk place of segment `c` only after `tail` has passed `c`, and
//! both happen on the ring thread. So a chunk whose segment is still at or after `tail` when the
//! reader takes it was read before any overwrite was issued, and is intact. Once taken, its
//! buffer does not change, so the reader may finish it even after `tail` passes it.

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crate::frame::{FRAME_HDR, frame_len};
use tokio::sync::oneshot::error::TryRecvError;

use crate::io::ReadDone;
use crate::loom::sync::Arc;
use crate::ring::{Inner, ReadError};
use crate::shared::{ColdChunk, SharedSlice};

/// Times a failed read from disk is requested again before the reader gets `ReadError::Io`.
const COLD_READ_RETRIES: u32 = 2;

/// The next step of a reader in the cold range.
pub(crate) enum ColdRead {
    /// A record of `len` bytes (`ColdCursor::payload`).
    Record { len: usize, next: u64 },
    /// The rest of the segment is empty; continue at `next`.
    SegmentEnd { next: u64 },
    /// The chunk is not read yet (`poll_ready` waits for it).
    Pending,
    /// The writer may have overwritten the chunk: the reader lagged.
    Overwritten,
}

pub(crate) struct ColdCursor {
    inner: Rc<Inner>,
    /// Chunks requested from disk, in segment order. The first one is the segment of the
    /// reader's position.
    inflight: VecDeque<Inflight>,
    /// The segment to request next.
    next_issue: u64,
    /// The chunk being read. `SharedSlice`s can hold it too.
    current: Option<Arc<ColdChunk>>,
    /// Registered in `cold_waiters` while waiting for room under `cold_max_inflight`.
    waiting: Option<usize>,
}

struct Inflight {
    seg: u64,
    state: State,
    /// Failed reads of this chunk so far.
    retries: u32,
    _slot: InflightSlot,
}

enum State {
    Pending(ReadDone),
    Done(io::Result<Box<[u8]>>),
}

/// Counts toward `cold_max_inflight` from the request until the chunk is taken or dropped.
struct InflightSlot(Rc<Inner>);

impl InflightSlot {
    fn new(inner: &Rc<Inner>) -> Self {
        inner.cold_inflight.set(inner.cold_inflight.get() + 1);
        InflightSlot(inner.clone())
    }
}

impl Drop for InflightSlot {
    fn drop(&mut self) {
        let inner = &self.0;
        inner.cold_inflight.set(inner.cold_inflight.get() - 1);
        inner.cold_waiters.wake_all();
    }
}

impl ColdCursor {
    pub fn new(inner: &Rc<Inner>, pos: u64) -> Self {
        ColdCursor {
            inner: inner.clone(),
            inflight: VecDeque::new(),
            next_issue: inner.core.geometry().seg_start(pos),
            current: None,
            waiting: None,
        }
    }

    /// The chunk of `pos` was requested already (it may not be read yet).
    pub fn requested(&self, pos: u64) -> bool {
        let seg = self.inner.core.geometry().seg_start(pos);
        self.holds(pos) || self.inflight.front().is_some_and(|c| c.seg == seg)
    }

    /// The cursor holds the chunk of `pos`, which can be read whatever `tail` is now.
    pub fn holds(&self, pos: u64) -> bool {
        let seg = self.inner.core.geometry().seg_start(pos);
        self.current.as_ref().is_some_and(|c| c.seg == seg)
    }

    /// Reads the frame at `pos` (`pos < mem_low`, a record boundary at or after the position the
    /// cursor was created at).
    pub fn next(&mut self, pos: u64) -> Result<ColdRead, ReadError> {
        let inner = self.inner.clone();
        let core = &inner.core;
        let geo = core.geometry();
        let seg = geo.seg_start(pos);
        if !self.holds(pos) {
            // returns its buffer to the pool, for the reads requested next
            self.current = None;
            self.issue();
            if self.inflight.is_empty() {
                return if inner.can_read_disk() {
                    Ok(ColdRead::Pending)
                } else {
                    Err(ReadError::Unreachable { pos })
                };
            }
            debug_assert_eq!(self.inflight[0].seg, seg, "chunks are taken in order");
            if self.poll_front(None).is_pending() {
                return Ok(ColdRead::Pending);
            }
            if seg < core.tail() {
                return Ok(ColdRead::Overwritten);
            }
            let front = self.inflight.pop_front().expect("checked above");
            match front.state {
                State::Done(Ok(buf)) => {
                    let chunk = ColdChunk::new(seg, buf, &inner.cold_bufs);
                    self.current = Some(Arc::new(chunk));
                }
                State::Done(Err(e)) => return Err(ReadError::Io { kind: e.kind() }),
                State::Pending(_) => unreachable!("received above"),
            }
            self.issue();
        }
        let chunk = self.current.as_ref().expect("held");
        let seg_end = seg + geo.seg_size();
        let buf = &chunk.bytes()[(pos - seg) as usize..];
        match core.decode_at(pos, buf) {
            Ok(Some(data)) => Ok(ColdRead::Record {
                len: data.len(),
                next: pos + frame_len(data.len()),
            }),
            Ok(None) => Ok(ColdRead::SegmentEnd { next: seg_end }),
            Err(_) => Err(ReadError::Corrupt { pos }),
        }
    }

    /// The payload of the record at `pos` in the current chunk.
    pub fn payload(&self, pos: u64, len: usize) -> &[u8] {
        let chunk = self.current.as_ref().expect("a chunk is held");
        let off = (pos - chunk.seg + FRAME_HDR) as usize;
        &chunk.bytes()[off..off + len]
    }

    /// Shares records of the current chunk from the record at `pos`, as in
    /// `RingCore::record_run`.
    pub fn share(&self, pos: u64, max_bytes: usize) -> Result<SharedSlice, ReadError> {
        let chunk = self.current.as_ref().expect("a chunk is held");
        let buf = &chunk.bytes()[(pos - chunk.seg) as usize..];
        let end = self
            .inner
            .core
            .record_run(pos, buf, max_bytes)
            .map_err(|_| ReadError::Corrupt { pos })?;
        debug_assert!(end > pos, "not at a record");
        Ok(SharedSlice::cold(chunk.clone(), pos, end))
    }

    /// Ready once `next(pos)` would not return `Pending`. `Err(Unreachable)` once the ring is
    /// closed and the chunks read before cannot take the reader further.
    pub fn poll_ready(&mut self, pos: u64, cx: &mut Context<'_>) -> Poll<Result<(), ReadError>> {
        if self.holds(pos) {
            return Poll::Ready(Ok(()));
        }
        self.issue();
        if self.inflight.is_empty() {
            if !self.inner.can_read_disk() {
                self.stop_waiting();
                return Poll::Ready(Err(ReadError::Unreachable { pos }));
            }
            // every reader together has `cold_max_inflight` chunks in flight
            if self.waiting.is_none() {
                self.inner
                    .cold_starved
                    .set(self.inner.cold_starved.get() + 1);
            }
            self.inner
                .cold_waiters
                .register(&mut self.waiting, cx.waker());
            return Poll::Pending;
        }
        self.stop_waiting();
        self.poll_front(Some(cx)).map(Ok)
    }

    /// Ready once the first chunk in flight is read, or failed `COLD_READ_RETRIES + 1` times. A
    /// failed read is requested again at once. Without `cx`, only checks.
    fn poll_front(&mut self, mut cx: Option<&mut Context<'_>>) -> Poll<()> {
        let inner = self.inner.clone();
        let front = self.inflight.front_mut().expect("a chunk in flight");
        loop {
            let State::Pending(rx) = &mut front.state else {
                return Poll::Ready(());
            };
            let res = match cx.as_deref_mut() {
                Some(cx) => match Pin::new(rx).poll(cx) {
                    Poll::Ready(res) => res.ok(),
                    Poll::Pending => return Poll::Pending,
                },
                None => match rx.try_recv() {
                    Ok(res) => Some(res),
                    Err(TryRecvError::Empty) => return Poll::Pending,
                    Err(TryRecvError::Closed) => None,
                },
            };
            let res = res.unwrap_or_else(|| Err(io::Error::other("the read thread exited")));
            match res {
                // the read threads are gone once the ring is closed: retrying would fail again
                Err(_) if front.retries < COLD_READ_RETRIES && inner.can_read_disk() => {
                    front.retries += 1;
                    let buf = inner.cold_bufs.take();
                    let disk_off = inner.core.geometry().disk_off(front.seg);
                    front.state = State::Pending(inner.submit_cold_read(disk_off, buf));
                }
                res => front.state = State::Done(res),
            }
        }
    }

    /// Requests chunks ahead of the reader, up to `cold_readahead` for this reader and
    /// `cold_max_inflight` overall, and only segments before `mem_low`.
    ///
    /// While another reader waits for room, only a reader with nothing in flight may request:
    /// otherwise a reader taking a chunk would refill the freed room at once, and starve it.
    fn issue(&mut self) {
        let inner = &self.inner;
        let geo = inner.core.geometry();
        while self.inflight.len() < inner.cold_readahead as usize
            && inner.cold_inflight.get() < inner.cold_max_inflight
            && self.next_issue < inner.core.mem_low()
            && (self.inflight.is_empty() || inner.cold_starved.get() == 0)
            && inner.can_read_disk()
        {
            let seg = self.next_issue;
            let rx = inner.submit_cold_read(geo.disk_off(seg), inner.cold_bufs.take());
            self.inflight.push_back(Inflight {
                seg,
                state: State::Pending(rx),
                retries: 0,
                _slot: InflightSlot::new(inner),
            });
            self.next_issue += geo.seg_size();
        }
        if !self.inflight.is_empty() {
            self.stop_waiting();
        }
    }

    fn stop_waiting(&mut self) {
        if let Some(key) = self.waiting.take() {
            self.inner.cold_waiters.remove(key);
            self.inner
                .cold_starved
                .set(self.inner.cold_starved.get() - 1);
        }
    }
}

impl Drop for ColdCursor {
    fn drop(&mut self) {
        self.stop_waiting();
    }
}

impl Inner {
    /// Until the ring is closed or failed. While it is closing, readers still read from disk, so
    /// that a shutdown waiting for them lets them catch up.
    pub(crate) fn can_read_disk(&self) -> bool {
        self.cold_reads.borrow().is_some()
    }

    /// Only while `can_read_disk`.
    fn submit_cold_read(&self, disk_off: u64, buf: Box<[u8]>) -> ReadDone {
        self.cold_reads
            .borrow()
            .as_ref()
            .expect("the read threads are closed")
            .submit_read(disk_off, buf)
    }
}
