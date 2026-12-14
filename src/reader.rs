//! Local readers on the ring thread.
//!
//! A reader behind the memory window reads from disk. A lossy one gets `Lagged` once it is
//! behind `tail`; a blocking one holds the writer before `tail` passes it.

use std::cell::Cell;
use std::fmt;
use std::future::poll_fn;
use std::io;
use std::rc::Rc;

use crate::cold::{ColdCursor, ColdRead};
use crate::commit::{Claim, CommitHandle, encode_name};
use crate::config::invalid;
use crate::frame::FRAME_HDR;
use crate::loom::sync::atomic::Ordering;
use crate::ring::{Inner, ReadError, ReadGuard, Record, Ring, Wait};
use crate::shared::SharedSlice;

/// How far a reader can read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Visibility {
    /// Up to the write position. Lowest latency, but the records may be lost in a crash.
    #[default]
    Written,
    /// Up to the durable position. Every record read survives a crash.
    Durable,
}

/// What happens when the writer needs the memory a reader has not read yet.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReaderKind {
    /// The writer goes on; the next read returns `Lagged` and the reader skips ahead (like a
    /// tokio broadcast receiver).
    #[default]
    Lossy,
    /// The writer waits for the reader (queue semantics): it does not move to a segment that
    /// would move `tail` past the reader, so the reader loses nothing. This happens only when
    /// the reader is about a disk lap behind; before that, it reads from disk. A reader that is
    /// not read stops the writer.
    Blocking,
}

/// Where a lossy reader resumes after it lagged.
///
/// It loses about the same amount of records whatever the policy, as long as it reads slower
/// than the writer writes: the policy only chooses which records are skipped (small gaps often,
/// or large gaps rarely). Use a blocking reader to lose nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LagPolicy {
    /// Where `tail` will be once the writer has moved on by `slack_segments` (or
    /// `Config::cold_guard_segments` if larger), at most `mem_low`. This keeps as many old
    /// records as possible. Not at `tail` itself: the writer soon overtakes the segments there,
    /// and a reader reading them from disk would lag again before reading anything.
    ///
    /// Once the writer has lapped the disk, this is that many segments after `tail`.
    Oldest { slack_segments: u32 },
    /// At `mem_low`: the records in memory, which need no reading from disk to catch up.
    Hot,
    /// At the write position: only records written from now on.
    Latest,
}

impl Default for LagPolicy {
    fn default() -> Self {
        LagPolicy::Oldest { slack_segments: 32 }
    }
}

/// Where a new reader starts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StartAt {
    /// The oldest record the reader can read: for a lossy reader, the first one after the
    /// segments kept off by `Config::cold_guard_segments` (at most `Ring::mem_low`). For a
    /// blocking reader, `Ring::tail`.
    Oldest,
    /// The write position: only records appended from now on.
    #[default]
    Latest,
    /// The committed position of the named reader, which survives restarts (at-least-once
    /// delivery). `Oldest` if the name has never been used.
    ///
    /// `Ring::tail` can pass this position, unless `ReaderOptions::retain_uncommitted` is set:
    /// even a blocking reader holds the writer back only by what it has read, not by what it has
    /// committed. Records may then be lost: a lossy reader gets `Lagged`, and a blocking one
    /// fails to be created (see `Ring::reader`).
    Committed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReaderOptions {
    pub kind: ReaderKind,
    pub visibility: Visibility,
    pub start: StartAt,
    /// Where a lossy reader resumes after it lagged. Ignored for a blocking reader.
    pub lag_policy: LagPolicy,
    /// Gives the reader a committed position that is persisted in the ring file
    /// (`Reader::commit_handle`). 1 to 32 bytes without NUL; at most 64 names per ring, and one
    /// live reader per name.
    pub name: Option<String>,
    /// Keeps every record after the committed position, for a blocking reader with a name. The
    /// writer waits rather than overwrite them, **also while there is no reader with this name,
    /// and after a restart**. So records are never lost because they were read, or delivered by a
    /// subscription, but not committed.
    ///
    /// - **Commit well before the uncommitted records add up to a disk lap.** Otherwise the writer
    ///   waits for a commit while the consumer may be waiting for more records, forever. A
    ///   consumer that collects records should also commit after some time.
    /// - **A name that is no longer used stops the writer** after about a disk lap. To release its
    ///   records, create a reader with the name but without this option. It can be dropped at
    ///   once.
    /// - If the reader starts after the committed position (`StartAt::Oldest` or
    ///   `StartAt::Latest`), that position is committed: the records before it are not read.
    /// - `Ring::open` fails with `InvalidInput` if a larger `Config::runway_segments` would not
    ///   leave enough room for these records.
    pub retain_uncommitted: bool,
}

/// A cursor over the records of a ring, used on the ring thread. !Send.
///
/// See `ReaderKind` for how it interacts with the writer. A reader does not keep the ring open,
/// and still reads the memory window after the ring is closed; reading from disk stops then.
pub struct Reader {
    inner: Rc<Inner>,
    /// Shared with the writer for a blocking reader.
    pos: Rc<Cell<u64>>,
    kind: ReaderKind,
    visibility: Visibility,
    lag_policy: LagPolicy,
    /// The commit slot of a named reader.
    commit: Option<Claim>,
    /// While the reader is behind the memory window.
    cold: Option<ColdCursor>,
}

impl Ring {
    /// Creates a reader. Fails with `InvalidInput` if the name is invalid, already used by a
    /// live reader, or there are too many names, or `StartAt::Committed` is used without a name,
    /// or `retain_uncommitted` for a reader that is lossy or has no name.
    ///
    /// A blocking reader whose committed position is older than `tail` fails with `NotFound`,
    /// because records after that position may be lost. It keeps failing, also after a restart.
    /// To accept the loss and read what is left, use `StartAt::Oldest` with the same name;
    /// `StartAt::Committed` works again once that reader has committed.
    pub fn reader(&self, opts: ReaderOptions) -> io::Result<Reader> {
        new_reader(&self.inner, opts)
    }
}

pub(crate) fn new_reader(inner: &Rc<Inner>, opts: ReaderOptions) -> io::Result<Reader> {
    let core = &inner.core;
    let name = opts.name.as_deref().map(encode_name).transpose()?;
    if opts.retain_uncommitted && (name.is_none() || opts.kind != ReaderKind::Blocking) {
        return Err(invalid(
            "retain_uncommitted needs a blocking reader with a name",
        ));
    }
    let oldest = match opts.kind {
        ReaderKind::Lossy => guard_end(inner).min(core.mem_low()),
        // never overtaken by tail, so no guard is needed
        ReaderKind::Blocking => core.tail(),
    };
    let pos = match opts.start {
        StartAt::Oldest => oldest,
        StartAt::Latest => core.write_pos(),
        StartAt::Committed => {
            let name = name
                .as_ref()
                .ok_or_else(|| invalid("StartAt::Committed needs a reader name"))?;
            inner
                .committed(name)
                .map_or(oldest, |c| c.min(core.write_pos()))
        }
    };
    if !pos.is_multiple_of(FRAME_HDR) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the committed position is not a record boundary",
        ));
    }
    if opts.kind == ReaderKind::Blocking && pos < core.tail() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "the committed position is older than tail",
        ));
    }
    let commit = name
        .map(|name| inner.claim_commit_slot(&name, pos, opts.retain_uncommitted))
        .transpose()?;
    let pos = Rc::new(Cell::new(pos));
    if opts.kind == ReaderKind::Blocking {
        core.register_blocking_reader(&pos);
    }
    Ok(Reader {
        inner: inner.clone(),
        pos,
        kind: opts.kind,
        visibility: opts.visibility,
        lag_policy: opts.lag_policy,
        commit,
        cold: None,
    })
}

impl Reader {
    /// Reads the next record and passes it to `f`. Returns `Ok(None)` if there is nothing more
    /// to read yet, which includes waiting for the next segment to be read from disk (`ready`
    /// waits for both). `f` must not append to the ring (it panics).
    pub fn read_with<R>(
        &mut self,
        f: impl FnOnce(Record<'_>) -> R,
    ) -> Result<Option<R>, ReadError> {
        self.check_lag()?;
        let start = self.pos.get();
        while self.pos.get() < self.inner.core.mem_low() {
            match self.read_cold().map_err(|e| self.lagged_since(start, e))? {
                Cold::Record { len, next } => {
                    let out = f(self.cold_record(len));
                    self.set_pos(next);
                    return Ok(Some(out));
                }
                Cold::Moved => {}
                Cold::Pending => return Ok(None),
            }
        }
        self.cold = None;
        let end = self.end();
        let _guard = ReadGuard::new(&self.inner);
        let (pos, out) = self.inner.read_record(self.pos.get(), end, f)?;
        self.set_pos(pos);
        Ok(out)
    }

    /// Reads records until their payloads add up to at least `max_bytes` (at least one record)
    /// or there is nothing more to read, and returns the number of records read.
    ///
    /// An error after some records were read is returned by the next call.
    pub fn read_batch_with(
        &mut self,
        max_bytes: usize,
        mut f: impl FnMut(Record<'_>),
    ) -> Result<usize, ReadError> {
        self.check_lag()?;
        let start = self.pos.get();
        let (mut count, mut bytes) = (0, 0);
        while self.pos.get() < self.inner.core.mem_low() {
            if count > 0 && self.lag_target().is_some() {
                // the next call reports the skip
                return Ok(count);
            }
            match self.read_cold() {
                Ok(Cold::Record { len, next }) => {
                    bytes += len;
                    f(self.cold_record(len));
                    self.set_pos(next);
                    count += 1;
                    if bytes >= max_bytes {
                        return Ok(count);
                    }
                }
                Ok(Cold::Moved) => {}
                Ok(Cold::Pending) => return Ok(count),
                Err(e) if count == 0 => return Err(self.lagged_since(start, e)),
                Err(_) => return Ok(count),
            }
        }
        self.cold = None;
        let end = self.end();
        let _guard = ReadGuard::new(&self.inner);
        loop {
            let read = self.inner.read_record(self.pos.get(), end, |r| {
                bytes += r.data.len();
                f(r)
            });
            match read {
                Ok((pos, out)) => {
                    self.set_pos(pos);
                    if out.is_none() {
                        break;
                    }
                    count += 1;
                    if bytes >= max_bytes {
                        break;
                    }
                }
                Err(e) if count == 0 => return Err(e),
                Err(_) => break,
            }
        }
        Ok(count)
    }

    /// Shares the next records with other threads without copying them: records of one segment,
    /// until their payloads add up to at least `max_bytes` (at least one record). Returns
    /// `Ok(None)` if there is nothing more to read yet, as in `read_with`.
    ///
    /// A slice of records in memory keeps the writer from reusing that memory, even for a lossy
    /// reader: see `SharedSlice`.
    pub fn next_shared(&mut self, max_bytes: usize) -> Result<Option<SharedSlice>, ReadError> {
        self.check_lag()?;
        let start = self.pos.get();
        let inner = self.inner.clone();
        let core = &inner.core;
        while self.pos.get() < core.mem_low() {
            match self.read_cold().map_err(|e| self.lagged_since(start, e))? {
                Cold::Record { .. } => {
                    let cold = self.cold.as_ref().expect("reading from disk");
                    let slice = cold.share(self.pos.get(), max_bytes)?;
                    self.set_pos(slice.end_pos());
                    return Ok(Some(slice));
                }
                Cold::Moved => {}
                Cold::Pending => return Ok(None),
            }
        }
        self.cold = None;
        let end = self.end();
        while self.pos.get() < end {
            let pos = self.pos.get();
            match core.share_hot(pos, end, max_bytes) {
                Ok(Some(slice)) => {
                    self.set_pos(slice.end_pos());
                    return Ok(Some(slice));
                }
                Ok(None) => self.set_pos(core.geometry().seg_end(pos)),
                Err(_) => return Err(ReadError::Corrupt { pos }),
            }
        }
        Ok(None)
    }

    /// Waits until there may be something to read: a record, or a `Lagged` error. It can resolve
    /// with nothing to read (`read_with` then returns `Ok(None)`), for example when the writer
    /// moved to the next segment. Returns `Err(Closed)` once every record has been read and no
    /// more will come. Returns `Err(Unreachable)` if the ring is closed while the reader is behind
    /// the memory window, with records left on disk.
    pub async fn ready(&mut self) -> Result<(), ReadError> {
        let (pos, visibility) = (self.pos.get(), self.visibility);
        if self.lag_target().is_some() {
            // the next read returns Lagged
            return Ok(());
        }
        if self.is_cold(pos) {
            let cold = self.cold_cursor();
            return poll_fn(|cx| cold.poll_ready(pos, cx)).await;
        }
        let ready = move |inner: &Inner| {
            let core = &inner.core;
            let (end, more) = match visibility {
                Visibility::Written => (core.write_pos(), inner.is_open()),
                Visibility::Durable => (core.durable(), inner.may_flush()),
            };
            if pos < core.mem_low() || pos < end {
                Some(Ok(()))
            } else if !more {
                Some(Err(ReadError::Closed))
            } else {
                None
            }
        };
        let inner = self.inner.clone();
        match visibility {
            Visibility::Written => Wait::on_append(inner, ready).await,
            Visibility::Durable => Wait::new(inner, ready).await,
        }
    }

    /// The handle that commits this reader's position, if it has a name.
    pub fn commit_handle(&self) -> Option<CommitHandle> {
        self.commit.as_ref().map(|c| c.handle.clone())
    }

    /// The position of the next record to read.
    pub fn position(&self) -> u64 {
        self.pos.get()
    }

    /// Moves to `pos`, which must be a record boundary: a position returned by `append`, a
    /// `Record::next_pos`, `tail` or `mem_low`. For a lossy reader, a position older than `tail`
    /// makes the next read return `Lagged`; a blocking reader rejects it with `InvalidPosition`.
    pub fn seek(&mut self, pos: u64) -> Result<(), ReadError> {
        let core = &self.inner.core;
        if pos > core.write_pos() || !pos.is_multiple_of(FRAME_HDR) {
            return Err(ReadError::InvalidPosition);
        }
        if self.kind == ReaderKind::Blocking && pos < core.tail() {
            return Err(ReadError::InvalidPosition);
        }
        self.cold = None;
        self.set_pos(pos);
        Ok(())
    }

    /// The reader reads `pos` from disk.
    fn is_cold(&self, pos: u64) -> bool {
        let core = &self.inner.core;
        pos < core.mem_low()
            && (pos >= core.tail() || self.cold.as_ref().is_some_and(|c| c.holds(pos)))
    }

    fn cold_cursor(&mut self) -> &mut ColdCursor {
        let pos = self.pos.get();
        self.cold
            .get_or_insert_with(|| ColdCursor::new(&self.inner, pos))
    }

    /// One step in the cold range (`pos < mem_low`, after `check_lag`).
    fn read_cold(&mut self) -> Result<Cold, ReadError> {
        // after stepping over a segment end, the next segment may be too close to tail
        self.check_lag()?;
        let pos = self.pos.get();
        match self.cold_cursor().next(pos) {
            Err(e) => {
                // the next read retries from the position
                self.cold = None;
                Err(e)
            }
            Ok(ColdRead::Overwritten) => {
                self.cold = None;
                Err(self
                    .check_lag()
                    .expect_err("an overwritten chunk is behind tail"))
            }
            Ok(ColdRead::SegmentEnd { next }) => {
                self.set_pos(next);
                Ok(Cold::Moved)
            }
            Ok(ColdRead::Pending) => Ok(Cold::Pending),
            Ok(ColdRead::Record { len, next }) => Ok(Cold::Record { len, next }),
        }
    }

    /// `Lagged` counts from where the caller last saw the reader, before it stepped over any
    /// segment-end marker.
    fn lagged_since(&self, start: u64, e: ReadError) -> ReadError {
        match e {
            ReadError::Lagged { .. } => ReadError::Lagged {
                skipped_bytes: self.pos.get() - start,
            },
            e => e,
        }
    }

    /// The record at the position, which `read_cold` just returned.
    fn cold_record(&self, len: usize) -> Record<'_> {
        let pos = self.pos.get();
        let data = self
            .cold
            .as_ref()
            .expect("reading from disk")
            .payload(pos, len);
        Record { pos, data }
    }

    fn set_pos(&self, pos: u64) {
        let before = self.pos.replace(pos);
        if let Some(c) = &self.commit {
            c.pos.store(pos, Ordering::Relaxed);
        }
        if self.kind == ReaderKind::Blocking
            && self
                .inner
                .core
                .reader_stall_at()
                // only when it gets there: the writer may still wait for a commit while this
                // reader reads on
                .is_some_and(|at| before < at && at <= pos)
        {
            self.inner.release_reader_stall();
        }
    }

    fn end(&self) -> u64 {
        match self.visibility {
            Visibility::Written => self.inner.core.write_pos(),
            Visibility::Durable => self.inner.core.durable(),
        }
    }

    /// A lossy reader that has to skip ahead moves to the position of its `LagPolicy`.
    fn check_lag(&mut self) -> Result<(), ReadError> {
        let Some(target) = self.lag_target() else {
            return Ok(());
        };
        let pos = self.pos.get();
        self.cold = None;
        self.set_pos(target);
        Err(ReadError::Lagged {
            skipped_bytes: target - pos,
        })
    }

    /// Where the reader has to skip to, or None if it can read on. It lags when it is behind
    /// `tail` (unless it is finishing a chunk it already read), or when it would have to start
    /// reading a segment from disk that `tail` passes within `cold_guard_segments` segments.
    fn lag_target(&self) -> Option<u64> {
        let core = &self.inner.core;
        let (pos, tail, mem_low) = (self.pos.get(), core.tail(), core.mem_low());
        if self.kind == ReaderKind::Blocking {
            // tail never passes it, so it needs no guard either
            debug_assert!(pos >= tail, "a blocking reader lagged");
            return None;
        }
        let cold = self.cold.as_ref();
        let behind = pos < tail && !cold.is_some_and(|c| c.holds(pos));
        let guarded = pos < mem_low
            && pos < guard_end(&self.inner)
            && !cold.is_some_and(|c| c.requested(pos));
        if !behind && !guarded {
            return None;
        }
        // past the guard too, or the reader would lag again at once
        Some(match self.lag_policy {
            LagPolicy::Oldest { slack_segments } => {
                let slack = u64::from(slack_segments.max(self.inner.cold_guard_segments));
                core.tail_after(slack).min(mem_low)
            }
            LagPolicy::Hot => mem_low,
            LagPolicy::Latest => core.write_pos(),
        })
    }
}

/// The first position a lossy reader may read from disk. Not a fixed distance from `tail`: while
/// tail does not move yet (before the first lap), the writer is not about to overtake it.
fn guard_end(inner: &Inner) -> u64 {
    inner.core.tail_after(u64::from(inner.cold_guard_segments))
}

enum Cold {
    Record {
        len: usize,
        next: u64,
    },
    /// Moved past a segment end; read on.
    Moved,
    Pending,
}

impl fmt::Debug for Reader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reader")
            .field("pos", &self.pos.get())
            .field("kind", &self.kind)
            .field("visibility", &self.visibility)
            .finish_non_exhaustive()
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        if let Some(c) = &self.commit {
            self.inner.release_commit_slot(c.index);
        }
        // the writer may be stalled on this reader alone
        if self.kind == ReaderKind::Blocking && self.inner.core.reader_stall_at().is_some() {
            self.inner.release_reader_stall();
        }
    }
}
