//! Local readers on the ring thread.
//!
//! Reading from disk is not implemented yet, so a reader that falls behind the memory
//! window gets `Lagged` and skips to `mem_low`, even though the data is still on disk, and a
//! blocking reader holds the writer at the memory window rather than at the disk.

use std::cell::Cell;
use std::fmt;
use std::io;
use std::rc::Rc;
use std::sync::atomic::Ordering;

use crate::commit::{Claim, CommitHandle, encode_name};
use crate::config::invalid;
use crate::frame::FRAME_HDR;
use crate::ring::{Inner, ReadError, ReadGuard, Record, Ring, Wait};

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
    /// would drop unread records from the memory window. A reader that is not read stops the
    /// writer.
    Blocking,
}

/// Where a new reader starts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StartAt {
    /// The oldest record in the memory window (`Ring::mem_low`).
    Oldest,
    /// The write position: only records appended from now on.
    #[default]
    Latest,
    /// The committed position of the named reader, which survives restarts (at-least-once
    /// delivery). `Oldest` if the name has never been used.
    Committed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReaderOptions {
    pub kind: ReaderKind,
    pub visibility: Visibility,
    pub start: StartAt,
    /// Gives the reader a committed position that is persisted in the ring file
    /// (`Reader::commit_handle`). 1 to 32 bytes without NUL; at most 64 names per ring, and one
    /// live reader per name.
    pub name: Option<String>,
}

/// A cursor over the records of a ring, used on the ring thread. !Send.
///
/// See `ReaderKind` for how it interacts with the writer. A reader does not keep the ring open,
/// and still works after the ring is closed.
pub struct Reader {
    inner: Rc<Inner>,
    /// Shared with the writer for a blocking reader.
    pos: Rc<Cell<u64>>,
    kind: ReaderKind,
    visibility: Visibility,
    /// The commit slot of a named reader.
    commit: Option<Claim>,
}

impl Ring {
    /// Creates a reader. Fails with `InvalidInput` if the name is invalid, already used by a
    /// live reader, or there are too many names, or `StartAt::Committed` is used without a name.
    ///
    /// Reading from disk is not implemented yet: a blocking reader whose committed position is
    /// older than the memory window fails with `NotFound` (a lossy one starts with `Lagged`).
    pub fn reader(&self, opts: ReaderOptions) -> io::Result<Reader> {
        let inner = &self.inner;
        let core = &inner.core;
        let name = opts.name.as_deref().map(encode_name).transpose()?;
        let pos = match opts.start {
            StartAt::Oldest => core.mem_low(),
            StartAt::Latest => core.write_pos(),
            StartAt::Committed => {
                let name = name
                    .as_ref()
                    .ok_or_else(|| invalid("StartAt::Committed needs a reader name"))?;
                inner
                    .committed(name)
                    .map_or(core.mem_low(), |c| c.min(core.write_pos()))
            }
        };
        if !pos.is_multiple_of(FRAME_HDR) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the committed position is not a record boundary",
            ));
        }
        if opts.kind == ReaderKind::Blocking && pos < core.mem_low() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "the committed position is older than the memory window",
            ));
        }
        let commit = name
            .map(|name| inner.claim_commit_slot(&name, pos))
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
            commit,
        })
    }
}

impl Reader {
    /// Reads the next record and passes it to `f`. Returns `Ok(None)` if there is nothing more
    /// to read yet. `f` must not append to the ring (it panics).
    pub fn read_with<R>(
        &mut self,
        f: impl FnOnce(Record<'_>) -> R,
    ) -> Result<Option<R>, ReadError> {
        self.check_lag()?;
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
        let end = self.end();
        let _guard = ReadGuard::new(&self.inner);
        let (mut count, mut bytes) = (0, 0);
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

    /// Waits until there may be something to read: a record, or a `Lagged` error. It can resolve
    /// with nothing to read (`read_with` then returns `Ok(None)`), for example when the writer
    /// moved to the next segment. Returns `Err(Closed)` once every record has been read and no
    /// more will come.
    pub async fn ready(&mut self) -> Result<(), ReadError> {
        let (pos, visibility) = (self.pos.get(), self.visibility);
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
    /// `Record::next_pos`, or `mem_low`. For a lossy reader, a position older than the memory
    /// window makes the next read return `Lagged`; a blocking reader rejects it with
    /// `NotInMemory`.
    pub fn seek(&mut self, pos: u64) -> Result<(), ReadError> {
        let core = &self.inner.core;
        if pos > core.write_pos() || !pos.is_multiple_of(FRAME_HDR) {
            return Err(ReadError::InvalidPosition);
        }
        if self.kind == ReaderKind::Blocking && pos < core.mem_low() {
            return Err(ReadError::NotInMemory {
                mem_low: core.mem_low(),
            });
        }
        self.set_pos(pos);
        Ok(())
    }

    fn set_pos(&self, pos: u64) {
        self.pos.set(pos);
        if let Some(c) = &self.commit {
            c.pos.store(pos, Ordering::Relaxed);
        }
        if self.kind == ReaderKind::Blocking
            && self
                .inner
                .core
                .reader_stall_at()
                .is_some_and(|at| pos >= at)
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

    fn check_lag(&mut self) -> Result<(), ReadError> {
        let mem_low = self.inner.core.mem_low();
        let pos = self.pos.get();
        if pos < mem_low {
            debug_assert_eq!(self.kind, ReaderKind::Lossy, "a blocking reader lagged");
            self.set_pos(mem_low);
            return Err(ReadError::Lagged {
                skipped_bytes: mem_low - pos,
            });
        }
        Ok(())
    }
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
