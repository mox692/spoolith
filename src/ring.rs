//! The public handle.
//!
//! `Ring::open` recovers the file and starts the I/O thread ("ring-flush"). `Ring` is !Send: it
//! lives on one thread, typically inside a tokio `LocalRuntime` (or a current_thread runtime +
//! `LocalSet`). Integrating it into the runtime is up to the user: spawn `RingDriver::run` as a
//! local task and it flushes in the background, while other local tasks append and read.
//!
//! ```text
//!  producer threads ──(any channel)──▶ ring thread: Ring + RingDriver ──FlushJob──▶ "ring-flush"
//! ```

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::sync::mpsc;

use tokio::time::Instant;

use crate::commit::{CommitSlot, CommitWake, commit_slots};
use crate::config::Config;
use crate::core::{self, HotRead, RecoveryInfo, RingCore};
use crate::frame::{FRAME_HDR, frame_len};
use crate::io::thread::{FileStorage, ReadThreads, ThreadBackend};
use crate::io::{ColdReads, IoBackend, Storage};
use crate::loom::sync::Arc;
use crate::monitor::RingMonitor;
use crate::remote::{ControlReceiver, RingHandle, Subscribe, control_channel, serve};
use crate::shared::BufPool;
#[cfg(feature = "metrics")]
use crate::stats::RingStats;
use crate::stats::Stats;

/// A handle to the ring. Cloning is cheap and all clones share one ring. !Send.
///
/// When the last handle is dropped, the ring shuts down as if `shutdown` had been called: the
/// driver flushes what is left, writes the clean-shutdown header, and exits.
pub struct Ring {
    pub(crate) inner: Rc<Inner>,
}

/// Runs the flushes of a ring. Must be polled, typically with
/// `tokio::task::spawn_local(driver.run())`; otherwise appends stall once the runway is full and
/// `flush` / `shutdown` never complete. Dropping it before the ring is closed fails the ring.
#[must_use = "the driver must be run (e.g. `tokio::task::spawn_local(driver.run())`) for flushes to happen"]
pub struct RingDriver {
    inner: Rc<Inner>,
    /// Subscribe requests from `RingHandle`s. Dropped with the driver, which makes them fail.
    control: ControlReceiver,
}

/// A record borrowed from the ring memory.
#[derive(Clone, Copy, Debug)]
pub struct Record<'a> {
    /// Position of the record.
    pub pos: u64,
    pub data: &'a [u8],
}

impl Record<'_> {
    /// Position of the next record (it may be the end of the segment; `read_hot` skips that).
    pub fn next_pos(&self) -> u64 {
        self.pos + frame_len(self.data.len())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendError {
    /// No room until a flush completes, a blocking reader moves on (or commits, with
    /// `ReaderOptions::retain_uncommitted`), or a `SharedSlice` is dropped. Only `try_append`
    /// returns this; `append` waits.
    Full,
    /// The payload is longer than `Ring::max_payload`.
    TooLarge,
    /// `shutdown` was called, or every `Ring` handle was dropped.
    Closed,
    /// Flushes kept failing (`Config::max_flush_retries`) or the driver stopped. The cause is
    /// returned by `RingDriver::run`, `flush` and `shutdown`.
    Failed,
}

impl fmt::Display for AppendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            AppendError::Full => "the runway is full until a flush completes",
            AppendError::TooLarge => "the record does not fit in a segment",
            AppendError::Closed => "the ring is closed",
            AppendError::Failed => "the ring failed",
        })
    }
}

impl std::error::Error for AppendError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadError {
    /// The position is older than the memory window (`Ring::mem_low`): `Ring::read_hot` reads
    /// only from memory, and a blocking reader cannot move there.
    NotInMemory { mem_low: u64 },
    /// The position is past the write position or not 8-byte aligned, or, for a blocking
    /// reader, older than `tail`.
    InvalidPosition,
    /// The frame at `pos` is corrupt (a bad length, or a per-record crc mismatch).
    Corrupt { pos: u64 },
    /// A `Reader` fell behind the memory window and skipped to `mem_low`.
    Lagged { skipped_bytes: u64 },
    /// The ring is closed (or failed) and a `Reader` has read every record it will ever see.
    Closed,
    /// The ring is closed (or failed) while a `Reader` is behind the memory window: the records
    /// from `pos` on are only on disk, and reading from disk has stopped. Unlike `Closed`,
    /// records were left unread.
    Unreachable { pos: u64 },
    /// Reading from disk failed.
    Io { kind: io::ErrorKind },
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReadError::NotInMemory { mem_low } => {
                write!(f, "position is older than the memory window ({mem_low})")
            }
            ReadError::InvalidPosition => f.write_str("invalid position"),
            ReadError::Corrupt { pos } => write!(f, "corrupt record at {pos}"),
            ReadError::Lagged { skipped_bytes } => {
                write!(f, "the reader lagged and skipped {skipped_bytes} bytes")
            }
            ReadError::Closed => f.write_str("the ring is closed and every record has been read"),
            ReadError::Unreachable { pos } => write!(
                f,
                "the ring is closed and the records from {pos} on can no longer be read from disk"
            ),
            ReadError::Io { kind } => write!(f, "reading from disk failed: {kind}"),
        }
    }
}

impl std::error::Error for ReadError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Open,
    /// Appends are refused; the driver flushes everything and writes the CLEAN_SHUTDOWN header.
    Closing,
    /// Everything is durable and the I/O thread has exited.
    Closed,
    Failed,
}

pub(crate) struct Inner {
    pub(crate) core: RingCore,
    /// Dropped (and the I/O thread joined) when the driver exits.
    backend: RefCell<Option<ThreadBackend>>,
    flush_interval: Duration,
    shutdown_timeout: Duration,
    /// While closing: the named readers are waited for until then.
    close_deadline: Cell<Option<Instant>>,
    flush_threshold: u64,
    max_flush_retries: u32,
    state: Cell<State>,
    /// Why the ring failed. std's `Arc`, because loom's does not implement `Error`.
    failure: RefCell<Option<std::sync::Arc<io::Error>>>,
    /// Number of `Ring` handles. The ring closes when it drops to 0.
    handles: Cell<usize>,
    /// Nesting depth of `read_hot` closures. Appends are blocked while it is > 0.
    reading: Cell<u32>,
    /// An append that moves `write` to this kicks the driver (set by the driver before it waits).
    kick_at: Cell<u64>,
    kicked: Cell<bool>,
    driver_waker: Cell<Option<Waker>>,
    /// Flush without waiting for the threshold or interval until `durable` reaches this
    /// (barriers, stalled appends).
    flush_target: Cell<u64>,
    /// Woken when a flush completes or the state changes.
    waiters: WakerList,
    /// Woken by an append or a state change.
    append_waiters: WakerList,
    /// Indexed like the reader slots of the header.
    pub(crate) commits: RefCell<Vec<CommitSlot>>,
    pub(crate) commit_wake: Arc<CommitWake>,
    control: mpsc::UnboundedSender<Subscribe>,
    /// Closed (joined) when the ring is closed or fails; the reads requested before finish first.
    pub(crate) cold_reads: RefCell<Option<Box<dyn ColdReads>>>,
    pub(crate) cold_readahead: u32,
    pub(crate) cold_guard_segments: u32,
    pub(crate) cold_max_inflight: u32,
    /// Reads from disk in flight (or completed but not yet parsed), over all readers.
    pub(crate) cold_inflight: Cell<u32>,
    /// Readers waiting for `cold_inflight` to drop below `cold_max_inflight`.
    pub(crate) cold_waiters: WakerList,
    /// Number of readers waiting in `cold_waiters`.
    pub(crate) cold_starved: Cell<u32>,
    pub(crate) cold_bufs: Arc<BufPool>,
    stats: Stats,
}

impl Ring {
    /// Opens the ring file, creating it if it does not exist, and recovers it.
    /// Starts the I/O thread. Blocks on file I/O, so call it before the ring thread starts serving
    /// (creating a large file with `Preallocate::ZeroFill` takes a while).
    pub fn open(cfg: Config) -> io::Result<(Ring, RingDriver)> {
        let geo = cfg.geometry()?;
        let storage = FileStorage::open_or_create(&cfg, &geo)?;
        Ring::with_storage(&cfg, storage)
    }

    pub(crate) fn with_storage<S: Storage>(
        cfg: &Config,
        storage: S,
    ) -> io::Result<(Ring, RingDriver)> {
        let reads = ReadThreads::spawn(&storage, cfg.io.cold_read_threads)?;
        Ring::with_backends(cfg, storage, Box::new(reads))
    }

    pub(crate) fn with_backends<S: Storage>(
        cfg: &Config,
        mut storage: S,
        cold_reads: Box<dyn ColdReads>,
    ) -> io::Result<(Ring, RingDriver)> {
        let core = RingCore::open(&mut storage, cfg)?;
        let backend = ThreadBackend::spawn(storage, core.memory().clone())?;
        let durable = core.durable();
        let commits = commit_slots(&core);
        let cold_bufs = Arc::new(BufPool::new(
            core.geometry().seg_size() as usize,
            cfg.cold_max_inflight as usize,
        ));
        let (control_tx, control) = control_channel();
        let inner = Rc::new(Inner {
            core,
            backend: RefCell::new(Some(backend)),
            flush_interval: cfg.flush_interval,
            shutdown_timeout: cfg.shutdown_timeout,
            close_deadline: Cell::new(None),
            flush_threshold: cfg.flush_threshold,
            max_flush_retries: cfg.max_flush_retries,
            state: Cell::new(State::Open),
            failure: RefCell::new(None),
            handles: Cell::new(1),
            reading: Cell::new(0),
            kick_at: Cell::new(durable + 1),
            kicked: Cell::new(false),
            driver_waker: Cell::new(None),
            flush_target: Cell::new(0),
            waiters: WakerList::default(),
            append_waiters: WakerList::default(),
            commits: RefCell::new(commits),
            control: control_tx,
            commit_wake: Arc::default(),
            cold_reads: RefCell::new(Some(cold_reads)),
            cold_readahead: cfg.cold_readahead,
            cold_guard_segments: cfg.cold_guard_segments,
            cold_max_inflight: cfg.cold_max_inflight,
            cold_inflight: Cell::new(0),
            cold_waiters: WakerList::default(),
            cold_starved: Cell::new(0),
            cold_bufs,
            stats: Stats::new(),
        });
        Ok((
            Ring {
                inner: inner.clone(),
            },
            RingDriver { inner, control },
        ))
    }

    /// Appends a record and returns its position, or `Full` if there is no room (a flush is
    /// requested if that helps). Does not wait.
    #[inline]
    pub fn try_append(&self, payload: &[u8]) -> Result<u64, AppendError> {
        let inner = &*self.inner;
        match inner.core.try_append(payload) {
            Ok(pos) => {
                if inner.core.write_pos() >= inner.kick_at.get() {
                    inner.kick();
                }
                // the first append wakes the readers; later ones see an empty list until they wait again
                if inner.append_waiters.armed.get() {
                    inner.append_waiters.wake_all();
                }
                Ok(pos)
            }
            Err(e) => Err(self.append_error(e)),
        }
    }

    #[cold]
    fn append_error(&self, e: core::AppendError) -> AppendError {
        let inner = &*self.inner;
        match e {
            core::AppendError::Stall(core::Stall::Durability) => {
                inner.request_flush(inner.core.write_pos());
                AppendError::Full
            }
            // a flush does not help; the reader wakes the writer when it reaches `reader_stall_at`
            core::AppendError::Stall(core::Stall::Reader) => AppendError::Full,
            // nor here; returning the lease wakes the appends waiting in `wait_for_lease`
            core::AppendError::Stall(core::Stall::Lease) => AppendError::Full,
            core::AppendError::TooLarge => AppendError::TooLarge,
            core::AppendError::Blocked => {
                // appending could reuse the memory the closure is borrowing
                assert!(
                    inner.reading.get() == 0,
                    "cannot append to a Ring inside a read_hot closure"
                );
                match inner.state.get() {
                    State::Failed => AppendError::Failed,
                    _ => AppendError::Closed,
                }
            }
        }
    }

    /// Appends a record and returns its position. If there is no room, waits for a flush, for the
    /// blocking readers to move on, or for `SharedSlice`s to be dropped.
    pub async fn append(&self, payload: &[u8]) -> Result<u64, AppendError> {
        let mut stalled = None;
        loop {
            match self.try_append(payload) {
                Err(AppendError::Full) => {}
                res => {
                    if let Some(t) = stalled {
                        self.inner.stats.stall_done(t);
                    }
                    return res;
                }
            }
            stalled.get_or_insert_with(|| self.inner.stats.timer());
            if let Some(seg_start) = self.inner.core.lease_stall_at() {
                self.wait_for_lease(seg_start).await;
                continue;
            }
            let durable = self.inner.core.durable();
            let on_reader = self.inner.core.reader_stall_at().is_some();
            Wait::new(self.inner.clone(), move |inner| {
                let moved = if on_reader {
                    inner.core.reader_stall_at().is_none()
                } else {
                    inner.core.durable() != durable
                };
                (moved || inner.state.get() != State::Open).then_some(())
            })
            .await;
        }
    }

    /// Waits until no lease keeps the writer out of the segment at `seg_start`, or the ring is
    /// closed.
    async fn wait_for_lease(&self, seg_start: u64) {
        let mut wait = pin!(Wait::new(self.inner.clone(), move |inner| {
            let free = !inner.core.is_lease_stalled(seg_start);
            (free || inner.state.get() != State::Open).then_some(())
        }));
        poll_fn(|cx| {
            // before `wait` checks the lease, so that its return is not missed
            self.inner.core.leases().wake_on_return(cx.waker());
            wait.as_mut().poll(cx)
        })
        .await
    }

    /// Flush barrier: resolves to the current write position once everything before it is
    /// durable. The position is taken when `flush` is called (not when the future is first
    /// polled), and the flush starts right away.
    pub fn flush(&self) -> impl Future<Output = io::Result<u64>> + 'static {
        let target = self.inner.core.write_pos();
        self.inner.request_flush(target);
        Wait::new(self.inner.clone(), move |inner| {
            if inner.core.durable() >= target {
                Some(Ok(target))
            } else if inner.state.get() == State::Failed {
                Some(Err(inner.failure()))
            } else {
                None
            }
        })
    }

    /// Refuses further appends, flushes everything, and marks the file as cleanly shut down.
    /// Resolves when the driver has finished and the I/O threads have exited.
    ///
    /// Before the final header, it waits up to `Config::shutdown_timeout` for every live named
    /// reader to commit every record (or to be dropped), and persists their commits with it, so
    /// that they do not read records again after a restart. Meanwhile readers keep reading,
    /// also from disk. Unnamed readers are not waited for. After the shutdown, readers still
    /// read the memory window, but no longer read from disk.
    pub fn shutdown(&self) -> impl Future<Output = io::Result<()>> + 'static {
        self.inner.begin_close();
        Wait::new(self.inner.clone(), |inner| match inner.state.get() {
            State::Closed => Some(Ok(())),
            State::Failed => Some(Err(inner.failure())),
            State::Open | State::Closing => None,
        })
    }

    /// Reads the record at `pos` from the memory window and passes it to `f`. `pos` must be a
    /// record boundary: a position returned by `append`, a `Record::next_pos`, or `mem_low`.
    /// Returns `Ok(None)` at the write position (nothing more to read yet).
    ///
    /// Data that is not durable yet is visible too. `f` must not append to the ring (it panics).
    pub fn read_hot<R>(
        &self,
        pos: u64,
        f: impl FnOnce(Record<'_>) -> R,
    ) -> Result<Option<R>, ReadError> {
        let core = &self.inner.core;
        let write = core.write_pos();
        if pos > write || !pos.is_multiple_of(FRAME_HDR) {
            return Err(ReadError::InvalidPosition);
        }
        if pos < core.mem_low() {
            return Err(ReadError::NotInMemory {
                mem_low: core.mem_low(),
            });
        }
        let _guard = ReadGuard::new(&self.inner);
        Ok(self.inner.read_record(pos, write, f)?.1)
    }

    /// A handle that can be sent to other threads to subscribe to the ring.
    pub fn handle(&self) -> RingHandle {
        RingHandle::new(self.inner.control.clone(), self.monitor())
    }

    /// A handle that observes the positions of this ring from other threads.
    pub fn monitor(&self) -> RingMonitor {
        RingMonitor {
            mirror: self.inner.core.mirror().clone(),
        }
    }

    /// The next record is written here.
    pub fn write_pos(&self) -> u64 {
        self.inner.core.write_pos()
    }

    /// Everything before this is on disk.
    pub fn durable_pos(&self) -> u64 {
        self.inner.core.durable()
    }

    /// Oldest position in the memory window: `[mem_low, write_pos)` can be read with `read_hot`.
    pub fn mem_low(&self) -> u64 {
        self.inner.core.mem_low()
    }

    /// Oldest valid position. Older data has been overwritten on disk.
    pub fn tail(&self) -> u64 {
        self.inner.core.tail()
    }

    /// The largest payload a record can have (segment size − 8).
    pub fn max_payload(&self) -> usize {
        (self.inner.core.geometry().seg_size() - FRAME_HDR) as usize
    }

    pub fn recovery_info(&self) -> RecoveryInfo {
        self.inner.core.recovery_info()
    }

    /// Flush and stall counters since the ring was opened. Needs the `metrics` feature.
    #[cfg(feature = "metrics")]
    pub fn stats(&self) -> RingStats {
        self.inner.stats.snapshot()
    }
}

impl Clone for Ring {
    fn clone(&self) -> Ring {
        self.inner.handles.set(self.inner.handles.get() + 1);
        Ring {
            inner: self.inner.clone(),
        }
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        let handles = self.inner.handles.get() - 1;
        self.inner.handles.set(handles);
        if handles == 0 {
            self.inner.begin_close();
        }
    }
}

impl fmt::Debug for Ring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let core = &self.inner.core;
        f.debug_struct("Ring")
            .field("state", &self.inner.state.get())
            .field("tail", &core.tail())
            .field("mem_low", &core.mem_low())
            .field("durable", &core.durable())
            .field("write", &core.write_pos())
            .finish()
    }
}

impl RingDriver {
    /// Flushes until the ring is closed (`Ok`) or fails (`Err`). Needs a tokio runtime with the
    /// time driver enabled (`LocalRuntime::new()`, or `Builder::enable_time`).
    ///
    /// Data is flushed `flush_interval` after it was appended, or right away once
    /// `flush_threshold` bytes are waiting, a `flush` barrier waits, or an append stalls.
    ///
    /// It also serves `RingHandle::subscribe`, spawning a pump task per subscription with
    /// `spawn_local`, so it must run in a `LocalRuntime` or a `LocalSet`.
    pub async fn run(mut self) -> io::Result<()> {
        let rc = self.inner.clone();
        let inner = &*rc;
        let core = &inner.core;
        let mut sleep = Box::pin(tokio::time::sleep(Duration::ZERO));
        // the oldest data waiting to be flushed must be flushed by this time
        let mut deadline: Option<Instant> = None;
        // a failed flush is retried no earlier than this
        let mut retry_at: Option<Instant> = None;
        // a changed commit must reach the disk by this time, even without data to flush
        let mut commit_deadline: Option<Instant> = None;
        let commit_wake = inner.commit_wake.clone();
        loop {
            // everything below is evaluated afresh, so earlier kicks are accounted for
            inner.kicked.set(false);
            // before the commits are read below, so that none is missed
            commit_wake.arm();
            let state = inner.state.get();
            match state {
                State::Failed => return Err(inner.failure()),
                State::Closing if core.clean_shutdown_written() => {
                    inner.finish_close();
                    return Ok(());
                }
                _ => {}
            }
            // a commit that the writer waited for may have come, from any thread
            if core.reader_stall_ended() {
                inner.release_reader_stall();
            }
            let now = Instant::now();
            // while closing, the final header waits for the named readers to commit everything
            // (or for the deadline), so that their commits are persisted with it. Checked before
            // the commits are copied into the header: commits only grow, so the header then has
            // at least what was checked
            let mut close_wait = None;
            if state == State::Closing && !core.clean_requested() {
                let close_at = inner.close_deadline.get().expect("closing");
                if inner.commits_settled() || close_at <= now {
                    core.request_clean_shutdown();
                } else {
                    close_wait = Some(close_at);
                }
            }
            if inner.refresh_commits() && commit_deadline.is_none() {
                commit_deadline = Some(after(now, inner.flush_interval));
            }
            let pending = core.write_pos() - core.durable();
            if pending == 0 {
                deadline = None;
            } else if deadline.is_none() {
                deadline = Some(after(now, inner.flush_interval));
            }
            let due = state == State::Closing && (pending > 0 || core.clean_requested())
                || inner.flush_target.get() > core.durable()
                || pending > 0
                    && (pending >= inner.flush_threshold || deadline.is_some_and(|d| d <= now))
                || commit_deadline.is_some_and(|d| d <= now);
            let backoff = retry_at.is_some_and(|t| now < t);
            if due && !backoff {
                if let Some(job) = core.prepare_flush() {
                    let start = core.durable();
                    let timer = inner.stats.timer();
                    inner.kick_at.set(u64::MAX);
                    let done = inner
                        .backend
                        .borrow()
                        .as_ref()
                        .expect("I/O backend is gone")
                        .submit_flush(job);
                    let mut done = pin!(done);
                    let res = poll_fn(|cx| {
                        // not only between flushes: a slow disk may leave no pause there
                        while let Poll::Ready(Some(req)) = self.control.poll_recv(cx) {
                            serve(&rc, req);
                        }
                        done.as_mut().poll(cx)
                    })
                    .await
                    .unwrap_or_else(|_| Err(io::Error::other("the I/O thread exited")));
                    let res = core.complete_flush(res);
                    match &res {
                        Ok(head) => inner.stats.flush_done(head - start, timer),
                        Err(_) => inner.stats.flush_failed(),
                    }
                    match res {
                        Ok(_) => {
                            retry_at = None;
                            // the header carried the commits
                            commit_deadline = None;
                            // data appended during the flush arrived after `now`
                            deadline = Some(after(now, inner.flush_interval));
                        }
                        Err(e) if core.flush_failures() > inner.max_flush_retries => {
                            inner.fail(e);
                            drop(inner.backend.take());
                            return Err(inner.failure());
                        }
                        Err(_) => retry_at = Some(after(Instant::now(), inner.flush_interval)),
                    }
                    inner.waiters.wake_all();
                    continue;
                }
                debug_assert!(state != State::Closing, "closing with nothing to flush");
            }

            // wait for a kick (an append crossing kick_at, a barrier, a stall, shutdown), a commit
            // or a timer
            let wake_at = if backoff {
                retry_at
            } else {
                [deadline, commit_deadline, close_wait]
                    .into_iter()
                    .flatten()
                    .min()
            };
            inner.kick_at.set(match (backoff, pending) {
                (true, _) => u64::MAX,
                // the first append starts the deadline
                (false, 0) => core.durable() + 1,
                (false, _) => core.durable().saturating_add(inner.flush_threshold),
            });
            if let Some(t) = wake_at {
                sleep.as_mut().reset(t);
            }
            let mut committed = pin!(commit_wake.notified());
            poll_fn(|cx| {
                if inner.kicked.get() || committed.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(());
                }
                if let Poll::Ready(Some(req)) = self.control.poll_recv(cx) {
                    serve(&rc, req);
                    return Poll::Ready(());
                }
                if wake_at.is_some() && sleep.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(());
                }
                inner.set_driver_waker(cx.waker());
                Poll::Pending
            })
            .await;
            inner.stats.driver_woke();
        }
    }
}

/// `t + d`, saturating far in the future (a huge `flush_interval` means "never on its own").
fn after(t: Instant, d: Duration) -> Instant {
    t.checked_add(d)
        .unwrap_or_else(|| t + Duration::from_secs(30 * 365 * 86400))
}

impl Drop for RingDriver {
    fn drop(&mut self) {
        let inner = &self.inner;
        inner.driver_waker.take();
        if matches!(inner.state.get(), State::Open | State::Closing) {
            inner.fail(io::Error::other("the ring driver stopped"));
        }
    }
}

impl Inner {
    /// Reads the first record in `[pos, end)` from the memory window, skipping segment-end
    /// markers, and returns the position after it. The caller holds a `ReadGuard`.
    pub(crate) fn read_record<R>(
        &self,
        mut pos: u64,
        end: u64,
        f: impl FnOnce(Record<'_>) -> R,
    ) -> Result<(u64, Option<R>), ReadError> {
        let mut f = Some(f);
        while pos < end {
            let at = pos;
            let read = self.core.read_hot(at, |data| {
                f.take().expect("read twice")(Record { pos: at, data })
            });
            match read {
                Ok(HotRead::Record { next, out }) => return Ok((next, Some(out))),
                Ok(HotRead::SegmentEnd { next }) => pos = next,
                Err(_) => return Err(ReadError::Corrupt { pos: at }),
            }
        }
        Ok((pos, None))
    }

    pub(crate) fn kick(&self) {
        self.kick_at.set(u64::MAX);
        self.kicked.set(true);
        if let Some(w) = self.driver_waker.take() {
            w.wake();
        }
    }

    fn set_driver_waker(&self, waker: &Waker) {
        let w = match self.driver_waker.take() {
            Some(w) if w.will_wake(waker) => w,
            _ => waker.clone(),
        };
        self.driver_waker.set(Some(w));
    }

    /// Asks the driver to flush everything before `target` right away.
    fn request_flush(&self, target: u64) {
        if target > self.flush_target.get().max(self.core.durable()) {
            self.flush_target.set(target);
            self.kick();
        }
    }

    fn refresh_blocked(&self) {
        self.core
            .set_appends_blocked(self.state.get() != State::Open || self.reading.get() > 0);
    }

    fn begin_close(&self) {
        if self.state.get() == State::Open {
            self.state.set(State::Closing);
            self.refresh_blocked();
            // the driver requests the CLEAN_SHUTDOWN header once the named readers are done
            self.close_deadline
                .set(Some(after(Instant::now(), self.shutdown_timeout)));
            self.kick();
            self.wake_state_change();
        }
    }

    fn finish_close(&self) {
        self.state.set(State::Closed);
        // no flush is in flight, so the I/O thread exits right away
        drop(self.backend.take());
        // the read threads finish the reads in their queue before they exit
        drop(self.cold_reads.take());
        self.wake_state_change();
    }

    fn fail(&self, err: io::Error) {
        self.failure.replace(Some(std::sync::Arc::new(err)));
        self.state.set(State::Failed);
        self.refresh_blocked();
        drop(self.cold_reads.take());
        self.wake_state_change();
    }

    /// What the writer is stalled on (a blocking reader, or a retained commit) may have reached
    /// the position it needs, or gone away.
    pub(crate) fn release_reader_stall(&self) {
        self.core.clear_reader_stall();
        self.waiters.wake_all();
    }

    fn wake_state_change(&self) {
        self.waiters.wake_all();
        self.append_waiters.wake_all();
        self.cold_waiters.wake_all();
    }

    /// Appends are accepted, so the write position may still advance.
    pub(crate) fn is_open(&self) -> bool {
        self.state.get() == State::Open
    }

    /// The durable position may still advance: the ring is open, or closing with data left to
    /// flush. Must be false before the final header, which waits for commits: a consumer may
    /// make its last one only after its reader has ended.
    pub(crate) fn may_flush(&self) -> bool {
        match self.state.get() {
            State::Open => true,
            State::Closing => self.core.durable() < self.core.write_pos(),
            State::Closed | State::Failed => false,
        }
    }

    fn failure(&self) -> io::Error {
        let err = self
            .failure
            .borrow()
            .clone()
            .expect("failed without an error");
        io::Error::new(err.kind(), err)
    }
}

/// Blocks appends while a `read_hot` closure borrows the ring memory.
pub(crate) struct ReadGuard<'a>(&'a Inner);

impl<'a> ReadGuard<'a> {
    pub(crate) fn new(inner: &'a Inner) -> Self {
        inner.reading.set(inner.reading.get() + 1);
        inner.refresh_blocked();
        ReadGuard(inner)
    }
}

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        self.0.reading.set(self.0.reading.get() - 1);
        self.0.refresh_blocked();
    }
}

/// Wakers of the tasks waiting in `Wait`. Single-threaded, so no lock.
#[derive(Default)]
pub(crate) struct WakerList {
    slots: RefCell<Vec<Option<Waker>>>,
    free: RefCell<Vec<usize>>,
    /// A waker may have been registered since the last `wake_all`. Lets the append path skip the
    /// list with one load.
    armed: Cell<bool>,
}

impl WakerList {
    pub(crate) fn register(&self, key: &mut Option<usize>, waker: &Waker) {
        let k = *key.get_or_insert_with(|| {
            self.free.borrow_mut().pop().unwrap_or_else(|| {
                let mut slots = self.slots.borrow_mut();
                slots.push(None);
                slots.len() - 1
            })
        });
        match &mut self.slots.borrow_mut()[k] {
            Some(w) if w.will_wake(waker) => {}
            slot => *slot = Some(waker.clone()),
        }
        self.armed.set(true);
    }

    pub(crate) fn remove(&self, key: usize) {
        self.slots.borrow_mut()[key] = None;
        self.free.borrow_mut().push(key);
    }

    pub(crate) fn wake_all(&self) {
        self.armed.set(false);
        // take them first: waking must not happen while the list is borrowed
        let wakers: Vec<Waker> = self
            .slots
            .borrow_mut()
            .iter_mut()
            .filter_map(Option::take)
            .collect();
        for w in wakers {
            w.wake();
        }
    }
}

/// Resolves once `ready` returns `Some`. Checked again whenever a flush completes or the state
/// changes (`Wait::new`), or whenever a record is appended or the state changes
/// (`Wait::on_append`).
pub(crate) struct Wait<F> {
    inner: Rc<Inner>,
    list: fn(&Inner) -> &WakerList,
    key: Option<usize>,
    ready: F,
}

impl<F> Wait<F> {
    pub(crate) fn new<T>(inner: Rc<Inner>, ready: F) -> Self
    where
        F: FnMut(&Inner) -> Option<T>,
    {
        Wait {
            inner,
            list: |inner| &inner.waiters,
            key: None,
            ready,
        }
    }

    pub(crate) fn on_append<T>(inner: Rc<Inner>, ready: F) -> Self
    where
        F: FnMut(&Inner) -> Option<T>,
    {
        Wait {
            inner,
            list: |inner| &inner.append_waiters,
            key: None,
            ready,
        }
    }
}

impl<T, F: FnMut(&Inner) -> Option<T> + Unpin> Future for Wait<F> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let this = self.get_mut();
        if let Some(v) = (this.ready)(&this.inner) {
            if let Some(k) = this.key.take() {
                (this.list)(&this.inner).remove(k);
            }
            return Poll::Ready(v);
        }
        (this.list)(&this.inner).register(&mut this.key, cx.waker());
        Poll::Pending
    }
}

impl<F> Drop for Wait<F> {
    fn drop(&mut self) {
        if let Some(k) = self.key.take() {
            (self.list)(&self.inner).remove(k);
        }
    }
}
