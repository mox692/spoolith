//! Remote readers: consume a ring from another thread or runtime.
//!
//! `RingHandle::subscribe` asks the ring thread (through the driver) to create a `Reader` and a
//! pump task. The pump reads batches, copies them, and sends them through a bounded channel. A
//! slow consumer fills the channel and stops the pump; a lossy reader then lags, and a blocking
//! one holds back the writer.

use std::future::poll_fn;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use tokio::sync::{mpsc, oneshot};

use crate::commit::CommitHandle;
use crate::monitor::RingMonitor;
use crate::reader::{Reader, ReaderOptions, new_reader};
use crate::ring::{Inner, ReadError, Record};

/// A handle to the ring that can be sent to other threads. Send + Clone.
///
/// It does not keep the ring open. Subscribing needs the ring's driver to run in a
/// `LocalRuntime` or a `LocalSet`, because it spawns the pump with `spawn_local`.
#[derive(Clone)]
pub struct RingHandle {
    control: mpsc::UnboundedSender<Subscribe>,
    monitor: RingMonitor,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscribeOptions {
    pub reader: ReaderOptions,
    /// A batch holds records until their payloads add up to this (at least one record).
    pub max_batch_bytes: usize,
    /// Number of events buffered between the pump and the consumer (at least 1).
    pub capacity: usize,
}

impl Default for SubscribeOptions {
    fn default() -> Self {
        SubscribeOptions {
            reader: ReaderOptions::default(),
            max_batch_bytes: 256 << 10,
            capacity: 4,
        }
    }
}

/// What a subscription receives.
#[derive(Debug)]
pub enum Event {
    Data(Batch),
    /// The reader fell behind and skipped this many bytes (lossy readers only).
    Lagged {
        skipped_bytes: u64,
    },
    /// Reading failed: a corrupt record, reading from disk failed even after retries, or the ring
    /// closed with records left that only reading from disk could deliver (`Unreachable`). The
    /// subscription ends after this; it ends without an error only once every record was
    /// delivered.
    Error(ReadError),
}

/// Records copied out of the ring.
#[derive(Debug, Default)]
pub struct Batch {
    data: Vec<u8>,
    /// (position, end offset in `data`) of each record.
    records: Vec<(u64, usize)>,
}

impl Batch {
    fn push(&mut self, r: Record<'_>) {
        self.data.extend_from_slice(r.data);
        self.records.push((r.pos, self.data.len()));
    }

    pub fn records(&self) -> impl Iterator<Item = Record<'_>> {
        let mut start = 0;
        self.records.iter().map(move |&(pos, end)| {
            let data = &self.data[start..end];
            start = end;
            Record { pos, data }
        })
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// The position after the last record: commit this once the batch is processed.
    pub fn end_pos(&self) -> u64 {
        self.records().last().map_or(0, |r| r.next_pos())
    }
}

/// A reader running on the ring thread, consumed from anywhere. Send.
///
/// Dropping it stops the pump and frees the reader name.
#[derive(Debug)]
pub struct Subscription {
    events: mpsc::Receiver<Event>,
    commit: Option<CommitHandle>,
}

impl Subscription {
    /// The next event, or `None` once the ring is closed and every record has been delivered.
    pub async fn recv(&mut self) -> Option<Event> {
        self.events.recv().await
    }

    /// Commits the position of a named reader (`Batch::end_pos`). Does nothing without a name.
    pub fn commit(&self, pos: u64) {
        if let Some(c) = &self.commit {
            c.commit(pos);
        }
    }

    /// The commit handle of a named reader.
    pub fn commit_handle(&self) -> Option<CommitHandle> {
        self.commit.clone()
    }
}

pub(crate) struct Subscribe {
    opts: SubscribeOptions,
    reply: oneshot::Sender<io::Result<Subscription>>,
}

pub(crate) type ControlReceiver = mpsc::UnboundedReceiver<Subscribe>;

pub(crate) fn control_channel() -> (mpsc::UnboundedSender<Subscribe>, ControlReceiver) {
    mpsc::unbounded_channel()
}

impl RingHandle {
    pub(crate) fn new(control: mpsc::UnboundedSender<Subscribe>, monitor: RingMonitor) -> Self {
        RingHandle { control, monitor }
    }

    /// Creates a reader on the ring thread and streams its records. Fails like `Ring::reader`,
    /// or with `NotConnected` once the driver has stopped.
    pub async fn subscribe(&self, opts: SubscribeOptions) -> io::Result<Subscription> {
        let (reply, rx) = oneshot::channel();
        let stopped = || io::Error::new(io::ErrorKind::NotConnected, "the ring driver stopped");
        self.control
            .send(Subscribe { opts, reply })
            .map_err(|_| stopped())?;
        rx.await.map_err(|_| stopped())?
    }

    pub fn monitor(&self) -> &RingMonitor {
        &self.monitor
    }
}

impl std::fmt::Debug for RingHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RingHandle").finish_non_exhaustive()
    }
}

/// Serves a subscribe request on the ring thread.
pub(crate) fn serve(inner: &Rc<Inner>, req: Subscribe) {
    let res = (|| {
        let opts = req.opts;
        if opts.capacity == 0 {
            return Err(crate::config::invalid("capacity must be at least 1"));
        }
        let reader = new_reader(inner, opts.reader)?;
        let commit = reader.commit_handle();
        let (tx, events) = mpsc::channel(opts.capacity);
        tokio::task::spawn_local(pump(reader, tx, opts.max_batch_bytes));
        Ok(Subscription { events, commit })
    })();
    // the subscriber gave up: dropping the subscription stops the pump
    let _ = req.reply.send(res);
}

async fn pump(mut reader: Reader, tx: mpsc::Sender<Event>, max_batch_bytes: usize) {
    loop {
        // only read when the consumer has room, so that a slow consumer holds the reader back
        let Ok(permit) = tx.reserve().await else {
            return;
        };
        let event = loop {
            match ready_or_closed(&mut reader, &tx).await {
                None | Some(Err(ReadError::Closed)) => return,
                Some(Err(e)) => {
                    permit.send(Event::Error(e));
                    return;
                }
                Some(Ok(())) => {}
            }
            let mut batch = Batch::default();
            match reader.read_batch_with(max_batch_bytes, |r| batch.push(r)) {
                Ok(0) => continue,
                Ok(_) => break Event::Data(batch),
                Err(ReadError::Lagged { skipped_bytes }) => break Event::Lagged { skipped_bytes },
                Err(e) => {
                    permit.send(Event::Error(e));
                    return;
                }
            }
        };
        permit.send(event);
    }
}

/// Waits for the reader, or returns None if the subscription was dropped meanwhile.
async fn ready_or_closed(
    reader: &mut Reader,
    tx: &mpsc::Sender<Event>,
) -> Option<Result<(), ReadError>> {
    let mut ready = pin!(reader.ready());
    let mut closed = pin!(tx.closed());
    poll_fn(|cx| {
        if closed.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        ready.as_mut().poll(cx).map(Some)
    })
    .await
}
