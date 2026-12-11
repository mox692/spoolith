//! Writes records like a user does: a producer thread sends them to the thread of the ring.

use std::thread;
use std::time::{Duration, Instant};

use spoolith::{AppendError, Config, Ring, RingHandle};
use tokio::sync::{mpsc, oneshot};
use tokio::task::spawn_local;

use super::checker::SegmentIndex;
use super::record::Records;
use super::uploader::UPLOADER;
use super::watchdog::Scenario;
use super::{join, runtime};

/// The records waiting in the channel add up to about this much, whatever their length.
const CHANNEL_BYTES: usize = 8 << 20;

/// What was written to a ring file so far, over all its runs.
pub struct Written {
    pub records: Records,
    pub index: SegmentIndex,
    /// The id after the last record appended.
    pub next_id: u64,
    /// The write position to expect when the file is opened again.
    pub end: u64,
    /// The last run ended with a clean shutdown.
    pub clean: bool,
    /// The uploader uses `retain_uncommitted`, so it holds back the writer by its commit.
    pub retain: bool,
}

impl Written {
    pub fn new(records: Records, seg_size: u32) -> Self {
        Written {
            records,
            index: SegmentIndex::new(seg_size.into()),
            next_id: 0,
            end: 0,
            clean: false,
            retain: false,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Stop {
    /// The producer stops after this many records, and the ring appends all of them.
    Records(u64),
    /// The ring stops once it has grown by this much, with records left in the channel. They are
    /// not appended, so the next run sends them again.
    Bytes(u64),
}

/// How fast the ring appends. It follows the position of the uploader's reader instead of a
/// clock, so that slow machines get the same situation.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Pace {
    /// As fast as it can.
    Free,
    /// Waits whenever it gets this far ahead of the reader.
    Follow(u64),
    /// As fast as it can until it has to wait for the reader. Then it lets the reader come this
    /// close, and starts again.
    Bursts(u64),
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Stats {
    /// Appends that had to wait.
    pub full: u64,
    /// Those that waited for the uploader to read on, or to commit if it retains records.
    pub reader_waits: u64,
    /// How often the uploader caught up after a burst.
    pub catch_ups: u64,
    /// How long the shutdown took, with what was left to upload.
    pub shutdown: Duration,
}

/// Opens the ring, writes records until `stop`, and shuts it down.
pub fn write(ctx: &Scenario, cfg: &Config, written: &mut Written, stop: Stop) -> Stats {
    write_and_consume(ctx, cfg, written, stop, Pace::Free, |_, _| ()).0
}

/// Like `write`, with `consume` on another thread. Appends start once it has sent on the channel
/// (or dropped it): a blocking reader only holds back the writer once it exists.
pub fn write_and_consume<T: Send>(
    ctx: &Scenario,
    cfg: &Config,
    written: &mut Written,
    stop: Stop,
    pace: Pace,
    consume: impl FnOnce(RingHandle, oneshot::Sender<()>) -> T + Send,
) -> (Stats, T) {
    let records = written.records;
    let first = written.next_id;
    let capacity = (CHANNEL_BYTES / records.lengths.max()).clamp(4, 1024);
    let (tx, rx) = mpsc::channel(capacity);
    let (handle_tx, handle_rx) = oneshot::channel();
    let (ready_tx, ready_rx) = oneshot::channel();
    let ids = match stop {
        Stop::Records(n) => first..first + n,
        Stop::Bytes(_) => first..u64::MAX,
    };
    let res = thread::scope(|s| {
        let producer = s.spawn(move || {
            for id in ids {
                if tx.blocking_send(records.payload(id)).is_err() {
                    // the ring has stopped
                    return;
                }
            }
        });
        let consumer = s.spawn(|| {
            let handle = handle_rx.blocking_recv().expect("the ring did not open");
            consume(handle, ready_tx)
        });
        let ring = s.spawn(|| {
            let (ring, driver) = ctx.open(cfg);
            let _ = handle_tx.send(ring.handle());
            let info = ring.recovery_info();
            assert_eq!((info.clean_shutdown, info.lost_bytes), (written.clean, 0));
            assert_eq!(ring.write_pos(), written.end);
            let stats = runtime().block_on(async {
                let driver = spawn_local(driver.run());
                // an error means that nothing reads, or that the consumer failed: see its join
                let _ = ready_rx.await;
                let mut stats = ingest(&ring, cfg, written, stop, pace, rx).await;
                let start = Instant::now();
                ring.shutdown().await.unwrap();
                stats.shutdown = start.elapsed();
                driver.await.unwrap().unwrap();
                stats
            });
            assert_eq!(ring.durable_pos(), ring.write_pos());
            written.end = ring.write_pos();
            written.clean = true;
            stats
        });
        let stats = join(ring);
        join(producer);
        (stats, join(consumer))
    });
    if let Stop::Records(n) = stop {
        assert_eq!(written.next_id, first + n, "not every record was appended");
    }
    res
}

/// Appends what the producer sends. Returning drops `rx`, so the producer fails to send and stops.
async fn ingest(
    ring: &Ring,
    cfg: &Config,
    written: &mut Written,
    stop: Stop,
    pace: Pace,
    mut rx: mpsc::Receiver<Vec<u8>>,
) -> Stats {
    let limit = match stop {
        Stop::Records(_) => u64::MAX,
        Stop::Bytes(n) => written.end + n,
    };
    let mut stats = Stats::default();
    while ring.write_pos() < limit
        && let Some(payload) = rx.recv().await
    {
        if let Pace::Follow(distance) = pace {
            wait_for_uploader(ring, distance).await;
        }
        let mut waited = false;
        let mut res = ring.try_append(&payload);
        if res == Err(AppendError::Full) {
            stats.full += 1;
            if uploader_blocks(ring, cfg, written.retain) {
                // with everything durable, only the uploader can still be in the way
                ring.flush().await.unwrap();
                res = ring.try_append(&payload);
                if res == Err(AppendError::Full) && uploader_blocks(ring, cfg, written.retain) {
                    stats.reader_waits += 1;
                    waited = true;
                }
            }
            if res == Err(AppendError::Full) {
                res = ring.append(&payload).await;
            }
        }
        written.index.record(res.unwrap(), written.next_id);
        written.next_id += 1;
        if let Pace::Bursts(distance) = pace
            && waited
        {
            wait_for_uploader(ring, distance).await;
            stats.catch_ups += 1;
        }
    }
    stats
}

/// Waits until the uploader's reader is at most `distance` behind the writer.
async fn wait_for_uploader(ring: &Ring, distance: u64) {
    let monitor = ring.monitor();
    // the readers are gone if the uploader failed
    while let Some(r) = monitor.readers().iter().find(|r| r.name == UPLOADER)
        && r.pos + distance < monitor.write_pos()
    {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// The uploader is so far behind that the writer cannot enter the next segment.
pub fn uploader_blocks(ring: &Ring, cfg: &Config, retain: bool) -> bool {
    let seg = u64::from(cfg.segment_size);
    let history = u64::from(cfg.disk_segments - 1 - cfg.runway_segments) * seg;
    let next_tail = ring
        .write_pos()
        .next_multiple_of(seg)
        .saturating_sub(history);
    let readers = ring.monitor().readers();
    readers
        .iter()
        .any(|r| r.name == UPLOADER && if retain { r.committed } else { r.pos } < next_tail)
}
