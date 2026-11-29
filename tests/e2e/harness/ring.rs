//! Writes records like a user does: a producer thread sends them to the thread of the ring.

use std::thread;

use spoolith::{AppendError, Config};
use tokio::sync::mpsc;
use tokio::task::spawn_local;

use super::checker::SegmentIndex;
use super::record::Records;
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
    /// The write position at the last shutdown.
    pub end: u64,
    /// The file has been opened and shut down.
    created: bool,
}

impl Written {
    pub fn new(records: Records, seg_size: u32) -> Self {
        Written {
            records,
            index: SegmentIndex::new(seg_size.into()),
            next_id: 0,
            end: 0,
            created: false,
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

/// Opens the ring, writes records until `stop`, and shuts it down. Returns how often an append
/// had to wait.
pub fn write(ctx: &Scenario, cfg: &Config, written: &mut Written, stop: Stop) -> u64 {
    let records = written.records;
    let first = written.next_id;
    let capacity = (CHANNEL_BYTES / records.lengths.max()).clamp(4, 1024);
    let (tx, rx) = mpsc::channel(capacity);
    let ids = match stop {
        Stop::Records(n) => first..first + n,
        Stop::Bytes(_) => first..u64::MAX,
    };
    let full = thread::scope(|s| {
        let producer = s.spawn(move || {
            for id in ids {
                if tx.blocking_send(records.payload(id)).is_err() {
                    // the ring has stopped
                    return;
                }
            }
        });
        let full = join(s.spawn(|| ingest(ctx, cfg, written, stop, rx)));
        join(producer);
        full
    });
    if let Stop::Records(n) = stop {
        assert_eq!(written.next_id, first + n, "not every record was appended");
    }
    full
}

/// The thread of the ring.
fn ingest(
    ctx: &Scenario,
    cfg: &Config,
    written: &mut Written,
    stop: Stop,
    mut rx: mpsc::Receiver<Vec<u8>>,
) -> u64 {
    let (ring, driver) = ctx.open(cfg);
    let info = ring.recovery_info();
    assert_eq!((info.clean_shutdown, info.lost_bytes), (written.created, 0));
    assert_eq!(ring.write_pos(), written.end);
    let limit = match stop {
        Stop::Records(_) => u64::MAX,
        Stop::Bytes(n) => written.end + n,
    };
    let full = runtime().block_on(async {
        let driver = spawn_local(driver.run());
        let mut full = 0;
        while ring.write_pos() < limit
            && let Some(payload) = rx.recv().await
        {
            let pos = match ring.try_append(&payload) {
                Err(AppendError::Full) => {
                    full += 1;
                    ring.append(&payload).await
                }
                res => res,
            };
            written.index.record(pos.unwrap(), written.next_id);
            written.next_id += 1;
        }
        // the producer fails to send, and stops
        drop(rx);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
        full
    });
    assert_eq!(ring.durable_pos(), ring.write_pos());
    written.end = ring.write_pos();
    written.created = true;
    full
}
