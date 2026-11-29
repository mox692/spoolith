//! Blocking readers: the writer waits for them instead of dropping unread records.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use tokio::task::{spawn_local, yield_now};

use super::ring::{config, new_disk, open, runtime};
use super::{MAX_PAYLOAD, Records, S, payload, read_to};
use crate::reader::{Reader, ReaderKind, ReaderOptions, StartAt, Visibility};
use crate::ring::{AppendError, ReadError, Ring};

const SEG: u64 = S as u64;

fn blocking(ring: &Ring, visibility: Visibility) -> Reader {
    ring.reader(ReaderOptions {
        kind: ReaderKind::Blocking,
        visibility,
        start: StartAt::Oldest,
        ..Default::default()
    })
    .unwrap()
}

/// Appends records that fill a segment each, in a task. Returns the records appended so far
fn spawn_appender(
    ring: &Ring,
    count: u64,
) -> (
    Rc<RefCell<Records>>,
    tokio::task::JoinHandle<Result<(), AppendError>>,
) {
    let out: Rc<RefCell<Records>> = Rc::default();
    let task = spawn_local({
        let (ring, out) = (ring.clone(), out.clone());
        async move {
            for i in 0..count {
                let p = payload(i, MAX_PAYLOAD);
                let pos = ring.append(&p).await?;
                out.borrow_mut().push((pos, p));
            }
            Ok(())
        }
    });
    (out, task)
}

/// Waits until the appender has appended `n` records and then makes no further progress
async fn wait_for_stall(appended: &RefCell<Records>, n: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while appended.borrow().len() < n {
            yield_now().await;
        }
    })
    .await
    .expect("timed out");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(appended.borrow().len(), n);
}

/// The writer goes on while the reader falls behind the memory window (it reads from disk),
/// and waits only before `tail` would pass it: with D = 7 and R = 1 (H = 5), at most 5 segments
/// ahead of the reader's
#[test]
fn writer_waits_for_blocking_reader() {
    let cfg = config(2, 7, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut reader = blocking(&ring, Visibility::Written);
        let (appended, appender) = spawn_appender(&ring, 12);
        // entering segment 6 would move tail past the reader at 0
        wait_for_stall(&appended, 6).await;
        assert!(ring.mem_low() > 0, "the reader is behind the memory window");
        // everything is durable, so it is the reader that holds the writer
        ring.flush().await.unwrap();
        assert_eq!(ring.try_append(&[1]), Err(AppendError::Full));

        let mut read = Vec::new();
        while read.len() < 12 {
            match reader.read_with(|r| (r.pos, r.data.to_vec())).unwrap() {
                Some(r) => read.push(r),
                None => reader.ready().await.unwrap(),
            }
            // the writer stays within 5 segments after the reader's
            let limit = reader.position() / SEG * SEG + 6 * SEG;
            let last = appended.borrow().last().unwrap().0;
            assert!(last < limit, "the writer at {last} passed {limit}");
        }
        appender.await.unwrap().unwrap();
        assert_eq!(read, *appended.borrow());
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// Dropping the only blocking reader releases the writer
#[test]
fn dropping_blocking_reader_releases_writer() {
    let cfg = config(2, 7, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let reader = blocking(&ring, Visibility::Durable);
        let (appended, appender) = spawn_appender(&ring, 12);
        wait_for_stall(&appended, 6).await;
        drop(reader);
        tokio::time::timeout(Duration::from_secs(10), appender)
            .await
            .expect("the writer is still stalled")
            .unwrap()
            .unwrap();
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// A lossy reader next to a blocking one still lags; only the blocking one holds the writer
#[test]
fn lossy_reader_does_not_hold_the_writer() {
    let cfg = config(2, 7, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut lossy = ring
            .reader(ReaderOptions {
                start: StartAt::Oldest,
                ..Default::default()
            })
            .unwrap();
        // enough for tail to pass the reader
        let (appended, appender) = spawn_appender(&ring, 12);
        tokio::time::timeout(Duration::from_secs(10), appender)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(appended.borrow().len(), 12);
        assert!(matches!(
            lossy.read_with(|_| ()),
            Err(ReadError::Lagged { .. })
        ));
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// Shutting down while the writer waits for a reader makes the append return `Closed`
#[test]
fn shutdown_releases_stalled_append() {
    let cfg = config(2, 7, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let _reader = blocking(&ring, Visibility::Written);
        let (appended, appender) = spawn_appender(&ring, 12);
        wait_for_stall(&appended, 6).await;
        ring.shutdown().await.unwrap();
        assert_eq!(appender.await.unwrap(), Err(AppendError::Closed));
        driver.await.unwrap().unwrap();
    });
}

/// A blocking reader starts at tail (reading from disk) and cannot move before it
#[test]
fn blocking_reader_cannot_seek_before_tail() {
    let cfg = config(2, 7, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut oracle = Vec::new();
        for i in 0..8 {
            let p = payload(i, MAX_PAYLOAD);
            oracle.push((ring.append(&p).await.unwrap(), p));
        }
        let tail = ring.tail();
        assert!(tail > 0 && tail < ring.mem_low());
        let mut reader = blocking(&ring, Visibility::Written);
        assert_eq!(reader.position(), tail);
        assert_eq!(reader.seek(0), Err(ReadError::InvalidPosition));
        reader.seek(tail).unwrap();
        oracle.retain(|r| r.0 >= tail);
        assert_eq!(read_to(&mut reader, ring.write_pos()).await, oracle);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}
