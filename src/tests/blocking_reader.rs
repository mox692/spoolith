//! Blocking readers: the writer waits for them instead of dropping unread records.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use tokio::task::{spawn_local, yield_now};

use super::ring::{config, new_disk, open, runtime};
use super::{MAX_PAYLOAD, Records, S, payload};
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

/// With M = 2 the writer can be at most one segment ahead of the reader
#[test]
fn writer_waits_for_blocking_reader() {
    let cfg = config(2, 7, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut reader = blocking(&ring, Visibility::Written);
        let (appended, appender) = spawn_appender(&ring, 6);
        // entering segment 2 would move mem_low past the reader at 0
        wait_for_stall(&appended, 2).await;
        // everything is durable, so it is the reader that holds the writer
        ring.flush().await.unwrap();
        assert_eq!(ring.try_append(&[1]), Err(AppendError::Full));

        let mut read = Vec::new();
        while read.len() < 6 {
            match reader.read_with(|r| (r.pos, r.data.to_vec())).unwrap() {
                Some(r) => read.push(r),
                None => reader.ready().await.unwrap(),
            }
            // the writer stays within the segment after the reader's
            let limit = reader.position() / SEG * SEG + 2 * SEG;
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
        let (appended, appender) = spawn_appender(&ring, 6);
        wait_for_stall(&appended, 2).await;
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
        let (appended, appender) = spawn_appender(&ring, 6);
        wait_for_stall(&appended, 2).await;
        ring.shutdown().await.unwrap();
        assert_eq!(appender.await.unwrap(), Err(AppendError::Closed));
        driver.await.unwrap().unwrap();
    });
}

#[test]
fn blocking_reader_cannot_seek_before_mem_low() {
    let cfg = config(2, 7, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        for i in 0..4 {
            ring.append(&payload(i, MAX_PAYLOAD)).await.unwrap();
        }
        let mem_low = ring.mem_low();
        assert!(mem_low > 0);
        let mut reader = blocking(&ring, Visibility::Written);
        assert_eq!(reader.position(), mem_low);
        assert_eq!(reader.seek(0), Err(ReadError::NotInMemory { mem_low }));
        reader.seek(mem_low).unwrap();
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}
