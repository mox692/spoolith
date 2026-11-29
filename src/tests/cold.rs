//! Readers behind the memory window read from disk. `HeldReads` decides when each read from
//! disk runs, so a read can be made to run after the writer has overwritten its place.

use std::pin::pin;
use std::task::{Context, Poll, Waker};

use tokio::task::spawn_local;

use super::ring::{config, new_disk, runtime};
use super::{MAX_PAYLOAD, Records, S, payload, read_to};
use crate::config::Config;
use crate::io::sim::{HeldReads, SimDisk};
use crate::reader::{LagPolicy, Reader, ReaderOptions, StartAt};
use crate::ring::{ReadError, Ring, RingDriver};

const SEG: u64 = S as u64;

fn open_held(cfg: &Config, disk: &SimDisk) -> (Ring, RingDriver, HeldReads) {
    let reads = HeldReads::new(disk);
    let (ring, driver) = Ring::with_backends(cfg, disk.storage(), Box::new(reads.clone())).unwrap();
    (ring, driver, reads)
}

fn oldest() -> ReaderOptions {
    ReaderOptions {
        start: StartAt::Oldest,
        ..Default::default()
    }
}

/// Appends `count` records of `len` bytes, flushing when the runway is full
async fn append_n(ring: &Ring, oracle: &mut Records, count: usize, len: usize) {
    for _ in 0..count {
        let p = payload(oracle.len() as u64, len);
        oracle.push((ring.append(&p).await.unwrap(), p));
    }
}

fn read_one(reader: &mut Reader) -> Result<Option<(u64, Vec<u8>)>, ReadError> {
    reader.read_with(|r| (r.pos, r.data.to_vec()))
}

/// Reads up to `end`, running the held reads whenever the reader would wait for one
fn drain(reader: &mut Reader, reads: &HeldReads, end: u64) -> Records {
    let mut out = Vec::new();
    while reader.position() < end {
        match read_one(reader).unwrap() {
            Some(r) => out.push(r),
            None => {
                assert!(reads.len() > 0, "stuck at {}", reader.position());
                reads.run_all();
            }
        }
    }
    out
}

/// A reader at tail reads the segments before mem_low from disk, reading ahead, then goes on
/// in memory
#[test]
fn reads_from_disk_then_memory() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_readahead = 3;
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver, reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut oracle = Vec::new();
        append_n(&ring, &mut oracle, 16, 1500).await;
        let mut reader = ring.reader(oldest()).unwrap();
        assert_eq!((ring.tail(), reader.position()), (0, 0));
        assert!(ring.mem_low() >= 4 * SEG);

        assert_eq!(read_one(&mut reader), Ok(None));
        assert_eq!(reads.len(), 3);
        {
            let mut ready = pin!(reader.ready());
            let mut cx = Context::from_waker(Waker::noop());
            assert!(ready.as_mut().poll(&mut cx).is_pending());
            reads.run(0);
            assert_eq!(ready.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
        }
        // taking the first chunk tops the read-ahead up again
        assert_eq!(read_one(&mut reader), Ok(Some(oracle[0].clone())));
        assert_eq!(reads.len(), 3);

        let mut got = vec![oracle[0].clone()];
        got.extend(drain(&mut reader, &reads, ring.write_pos()));
        assert_eq!(got, oracle);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// `cold_max_inflight` bounds the reads of all readers together. A reader waiting for room
/// gets the room freed by another one, which does not refill its read-ahead meanwhile
#[test]
fn max_inflight_is_shared_fairly() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_readahead = 2;
    cfg.cold_max_inflight = 3;
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver, reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut oracle = Vec::new();
        append_n(&ring, &mut oracle, 12, MAX_PAYLOAD).await;
        assert_eq!(ring.tail(), 0);
        let mut a = ring.reader(oldest()).unwrap();
        let mut b = ring.reader(oldest()).unwrap();
        let mut c = ring.reader(oldest()).unwrap();
        assert_eq!(read_one(&mut a), Ok(None));
        assert_eq!(read_one(&mut b), Ok(None));
        assert_eq!(read_one(&mut c), Ok(None));
        // a has 2 in flight, b 1, c none
        assert_eq!(reads.len(), 3);
        let c_task = spawn_local(async move { read_to(&mut c, SEG).await });
        tokio::task::yield_now().await;

        reads.run_all();
        assert_eq!(read_one(&mut a), Ok(Some(oracle[0].clone())));
        assert_eq!(reads.len(), 0, "a refilled the room c waits for");
        let first = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !c_task.is_finished() {
                reads.run_all();
                tokio::task::yield_now().await;
            }
            c_task.await.unwrap()
        })
        .await
        .unwrap();
        assert_eq!(first, oracle[..1]);
        drop(b);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// The read-ahead chunk of the next segment runs only after the writer lapped the disk and
/// overwrote it. The reader finishes the chunk it holds, then lags instead of using it
#[test]
fn overwritten_read_ahead_is_not_used() {
    let mut cfg = config(2, 6, 1);
    cfg.cold_readahead = 2;
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver, reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut oracle = Vec::new();
        // one record and an end marker per segment
        append_n(&ring, &mut oracle, 4, 3000).await;
        // resume exactly at tail
        let mut reader = ring
            .reader(ReaderOptions {
                lag_policy: LagPolicy::Oldest { slack_segments: 0 },
                ..oldest()
            })
            .unwrap();
        assert_eq!(read_one(&mut reader), Ok(None));
        assert_eq!(reads.len(), 2);
        reads.run(0);
        assert_eq!(read_one(&mut reader), Ok(Some(oracle[0].clone())));
        // the reader holds segment 0; segment 1 has not been read yet
        assert_eq!(reads.len(), 1);

        append_n(&ring, &mut oracle, 8, 3000).await;
        ring.flush().await.unwrap();
        assert!(ring.tail() > 2 * SEG);
        reads.run_all();
        let (tail, before) = (ring.tail(), reader.position());
        // counted from where the reader was, before it stepped over the end marker of segment 0
        assert_eq!(
            read_one(&mut reader),
            Err(ReadError::Lagged {
                skipped_bytes: tail - before
            })
        );
        assert_eq!(reader.position(), tail);
        let got = drain(&mut reader, &reads, ring.write_pos());
        oracle.retain(|r| r.0 >= tail);
        assert_eq!(got, oracle);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// A failed read from disk is requested again: a reader sees an error only after the third
/// failure in a row, and the next read starts over
#[test]
fn read_errors_are_retried() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_readahead = 1;
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver, reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut oracle = Vec::new();
        append_n(&ring, &mut oracle, 8, MAX_PAYLOAD).await;
        let mut reader = ring.reader(oldest()).unwrap();
        assert_eq!(read_one(&mut reader), Ok(None));

        // two failures are hidden
        for _ in 0..2 {
            reads.fail(0);
            assert_eq!(read_one(&mut reader), Ok(None));
            assert_eq!(reads.len(), 1, "requested again");
        }
        reads.run(0);
        assert_eq!(read_one(&mut reader), Ok(Some(oracle[0].clone())));

        // three are not
        assert_eq!(read_one(&mut reader), Ok(None));
        for _ in 0..2 {
            reads.fail(0);
            assert_eq!(read_one(&mut reader), Ok(None));
        }
        reads.fail(0);
        let io_err = Err(ReadError::Io {
            kind: std::io::ErrorKind::Other,
        });
        assert_eq!(read_one(&mut reader), io_err);
        assert_eq!(reader.position(), SEG);
        assert_eq!(read_one(&mut reader), Ok(None));
        reads.run_all();
        assert_eq!(read_one(&mut reader), Ok(Some(oracle[1].clone())));

        // `ready` retries too, and wakes for the result of the retry
        assert_eq!(read_one(&mut reader), Ok(None));
        reads.fail(0);
        {
            let mut ready = pin!(reader.ready());
            let mut cx = Context::from_waker(Waker::noop());
            assert!(ready.as_mut().poll(&mut cx).is_pending());
            assert_eq!(reads.len(), 1, "requested again");
            reads.run(0);
            assert_eq!(ready.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
        }
        assert_eq!(read_one(&mut reader), Ok(Some(oracle[2].clone())));
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// After shutdown, a reader behind the memory window still gets the chunks requested before,
/// then `Unreachable` (not `Closed`: records are left on disk): the read threads are gone and
/// no new read is requested
#[test]
fn shutdown_stops_reading_from_disk() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_readahead = 2;
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = super::ring::open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut oracle = Vec::new();
        append_n(&ring, &mut oracle, 8, MAX_PAYLOAD).await;
        let mut reader = ring.reader(oldest()).unwrap();
        let mut idle = ring.reader(oldest()).unwrap();
        // requests segments 0 and 1, which the read threads finish before they exit. A thread
        // may already have finished segment 0 (Miri switches threads often): the reader then
        // took it and requested segment 2 instead
        let first = read_one(&mut reader).unwrap();
        let requested = if first.is_some() { 3 } else { 2 };
        let unreachable_at = |segs: usize| ReadError::Unreachable {
            pos: segs as u64 * SEG,
        };
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
        // joined: they finished the requested reads
        assert!(ring.inner.cold_reads.borrow().is_none());

        let mut got: Vec<_> = first.into_iter().collect();
        loop {
            match read_one(&mut reader) {
                Ok(Some(r)) => got.push(r),
                Ok(None) => panic!("the requested chunks are read by now"),
                Err(e) => {
                    assert_eq!(e, unreachable_at(requested));
                    break;
                }
            }
        }
        assert_eq!(got, oracle[..requested]);
        assert_eq!(reader.ready().await, Err(unreachable_at(requested)));
        assert_eq!(read_one(&mut idle), Err(unreachable_at(0)));
        assert_eq!(idle.ready().await, Err(unreachable_at(0)));
    });
}

/// A reader waiting for room under `cold_max_inflight` is woken by the shutdown
#[test]
fn shutdown_wakes_readers_waiting_for_room() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_max_inflight = 1;
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver, reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        append_n(&ring, &mut Vec::new(), 8, MAX_PAYLOAD).await;
        let mut a = ring.reader(oldest()).unwrap();
        let mut b = ring.reader(oldest()).unwrap();
        assert_eq!(read_one(&mut a), Ok(None));
        assert_eq!(reads.len(), 1);
        let waiting = spawn_local(async move { b.ready().await });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        ring.shutdown().await.unwrap();
        let res = tokio::time::timeout(std::time::Duration::from_secs(10), waiting)
            .await
            .expect("not woken")
            .unwrap();
        assert_eq!(res, Err(ReadError::Unreachable { pos: 0 }));
        drop(a);
        driver.await.unwrap().unwrap();
    });
}

/// Through the real read threads
#[test]
fn read_threads() {
    let cfg = config(2, 16, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = super::ring::open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut oracle = Vec::new();
        append_n(&ring, &mut oracle, 12, 2000).await;
        let mut reader = ring.reader(oldest()).unwrap();
        assert_eq!(read_to(&mut reader, ring.write_pos()).await, oracle);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}
