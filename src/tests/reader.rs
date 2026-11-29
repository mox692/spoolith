//! Local readers on a Ring over a SimDisk.

use std::cell::RefCell;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::task::{spawn_local, yield_now};

use super::ring::{config, new_disk, open, runtime};
use super::{MAX_PAYLOAD, Records, S, payload, read_to};
use crate::reader::{LagPolicy, Reader, ReaderOptions, StartAt, Visibility};
use crate::ring::{ReadError, Ring};

const SEG: u64 = S as u64;

fn oldest(visibility: Visibility) -> ReaderOptions {
    ReaderOptions {
        visibility,
        start: StartAt::Oldest,
        ..Default::default()
    }
}

fn append_all(ring: &Ring, oracle: &mut Records, lens: impl IntoIterator<Item = usize>) {
    for len in lens {
        let p = payload(oracle.len() as u64, len);
        oracle.push((ring.try_append(&p).unwrap(), p));
    }
}

fn read_all(reader: &mut Reader) -> Records {
    let mut out = Vec::new();
    while let Some(r) = reader.read_with(|r| (r.pos, r.data.to_vec())).unwrap() {
        out.push(r);
    }
    out
}

#[test]
fn reads_in_order_across_segments() {
    let cfg = config(8, 16, 7);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    let mut reader = ring.reader(oldest(Visibility::Written)).unwrap();
    let mut oracle = Vec::new();
    append_all(&ring, &mut oracle, [10, 2000, 3000, 0, MAX_PAYLOAD]);
    assert_eq!(read_all(&mut reader), oracle);
    assert_eq!(reader.position(), ring.write_pos());

    // continues where it stopped
    let mut more = Vec::new();
    append_all(&ring, &mut more, [100]);
    assert_eq!(read_all(&mut reader), more[..]);
}

#[test]
fn latest_skips_existing_records() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    append_all(&ring, &mut Vec::new(), [100, 200]);
    let mut reader = ring.reader(ReaderOptions::default()).unwrap();
    assert_eq!(reader.position(), ring.write_pos());
    assert_eq!(read_all(&mut reader), []);
    let mut oracle = Vec::new();
    append_all(&ring, &mut oracle, [300]);
    assert_eq!(read_all(&mut reader), oracle);
}

#[test]
fn durable_reader_waits_for_flush() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut durable = ring.reader(oldest(Visibility::Durable)).unwrap();
        let mut written = ring.reader(oldest(Visibility::Written)).unwrap();
        let mut oracle = Vec::new();
        append_all(&ring, &mut oracle, [100, 200]);
        assert_eq!(read_all(&mut written), oracle);
        assert_eq!(read_all(&mut durable), []);
        ring.flush().await.unwrap();
        assert_eq!(read_all(&mut durable), oracle);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// A reader behind tail skips to it, and reads from there (from disk, then from memory)
#[test]
fn lagged_reader_skips_to_tail() {
    let cfg = config(2, 5, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        // resume exactly at tail
        let mut reader = ring
            .reader(ReaderOptions {
                lag_policy: LagPolicy::Oldest { slack_segments: 0 },
                ..oldest(Visibility::Written)
            })
            .unwrap();
        let mut oracle = Vec::new();
        for i in 0..8 {
            let p = payload(i, MAX_PAYLOAD);
            oracle.push((ring.append(&p).await.unwrap(), p));
        }
        let tail = ring.tail();
        assert!(tail > 0 && tail < ring.mem_low());
        assert_eq!(
            reader.read_with(|_| ()),
            Err(ReadError::Lagged {
                skipped_bytes: tail
            })
        );
        assert_eq!(reader.position(), tail);
        oracle.retain(|r| r.0 >= tail);
        assert_eq!(read_to(&mut reader, ring.write_pos()).await, oracle);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

#[test]
fn read_batch_with_stops_at_max_bytes() {
    let cfg = config(4, 11, 3);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    let mut reader = ring.reader(oldest(Visibility::Written)).unwrap();
    let mut oracle = Vec::new();
    // the 3rd record does not fit in the first segment, so the batch skips an end marker
    append_all(&ring, &mut oracle, [1500, 1500, 1500, 10]);
    let mut out = Vec::new();
    let mut read = |reader: &mut Reader, max| {
        reader
            .read_batch_with(max, |r| out.push((r.pos, r.data.to_vec())))
            .unwrap()
    };
    assert_eq!(read(&mut reader, 3000), 2);
    assert_eq!(read(&mut reader, 0), 1);
    assert_eq!(read(&mut reader, usize::MAX), 1);
    assert_eq!(read(&mut reader, usize::MAX), 0);
    assert_eq!(oracle[2].0, SEG);
    assert_eq!(out, oracle);
}

#[test]
fn seek() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    let mut reader = ring.reader(oldest(Visibility::Written)).unwrap();
    let mut oracle = Vec::new();
    append_all(&ring, &mut oracle, [100, 200, 300]);
    reader.seek(oracle[1].0).unwrap();
    assert_eq!(read_all(&mut reader), oracle[1..]);
    assert_eq!(
        reader.seek(ring.write_pos() + 8),
        Err(ReadError::InvalidPosition)
    );
    assert_eq!(reader.seek(4), Err(ReadError::InvalidPosition));
    reader.seek(0).unwrap();
    assert_eq!(read_all(&mut reader), oracle);
}

#[test]
#[should_panic(expected = "inside a read_hot closure")]
fn append_inside_read_with_panics() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    let mut reader = ring.reader(oldest(Visibility::Written)).unwrap();
    ring.try_append(&[1; 10]).unwrap();
    let _ = reader.read_with(|_| ring.try_append(&[2; 10]));
}

/// Reading still works after the ring is closed and every handle is dropped
#[test]
fn reader_outlives_the_ring() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    let (mut reader, oracle) = runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let reader = ring.reader(oldest(Visibility::Durable)).unwrap();
        let mut oracle = Vec::new();
        append_all(&ring, &mut oracle, [100, 200]);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
        (reader, oracle)
    });
    assert_eq!(read_all(&mut reader), oracle);
}

/// Collects records with `ready` + `read_with` until `ready` returns an error
async fn collect_until_closed(mut reader: Reader, out: Rc<RefCell<Records>>) -> ReadError {
    loop {
        if let Err(e) = reader.ready().await {
            return e;
        }
        while let Some(r) = reader.read_with(|r| (r.pos, r.data.to_vec())).unwrap() {
            out.borrow_mut().push(r);
        }
    }
}

async fn within_timeout<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), f)
        .await
        .expect("timed out")
}

#[test]
fn ready_is_pending_until_append() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    let mut reader = ring.reader(ReaderOptions::default()).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut ready = pin!(reader.ready());
        assert!(ready.as_mut().poll(&mut cx).is_pending());
        ring.try_append(&[1; 10]).unwrap();
        assert_eq!(ready.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    }
    assert_eq!(read_all(&mut reader).len(), 1);
}

/// Waiting readers are woken by appends, a few records at a time
#[test]
fn waiting_readers_are_woken_by_appends() {
    let cfg = config(4, 11, 3);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let outs: Vec<Rc<RefCell<Records>>> = (0..3).map(|_| Rc::default()).collect();
        let tasks: Vec<_> = outs
            .iter()
            .map(|out| {
                spawn_local(collect_until_closed(
                    ring.reader(ReaderOptions::default()).unwrap(),
                    out.clone(),
                ))
            })
            .collect();
        yield_now().await;
        let mut oracle = Vec::new();
        for i in 0..20 {
            append_all(&ring, &mut oracle, [100 + i]);
            if i % 3 == 0 {
                yield_now().await;
            }
        }
        within_timeout(async {
            while outs.iter().any(|o| o.borrow().len() < oracle.len()) {
                yield_now().await;
            }
        })
        .await;
        ring.shutdown().await.unwrap();
        for (task, out) in tasks.into_iter().zip(&outs) {
            assert_eq!(within_timeout(task).await.unwrap(), ReadError::Closed);
            assert_eq!(*out.borrow(), oracle);
        }
        driver.await.unwrap().unwrap();
    });
}

/// A durable reader is woken by the flush, not by the append
#[test]
fn durable_reader_is_woken_by_flush() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let out = Rc::default();
        let reader = ring
            .reader(ReaderOptions {
                visibility: Visibility::Durable,
                start: StartAt::Latest,
                ..Default::default()
            })
            .unwrap();
        let task = spawn_local(collect_until_closed(reader, Rc::clone(&out)));
        let mut oracle = Vec::new();
        append_all(&ring, &mut oracle, [100, 200]);
        for _ in 0..10 {
            yield_now().await;
        }
        assert!(out.borrow().is_empty());
        ring.flush().await.unwrap();
        within_timeout(async {
            while out.borrow().len() < oracle.len() {
                yield_now().await;
            }
        })
        .await;
        assert_eq!(*out.borrow(), oracle);
        ring.shutdown().await.unwrap();
        assert_eq!(within_timeout(task).await.unwrap(), ReadError::Closed);
        driver.await.unwrap().unwrap();
    });
}

/// A reader waiting on an empty ring sees `Closed` once the ring shuts down
#[test]
fn shutdown_wakes_waiting_readers() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let written = spawn_local(collect_until_closed(
            ring.reader(ReaderOptions::default()).unwrap(),
            Rc::default(),
        ));
        let durable = spawn_local(collect_until_closed(
            ring.reader(oldest(Visibility::Durable)).unwrap(),
            Rc::default(),
        ));
        yield_now().await;
        ring.shutdown().await.unwrap();
        assert_eq!(within_timeout(written).await.unwrap(), ReadError::Closed);
        assert_eq!(within_timeout(durable).await.unwrap(), ReadError::Closed);
        driver.await.unwrap().unwrap();
    });
}

/// `ready` resolves for a lagged reader, and the read reports the skip
#[test]
fn ready_resolves_when_lagged() {
    let cfg = config(2, 5, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut reader = ring.reader(oldest(Visibility::Written)).unwrap();
        for i in 0..8 {
            ring.append(&payload(i, MAX_PAYLOAD)).await.unwrap();
        }
        within_timeout(reader.ready()).await.unwrap();
        assert!(matches!(
            reader.read_with(|_| ()),
            Err(ReadError::Lagged { .. })
        ));
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}
