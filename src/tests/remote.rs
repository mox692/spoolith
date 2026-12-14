//! Remote readers: subscriptions consumed from another thread.

use std::io;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::task::{spawn_local, yield_now};

use super::ring::{config, new_disk, open, runtime};
use super::{MAX_PAYLOAD, Records, SimRing, TEST_TIMEOUT, payload};
use crate::config::Config;
use crate::io::sim::{HeldReads, SimDisk, SimRng};
use crate::reader::{ReaderKind, ReaderOptions, StartAt};
use crate::remote::{Batch, Delivery, Event, RingHandle, SubscribeOptions, Subscription};
use crate::ring::{AppendError, ReadError, Ring};

const _: () = {
    const fn send<T: Send>() {}
    send::<RingHandle>();
    send::<Subscription>();
};

fn with_ring<T>(cfg: &Config, disk: &SimDisk, f: impl AsyncFnOnce(&Ring) -> T) -> T {
    runtime().block_on(async {
        let (ring, driver) = open(cfg, disk);
        let driver = spawn_local(driver.run());
        let out = f(&ring).await;
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
        out
    })
}

fn oldest(kind: ReaderKind, name: Option<&str>) -> ReaderOptions {
    ReaderOptions {
        kind,
        start: StartAt::Oldest,
        name: name.map(Into::into),
        ..Default::default()
    }
}

async fn within_timeout<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(TEST_TIMEOUT, f)
        .await
        .expect("timed out")
}

/// Receives `count` records, committing each batch. Returns the records and the size of each
/// batch
async fn consume(sub: &mut Subscription, count: usize) -> (Records, Vec<usize>) {
    let (mut records, mut sizes) = (Vec::new(), Vec::new());
    while records.len() < count {
        let event = sub.recv().await.expect("the subscription ended early");
        match event {
            Event::Data(batch) => {
                sizes.push(batch.records().map(|r| r.data.len()).sum());
                records.extend(batch.records().map(|r| (r.pos, r.data.to_vec())));
                sub.commit(batch.end_pos());
            }
            e => panic!("unexpected {e:?}"),
        }
    }
    (records, sizes)
}

#[test]
fn consumer_on_another_thread() {
    check_consumer_on_another_thread(Delivery::Copy);
}

#[test]
fn consumer_of_shared_batches_on_another_thread() {
    check_consumer_on_another_thread(Delivery::Shared);
}

/// A consumer on its own thread and runtime receives every record in order, and its commit is
/// persisted. The ring shuts down only after the last commit: a commit made after the shutdown
/// header is written is lost
fn check_consumer_on_another_thread(delivery: Delivery) {
    let mut cfg = config(4, 11, 2);
    cfg.flush_interval = Duration::from_millis(5);
    let disk = new_disk(&cfg);
    let mut oracle = Vec::new();
    let (records, sizes) = with_ring(&cfg, &disk, async |ring| {
        let handle = ring.handle();
        let (done_tx, done) = oneshot::channel();
        let (ended_tx, ended) = oneshot::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            rt.block_on(async {
                let mut sub = handle
                    .subscribe(SubscribeOptions {
                        reader: oldest(ReaderKind::Lossy, Some("remote")),
                        delivery,
                        max_batch_bytes: 1000,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                done_tx.send(consume(&mut sub, 40).await).unwrap();
                // the subscription ends once the ring is closed and everything is delivered
                ended_tx.send(sub.recv().await.is_none()).unwrap();
            });
        });
        for i in 0..40 {
            let p = payload(i, 100 + i as usize * 7);
            oracle.push((ring.append(&p).await.unwrap(), p));
            if i % 5 == 0 {
                yield_now().await;
            }
        }
        let out = within_timeout(done).await.unwrap();
        ring.shutdown().await.unwrap();
        assert!(within_timeout(ended).await.unwrap());
        out
    });
    assert_eq!(records, oracle);
    assert!(sizes.iter().all(|&n| n < 1000 + 400), "{sizes:?}");
    assert!(sizes.len() > 1);

    let ring = SimRing::open(cfg, disk.crash(&mut SimRng::new(0))).unwrap();
    let end = oracle.last().unwrap().0 + crate::frame::frame_len(oracle.last().unwrap().1.len());
    assert_eq!(ring.core.reader_slots()[0].committed, end);
}

/// With a slow disk the driver may always have a flush running, so a subscription must not wait
/// for a pause between flushes
#[test]
fn subscribes_during_a_flush() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let held = disk.hold_syncs();
        let pos = ring.append(&payload(0, 100)).await.unwrap();
        // the driver starts this flush before it looks for requests
        let flushed = ring.flush();
        let handle = ring.handle();
        let mut sub = within_timeout(handle.subscribe(SubscribeOptions {
            reader: oldest(ReaderKind::Lossy, None),
            ..Default::default()
        }))
        .await
        .unwrap();
        let (records, _) = within_timeout(consume(&mut sub, 1)).await;
        assert_eq!(records, [(pos, payload(0, 100))]);
        assert_eq!(ring.durable_pos(), 0);

        drop(held);
        within_timeout(flushed).await.unwrap();
    });
}

/// A blocking subscription whose consumer does not receive holds back the writer
#[test]
fn slow_consumer_holds_back_blocking_reader() {
    let cfg = config(2, 7, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut sub = ring
            .handle()
            .subscribe(SubscribeOptions {
                reader: oldest(ReaderKind::Blocking, None),
                delivery: Delivery::Copy,
                max_batch_bytes: 1,
                capacity: 1,
            })
            .await
            .unwrap();
        let writer = spawn_local({
            let ring = ring.clone();
            async move {
                for i in 0..16 {
                    ring.append(&payload(i, MAX_PAYLOAD)).await?;
                }
                Ok::<_, AppendError>(())
            }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        // the pump has read a batch or two, and the writer is at most 5 segments ahead (H = 5)
        assert!(!writer.is_finished());
        assert!(ring.write_pos() <= 8 * 4096, "write={}", ring.write_pos());

        let mut got = 0;
        while got < 16 {
            match within_timeout(sub.recv()).await.unwrap() {
                Event::Data(batch) => got += batch.len(),
                e => panic!("unexpected {e:?}"),
            }
        }
        within_timeout(writer).await.unwrap().unwrap();
    });
}

/// A lossy subscription whose consumer does not keep up gets `Lagged`
#[test]
fn slow_consumer_lags_lossy_reader() {
    let cfg = config(2, 7, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut sub = ring
            .handle()
            .subscribe(SubscribeOptions {
                reader: oldest(ReaderKind::Lossy, None),
                delivery: Delivery::Copy,
                max_batch_bytes: 1,
                capacity: 1,
            })
            .await
            .unwrap();
        for i in 0..8 {
            ring.append(&payload(i, MAX_PAYLOAD)).await.unwrap();
        }
        let mut lagged = false;
        while !lagged {
            match within_timeout(sub.recv()).await.unwrap() {
                Event::Data(_) => {}
                Event::Lagged { skipped_bytes } => {
                    assert!(skipped_bytes > 0);
                    lagged = true;
                }
                e => panic!("unexpected {e:?}"),
            }
        }
    });
}

/// Dropping a subscription stops its pump, even while it waits for records, and frees the name
#[test]
fn dropped_subscription_frees_the_name() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let opts = SubscribeOptions {
            reader: oldest(ReaderKind::Lossy, Some("once")),
            ..Default::default()
        };
        let sub = ring.handle().subscribe(opts.clone()).await.unwrap();
        let err = ring.handle().subscribe(opts.clone()).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        drop(sub);
        within_timeout(async {
            while ring.handle().subscribe(opts.clone()).await.is_err() {
                yield_now().await;
            }
        })
        .await;
    });
}

#[test]
fn subscribe_fails_after_the_driver_stops() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    let handle = with_ring(&cfg, &disk, async |ring| {
        let bad = SubscribeOptions {
            capacity: 0,
            ..Default::default()
        };
        let err = ring.handle().subscribe(bad).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        ring.handle()
    });
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let err = rt
        .block_on(handle.subscribe(SubscribeOptions::default()))
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotConnected);
}

/// An unnamed subscription behind the memory window is not waited for at shutdown: it gets
/// what was read from disk before the read threads closed, then `Event::Error(Unreachable)`. It
/// must not end quietly, which would mean that every record was delivered
#[test]
fn lagging_subscription_reports_unreachable_at_shutdown() {
    let mut cfg = config(2, 16, 1);
    // reads only one segment ahead, so that most are still to be requested when the read
    // threads close
    cfg.cold_readahead = 1;
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut oracle = Vec::new();
        for i in 0..12 {
            let p = payload(i, MAX_PAYLOAD);
            oracle.push((ring.append(&p).await.unwrap(), p));
        }
        let mut sub = ring
            .handle()
            .subscribe(SubscribeOptions {
                reader: oldest(ReaderKind::Lossy, None),
                delivery: Delivery::Copy,
                max_batch_bytes: 1,
                capacity: 1,
            })
            .await
            .unwrap();
        // the pump is reading from disk, with chunks requested ahead
        let mut got = match within_timeout(sub.recv()).await {
            Some(Event::Data(batch)) => batch.len(),
            e => panic!("unexpected {e:?}"),
        };
        ring.shutdown().await.unwrap();
        let unreachable = loop {
            match within_timeout(sub.recv()).await {
                Some(Event::Data(batch)) => got += batch.len(),
                Some(Event::Error(ReadError::Unreachable { pos })) => break pos,
                e => panic!("unexpected {e:?}"),
            }
        };
        assert!(
            got < oracle.len(),
            "only the chunks read before the shutdown"
        );
        assert_eq!(unreachable, oracle[got].0);
        assert!(within_timeout(sub.recv()).await.is_none());
    });
}

/// Reading from disk that keeps failing ends the subscription with `Event::Error`
#[test]
fn read_error_ends_subscription() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_readahead = 1;
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let reads = HeldReads::new(&disk);
        let (ring, driver) =
            Ring::with_backends(&cfg, disk.storage(), Box::new(reads.clone())).unwrap();
        let driver = spawn_local(driver.run());
        for i in 0..8 {
            ring.append(&payload(i, MAX_PAYLOAD)).await.unwrap();
        }
        let mut sub = ring
            .handle()
            .subscribe(SubscribeOptions {
                reader: oldest(ReaderKind::Lossy, None),
                ..Default::default()
            })
            .await
            .unwrap();
        for _ in 0..3 {
            within_timeout(async {
                while reads.len() == 0 {
                    yield_now().await;
                }
            })
            .await;
            reads.fail(0);
        }
        match within_timeout(sub.recv()).await {
            Some(Event::Error(ReadError::Io { kind })) => assert_eq!(kind, io::ErrorKind::Other),
            e => panic!("unexpected {e:?}"),
        }
        assert!(within_timeout(sub.recv()).await.is_none());
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

fn shared(kind: ReaderKind, capacity: usize) -> SubscribeOptions {
    SubscribeOptions {
        reader: oldest(kind, None),
        delivery: Delivery::Shared,
        max_batch_bytes: 1,
        capacity,
    }
}

async fn recv_batch(sub: &mut Subscription) -> Batch {
    match within_timeout(sub.recv()).await {
        Some(Event::Data(batch)) => batch,
        e => panic!("unexpected {e:?}"),
    }
}

fn contents(batch: &Batch) -> Records {
    batch.records().map(|r| (r.pos, r.data.to_vec())).collect()
}

/// With shared batches, even a lossy subscription holds back the writer, through the batches in
/// the channel and the one the consumer has. Dropping them, or the subscription, releases it
#[test]
fn shared_batches_hold_back_the_writer() {
    let cfg = config(2, 11, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut sub = ring
            .handle()
            .subscribe(shared(ReaderKind::Lossy, 1))
            .await
            .unwrap();
        let append = || {
            let ring = ring.clone();
            spawn_local(async move { ring.append(&payload(0, MAX_PAYLOAD)).await })
        };
        // in the channel, on segment 0
        within_timeout(append()).await.unwrap().unwrap();
        within_timeout(async {
            while ring.inner.core.leases().is_free(0) {
                yield_now().await;
            }
        })
        .await;
        within_timeout(append()).await.unwrap().unwrap();
        ring.flush().await.unwrap();
        let stalled = append();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!stalled.is_finished(), "held by the batch in the channel");

        let batch = recv_batch(&mut sub).await;
        assert_eq!((batch.len(), batch.is_empty()), (1, false));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!stalled.is_finished(), "held by the batch of the consumer");
        drop(batch);
        within_timeout(stalled).await.unwrap().unwrap();

        // the batch of segment 1 is in the channel now, and segment 3 needs its memory
        within_timeout(async {
            while ring.inner.core.leases().is_free(1) {
                yield_now().await;
            }
        })
        .await;
        ring.flush().await.unwrap();
        let stalled = append();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!stalled.is_finished());
        drop(sub);
        within_timeout(stalled).await.unwrap().unwrap();
    });
}

/// A subscription behind the memory window gets shared batches from disk, then from memory. They
/// stay valid after the ring is gone
#[test]
fn shared_batches_from_disk_then_memory() {
    let cfg = config(2, 16, 1);
    let disk = new_disk(&cfg);
    let mut oracle = Vec::new();
    let batches = with_ring(&cfg, &disk, async |ring| {
        for i in 0..8 {
            let p = payload(i, MAX_PAYLOAD);
            oracle.push((ring.append(&p).await.unwrap(), p));
        }
        assert!(ring.mem_low() > 0 && ring.tail() == 0);
        let mut sub = ring
            .handle()
            .subscribe(shared(ReaderKind::Blocking, 4))
            .await
            .unwrap();
        let mut batches = Vec::new();
        for _ in 0..oracle.len() {
            let batch = recv_batch(&mut sub).await;
            assert_eq!(batch.end_pos(), batch.records().last().unwrap().next_pos());
            batches.push(batch);
        }
        assert_eq!(batches.last().unwrap().end_pos(), ring.write_pos());
        batches
    });
    std::thread::spawn(move || {
        let got: Vec<Records> = batches.iter().map(contents).collect();
        assert_eq!(got.concat(), oracle);
    })
    .join()
    .unwrap();
}
