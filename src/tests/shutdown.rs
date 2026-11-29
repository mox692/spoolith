//! Graceful shutdown: the final header waits for the live named readers to commit everything.

use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use tokio::task::{spawn_local, yield_now};

use super::ring::{config, new_disk, open, runtime};
use super::{MAX_PAYLOAD, Records, S, SimRing, TEST_TIMEOUT, payload, read_to};
use crate::config::Config;
use crate::frame::frame_len;
use crate::io::sim::{SimDisk, SimRng};
use crate::reader::{ReaderOptions, StartAt, Visibility};
use crate::remote::{Delivery, Event, SubscribeOptions};
use crate::ring::{AppendError, ReadError, Ring};

/// Long enough never to end a wait in these tests, unless they test it
const LONG: Duration = TEST_TIMEOUT.saturating_mul(3);

fn shutdown_config(timeout: Duration) -> Config {
    let mut cfg = config(2, 16, 1);
    cfg.shutdown_timeout = timeout;
    cfg
}

fn oldest(name: Option<&str>) -> ReaderOptions {
    ReaderOptions {
        start: StartAt::Oldest,
        name: name.map(Into::into),
        ..Default::default()
    }
}

async fn fill(ring: &Ring, oracle: &mut Records, count: usize) {
    for _ in 0..count {
        let p = payload(oracle.len() as u64, MAX_PAYLOAD);
        oracle.push((ring.append(&p).await.unwrap(), p));
    }
}

fn end_of(oracle: &Records) -> u64 {
    let last = oracle.last().unwrap();
    last.0 + frame_len(last.1.len())
}

/// The commit of `name` that survives a power loss
fn durable_commit(cfg: &Config, disk: &SimDisk) -> u64 {
    let ring = SimRing::open(cfg.clone(), disk.crash(&mut SimRng::new(0))).unwrap();
    ring.core.reader_slots()[0].committed
}

/// A named subscription consumed on another thread, still reading from disk when the shutdown
/// starts, gets every record and commits it before the final header
#[test]
fn waits_for_a_named_subscription() {
    let mut cfg = shutdown_config(LONG);
    cfg.cold_readahead = 1;
    // the driver wakes often for commit-only flushes: it must keep waiting through them
    cfg.flush_interval = Duration::from_millis(2);
    let disk = new_disk(&cfg);
    let mut oracle = Vec::new();
    let got = runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        fill(&ring, &mut oracle, 12).await;
        let end = ring.write_pos();
        let handle = ring.handle();
        let (done_tx, done) = oneshot::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            rt.block_on(async {
                let mut sub = handle
                    .subscribe(SubscribeOptions {
                        reader: oldest(Some("remote")),
                        delivery: Delivery::Copy,
                        max_batch_bytes: 1,
                        capacity: 1,
                    })
                    .await
                    .unwrap();
                let mut got = Vec::new();
                while let Some(event) = sub.recv().await {
                    match event {
                        Event::Data(batch) => {
                            // slower than the shutdown. The pump's reader is gone before the
                            // last commit: the consumer can still commit
                            let last = batch.end_pos() == end;
                            let pause = if last { 50 } else { 2 };
                            tokio::time::sleep(Duration::from_millis(pause)).await;
                            got.extend(batch.records().map(|r| (r.pos, r.data.to_vec())));
                            sub.commit(batch.end_pos());
                        }
                        e => panic!("unexpected {e:?}"),
                    }
                }
                done_tx.send(got).unwrap();
            });
        });
        // the subscription has started reading from disk
        while ring.monitor().readers().is_empty() {
            yield_now().await;
        }
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
        done.await.unwrap()
    });
    assert_eq!(got, oracle);
    assert_eq!(durable_commit(&cfg, &disk), end_of(&oracle));
}

/// The same for a local named reader
#[test]
fn waits_for_a_local_named_reader() {
    let cfg = shutdown_config(LONG);
    let disk = new_disk(&cfg);
    let mut oracle = Vec::new();
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        fill(&ring, &mut oracle, 12).await;
        let mut reader = ring.reader(oldest(Some("local"))).unwrap();
        let end = ring.write_pos();
        let consumer = spawn_local(async move {
            let got = read_to(&mut reader, end).await;
            reader.commit_handle().unwrap().commit(reader.position());
            got
        });
        ring.shutdown().await.unwrap();
        assert!(consumer.is_finished(), "the shutdown waited for the reader");
        assert_eq!(consumer.await.unwrap(), oracle);
        driver.await.unwrap().unwrap();
    });
    assert_eq!(durable_commit(&cfg, &disk), end_of(&oracle));
}

/// Consumers may commit their last records only once there is nothing more to read. A durable
/// reader must therefore end as soon as everything is durable and read: if it waited for the
/// shutdown to complete, the shutdown would wait for that commit until the timeout
#[test]
fn durable_readers_end_before_the_final_header() {
    for flushed in [false, true] {
        let cfg = shutdown_config(LONG);
        let disk = new_disk(&cfg);
        let mut oracle = Vec::new();
        runtime().block_on(async {
            let (ring, driver) = open(&cfg, &disk);
            let driver = spawn_local(driver.run());
            let durable = |name| ReaderOptions {
                visibility: Visibility::Durable,
                ..oldest(Some(name))
            };
            let mut sub = ring
                .handle()
                .subscribe(SubscribeOptions {
                    reader: durable("remote"),
                    ..Default::default()
                })
                .await
                .unwrap();
            let remote = spawn_local(async move {
                let (mut got, mut end) = (Vec::new(), 0);
                while let Some(event) = sub.recv().await {
                    let Event::Data(batch) = event else {
                        panic!("unexpected {event:?}");
                    };
                    got.extend(batch.records().map(|r| (r.pos, r.data.to_vec())));
                    end = batch.end_pos();
                }
                sub.commit(end);
                got
            });
            let mut reader = ring.reader(durable("local")).unwrap();
            let local = spawn_local(async move {
                let mut got = Vec::new();
                loop {
                    match reader.ready().await {
                        Err(ReadError::Closed) => break,
                        res => res.unwrap(),
                    }
                    while let Some(r) = reader.read_with(|r| (r.pos, r.data.to_vec())).unwrap() {
                        got.push(r);
                    }
                }
                reader.commit_handle().unwrap().commit(reader.position());
                got
            });

            fill(&ring, &mut oracle, 12).await;
            let end = ring.write_pos();
            if flushed {
                ring.flush().await.unwrap();
                // the readers are waiting for more
                while ring.monitor().readers().iter().any(|r| r.pos < end) {
                    yield_now().await;
                }
            }
            assert_eq!(ring.durable_pos() == end, flushed);
            tokio::time::timeout(TEST_TIMEOUT, ring.shutdown())
                .await
                .expect("the shutdown and the readers waited for each other")
                .unwrap();
            assert_eq!(remote.await.unwrap(), oracle);
            assert_eq!(local.await.unwrap(), oracle);
            driver.await.unwrap().unwrap();
        });
        let ring = SimRing::open(cfg.clone(), disk.crash(&mut SimRng::new(0))).unwrap();
        for slot in ring.core.reader_slots() {
            assert_eq!(slot.committed, end_of(&oracle));
        }
    }
}

/// Fills 6 segments, appends a short record, then stalls after moving to the next segment: only
/// padding is between the last record and the write position
async fn stall_after_padding(ring: &Ring, oracle: &mut Records) {
    fill(ring, oracle, 6).await;
    let p = payload(6, 100);
    oracle.push((ring.append(&p).await.unwrap(), p));
    ring.flush().await.unwrap();
    let full = ring.try_append(&payload(7, MAX_PAYLOAD));
    assert!(matches!(full, Err(AppendError::Full)));
    assert_eq!(ring.write_pos(), 7 * u64::from(S));
    assert!(end_of(oracle) < ring.write_pos());
}

/// Padding after the last committed record is not waited for, even while a commit handle is
/// alive. Nor after a restart with nothing appended, when the header only has the position after
/// the padding
#[test]
fn padding_is_not_waited_for() {
    for warm in [0, 3] {
        let mut cfg = config(4, 16, 1);
        cfg.shutdown_timeout = LONG;
        cfg.warm_segments = warm;
        let disk = new_disk(&cfg);
        let mut oracle = Vec::new();
        for restarted in [false, true] {
            runtime().block_on(async {
                let (ring, driver) = open(&cfg, &disk);
                let driver = spawn_local(driver.run());
                let mut reader = ring
                    .reader(ReaderOptions {
                        start: StartAt::Committed,
                        ..oldest(Some("held"))
                    })
                    .unwrap();
                if restarted {
                    let loaded = u64::from(warm + 1) * u64::from(S);
                    assert_eq!(ring.mem_low(), ring.write_pos() - loaded);
                    assert_eq!(reader.position(), end_of(&oracle));
                    let write = ring.write_pos();
                    assert_eq!(read_to(&mut reader, write).await, []);
                } else {
                    stall_after_padding(&ring, &mut oracle).await;
                    reader.commit_handle().unwrap().commit(end_of(&oracle));
                }
                tokio::time::timeout(TEST_TIMEOUT, ring.shutdown())
                    .await
                    .expect("the shutdown waited for padding to be committed")
                    .unwrap();
                driver.await.unwrap().unwrap();
                drop(reader);
            });
            assert_eq!(durable_commit(&cfg, &disk), end_of(&oracle));
        }
    }
}

/// With padding at the end too, a record that is not committed is waited for
#[test]
fn record_before_padding_is_waited_for() {
    let timeout = Duration::from_millis(200);
    let mut cfg = config(4, 16, 1);
    cfg.shutdown_timeout = timeout;
    let disk = new_disk(&cfg);
    let mut oracle = Vec::new();
    for restarted in [false, true] {
        runtime().block_on(async {
            let (ring, driver) = open(&cfg, &disk);
            let driver = spawn_local(driver.run());
            let reader = ring.reader(oldest(Some("behind"))).unwrap();
            if !restarted {
                stall_after_padding(&ring, &mut oracle).await;
                let last = oracle.last().unwrap().0;
                reader.commit_handle().unwrap().commit(last);
            }
            let start = Instant::now();
            ring.shutdown().await.unwrap();
            assert!(start.elapsed() >= timeout, "did not wait");
            driver.await.unwrap().unwrap();
        });
        assert_eq!(durable_commit(&cfg, &disk), oracle.last().unwrap().0);
    }
}

/// `commit` takes any position: one that is not a record boundary must not panic the driver
#[test]
fn commits_of_invalid_positions_do_not_panic() {
    let seg = u64::from(S);
    // before the memory window, not aligned, in the last bytes of a segment, after the end
    for pos in [8, 6 * seg + 4, 7 * seg - 1, 7 * seg + 8, u64::MAX] {
        let mut cfg = config(4, 16, 1);
        cfg.shutdown_timeout = Duration::from_millis(20);
        let disk = new_disk(&cfg);
        runtime().block_on(async {
            let (ring, driver) = open(&cfg, &disk);
            let driver = spawn_local(driver.run());
            let reader = ring.reader(oldest(Some("invalid"))).unwrap();
            stall_after_padding(&ring, &mut Vec::new()).await;
            assert!(ring.mem_low() > 8);
            reader.commit_handle().unwrap().commit(pos);
            ring.shutdown().await.unwrap();
            driver.await.unwrap().unwrap();
        });
    }
}

/// A named reader that does not commit holds the shutdown back until `shutdown_timeout`, and
/// its commit stays where it was
#[test]
fn wait_ends_at_the_timeout() {
    let cfg = shutdown_config(Duration::from_millis(200));
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let _idle = ring.reader(oldest(Some("idle"))).unwrap();
        fill(&ring, &mut Vec::new(), 4).await;
        let start = Instant::now();
        tokio::time::timeout(LONG, ring.shutdown())
            .await
            .expect("the shutdown did not end at the timeout")
            .unwrap();
        assert!(start.elapsed() >= Duration::from_millis(200));
        driver.await.unwrap().unwrap();
    });
    assert_eq!(durable_commit(&cfg, &disk), 0);
}

/// Dropping the named reader ends the wait at once
#[test]
fn dropping_the_reader_ends_the_wait() {
    let cfg = shutdown_config(LONG);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let idle = ring.reader(oldest(Some("idle"))).unwrap();
        fill(&ring, &mut Vec::new(), 4).await;
        spawn_local(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            drop(idle);
        });
        let start = Instant::now();
        ring.shutdown().await.unwrap();
        assert!(start.elapsed() < LONG / 2, "waited {:?}", start.elapsed());
        driver.await.unwrap().unwrap();
    });
}

/// Unnamed readers are not waited for, and a zero timeout does not wait at all
#[test]
fn what_is_not_waited_for() {
    for (named, timeout) in [(false, LONG), (true, Duration::ZERO)] {
        let cfg = shutdown_config(timeout);
        let disk = new_disk(&cfg);
        runtime().block_on(async {
            let (ring, driver) = open(&cfg, &disk);
            let driver = spawn_local(driver.run());
            let _reader = ring.reader(oldest(named.then_some("r"))).unwrap();
            fill(&ring, &mut Vec::new(), 4).await;
            let start = Instant::now();
            ring.shutdown().await.unwrap();
            assert!(start.elapsed() < LONG / 2, "waited {:?}", start.elapsed());
            driver.await.unwrap().unwrap();
        });
    }
}
