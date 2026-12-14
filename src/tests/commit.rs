//! Named readers: committed positions persisted in the header.

use std::io;
use std::time::Duration;

use tokio::task::spawn_local;

use super::ring::{config, new_disk, open, runtime};
use super::{MAX_PAYLOAD, Records, SimRing, TEST_TIMEOUT, payload, read_to};
use crate::config::Config;
use crate::io::sim::{SimDisk, SimRng};
use crate::reader::{Reader, ReaderKind, ReaderOptions, StartAt};
use crate::ring::{ReadError, Ring};

fn named(name: &str, start: StartAt) -> ReaderOptions {
    ReaderOptions {
        start,
        name: Some(name.into()),
        ..Default::default()
    }
}

/// Commits must reach the disk on their own, so the interval has to be short
fn commit_config() -> Config {
    let mut cfg = config(4, 11, 2);
    cfg.flush_interval = Duration::from_millis(5);
    cfg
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

/// The committed position of `name` that survives a power loss now
fn durable_commit(cfg: &Config, disk: &SimDisk, name: &str) -> Option<u64> {
    let ring = SimRing::open(cfg.clone(), disk.crash(&mut SimRng::new(0))).unwrap();
    let slots = ring.core.reader_slots();
    slots
        .iter()
        .find(|s| {
            s.name.starts_with(name.as_bytes()) && s.name[name.len()..].iter().all(|&b| b == 0)
        })
        .map(|s| s.committed)
}

/// Runs `f` on a ring over `disk` and shuts it down cleanly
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

#[test]
fn committed_reader_resumes_after_restart() {
    let cfg = commit_config();
    let disk = new_disk(&cfg);
    let mut oracle = Vec::new();
    let committed = with_ring(&cfg, &disk, async |ring| {
        let mut reader = ring.reader(named("indexer", StartAt::Oldest)).unwrap();
        append_all(ring, &mut oracle, [100, 200, 300, 400]);
        let next = reader.read_with(|r| r.next_pos()).unwrap().unwrap();
        let next = reader
            .read_with(|r| r.next_pos())
            .unwrap()
            .unwrap()
            .max(next);
        reader.commit_handle().unwrap().commit(next);
        next
    });
    assert_eq!(durable_commit(&cfg, &disk, "indexer"), Some(committed));

    with_ring(&cfg, &disk, async |ring| {
        let mut reader = ring.reader(named("indexer", StartAt::Committed)).unwrap();
        assert_eq!(reader.position(), committed);
        assert_eq!(read_all(&mut reader), oracle[2..]);
    });
}

/// A commit made on another thread, with no data to flush, is persisted by a header-only flush
#[test]
fn commit_from_another_thread_is_flushed() {
    let cfg = commit_config();
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut reader = ring.reader(named("remote", StartAt::Oldest)).unwrap();
        let mut oracle = Vec::new();
        append_all(ring, &mut oracle, [100, 200]);
        ring.flush().await.unwrap();
        let end = read_all(&mut reader).last().unwrap().0 + 208;
        assert_eq!(end, ring.write_pos());
        assert_eq!(durable_commit(&cfg, &disk, "remote"), Some(0));

        let handle = reader.commit_handle().unwrap();
        std::thread::spawn(move || handle.commit(end))
            .join()
            .unwrap();
        tokio::time::timeout(TEST_TIMEOUT, async {
            while durable_commit(&cfg, &disk, "remote") != Some(end) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the commit was not flushed");
    });
}

#[test]
fn commits_never_move_backwards() {
    let cfg = commit_config();
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let reader = ring.reader(named("r", StartAt::Latest)).unwrap();
        let handle = reader.commit_handle().unwrap();
        append_all(ring, &mut Vec::new(), [100, 200]);
        handle.commit(216);
        handle.commit(108);
        assert_eq!(handle.committed(), 216);
    });
}

/// Within a run, a new reader with the same name resumes at the commit of the previous one
#[test]
fn recreated_reader_resumes_at_commit() {
    let cfg = commit_config();
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut oracle = Vec::new();
        append_all(ring, &mut oracle, [100, 200, 300]);
        // a name that was never committed starts at the oldest record
        let mut reader = ring.reader(named("r", StartAt::Committed)).unwrap();
        assert_eq!(reader.position(), ring.mem_low());
        let next = reader.read_with(|r| r.next_pos()).unwrap().unwrap();
        reader.commit_handle().unwrap().commit(next);
        drop(reader);
        let mut reader = ring.reader(named("r", StartAt::Committed)).unwrap();
        assert_eq!(read_all(&mut reader), oracle[1..]);
    });
}

#[test]
fn invalid_names_are_rejected() {
    let cfg = commit_config();
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let invalid = |opts| ring.reader(opts).map(drop).unwrap_err().kind();
        let live = ring.reader(named("a", StartAt::Latest)).unwrap();
        assert_eq!(
            invalid(named("a", StartAt::Latest)),
            io::ErrorKind::InvalidInput
        );
        drop(live);
        ring.reader(named("a", StartAt::Latest)).unwrap();

        assert_eq!(
            invalid(named("", StartAt::Latest)),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            invalid(named(&"x".repeat(33), StartAt::Latest)),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            invalid(named("a\0", StartAt::Latest)),
            io::ErrorKind::InvalidInput
        );
        let unnamed = ReaderOptions {
            start: StartAt::Committed,
            ..Default::default()
        };
        assert_eq!(invalid(unnamed), io::ErrorKind::InvalidInput);

        // "a" already has a slot, so 63 more fit
        for i in 0..63 {
            ring.reader(named(&format!("r{i}"), StartAt::Latest))
                .unwrap();
        }
        assert_eq!(
            invalid(named("one too many", StartAt::Latest)),
            io::ErrorKind::InvalidInput
        );
    });
}

/// After a restart only the current segment is in memory. Both kinds of reader resume at an
/// older commit from disk. Once tail has passed the commit, the records are gone: a blocking
/// reader cannot be created there, and a lossy one lags
#[test]
fn commit_older_than_memory_window() {
    let cfg = commit_config();
    let disk = new_disk(&cfg);
    let mut oracle = Vec::new();
    with_ring(&cfg, &disk, async |ring| {
        let mut reader = ring.reader(named("r", StartAt::Oldest)).unwrap();
        for i in 0..3 {
            let p = payload(i, MAX_PAYLOAD);
            oracle.push((ring.append(&p).await.unwrap(), p));
        }
        let next = reader.read_with(|r| r.next_pos()).unwrap().unwrap();
        reader.commit_handle().unwrap().commit(next);
    });

    with_ring(&cfg, &disk, async |ring| {
        assert!(ring.mem_low() > 4096);
        let mut blocking = ring.reader(blocking_named("r")).unwrap();
        assert_eq!(blocking.position(), 4096);
        assert_eq!(read_to(&mut blocking, ring.write_pos()).await, oracle[1..]);
        drop(blocking);
        let mut lossy = ring.reader(named("r", StartAt::Committed)).unwrap();
        assert_eq!(lossy.position(), 4096);
        assert_eq!(read_to(&mut lossy, ring.write_pos()).await, oracle[1..]);
    });

    with_ring(&cfg, &disk, async |ring| {
        // no reader holds the writer: tail passes the commit
        for i in 0..12 {
            ring.append(&payload(i, MAX_PAYLOAD)).await.unwrap();
        }
        assert!(ring.tail() > 4096);
        assert_eq!(
            ring.reader(blocking_named("r")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        let mut lossy = ring.reader(named("r", StartAt::Committed)).unwrap();
        assert!(matches!(
            lossy.read_with(|_| ()),
            Err(ReadError::Lagged { .. })
        ));
    });
}

/// A blocking reader holds the writer back by what it has read, not by what it has committed, so
/// tail can pass its commit. After a restart, it must not resume at tail as if nothing was lost.
/// It can go on from the oldest record under the same name
#[test]
fn restart_after_tail_passed_the_commit() {
    for power_loss in [false, true] {
        let cfg = commit_config();
        let disk = new_disk(&cfg);
        let mut oracle = Vec::new();
        let crashed = with_ring(&cfg, &disk, async |ring| {
            let mut reader = ring.reader(blocking_named("r")).unwrap();
            for i in 0..14 {
                let p = payload(i, MAX_PAYLOAD);
                oracle.push((ring.append(&p).await.unwrap(), p));
                let next = reader.read_with(|r| r.next_pos()).unwrap().unwrap();
                if i == 0 {
                    reader.commit_handle().unwrap().commit(next);
                }
            }
            ring.flush().await.unwrap();
            assert!(ring.tail() > 4096);
            disk.crash(&mut SimRng::new(0))
        });
        let disk = if power_loss { crashed } else { disk };

        let end = with_ring(&cfg, &disk, async |ring| {
            let tail = ring.tail();
            assert!(tail > 4096);
            assert_eq!(ring.monitor().readers()[0].committed, 4096);
            assert_eq!(
                ring.reader(blocking_named("r")).unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
            let mut lossy = ring.reader(named("r", StartAt::Committed)).unwrap();
            let Err(ReadError::Lagged { skipped_bytes }) = lossy.read_with(|_| ()) else {
                panic!("the loss was not reported");
            };
            assert_eq!(lossy.position() - skipped_bytes, 4096);
            drop(lossy);

            let mut reader = ring
                .reader(ReaderOptions {
                    start: StartAt::Oldest,
                    ..blocking_named("r")
                })
                .unwrap();
            assert_eq!(reader.position(), tail);
            let end = ring.write_pos();
            let left: Vec<_> = oracle.iter().filter(|r| r.0 >= tail).cloned().collect();
            assert_eq!(read_to(&mut reader, end).await, left);
            reader.commit_handle().unwrap().commit(end);
            end
        });

        with_ring(&cfg, &disk, async |ring| {
            let reader = ring.reader(blocking_named("r")).unwrap();
            assert_eq!(reader.position(), end);
        });
    }
}

fn blocking_named(name: &str) -> ReaderOptions {
    ReaderOptions {
        kind: ReaderKind::Blocking,
        ..named(name, StartAt::Committed)
    }
}
