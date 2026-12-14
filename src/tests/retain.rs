//! Readers that keep the records after their commit: the writer does not overwrite them, whether
//! a reader exists or not, and across restarts.

use std::collections::BTreeMap;
use std::io;
use std::time::Duration;

use tokio::task::{spawn_local, yield_now};

use super::ring::{config, new_disk, open, runtime};
use super::{MAX_PAYLOAD, Records, S, TEST_TIMEOUT, payload, read_to};
use crate::config::Config;
use crate::io::sim::{SimDisk, SimRng};
use crate::reader::{ReaderKind, ReaderOptions, StartAt, Visibility};
use crate::ring::{AppendError, Ring};

const SEG: u64 = S as u64;

/// H = 5: entering segment 6 moves tail to segment 1
fn retain_config() -> Config {
    config(2, 7, 1)
}

fn retaining(start: StartAt) -> ReaderOptions {
    ReaderOptions {
        kind: ReaderKind::Blocking,
        start,
        name: Some("r".into()),
        retain_uncommitted: true,
        ..Default::default()
    }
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

/// Appends records that fill a segment each until the writer cannot go on, although everything
/// is durable
async fn fill_until_full(ring: &Ring, oracle: &mut Records) {
    loop {
        let p = payload(oracle.len() as u64, MAX_PAYLOAD);
        let mut res = ring.try_append(&p);
        if res == Err(AppendError::Full) {
            ring.flush().await.unwrap();
            res = ring.try_append(&p);
        }
        match res {
            Ok(pos) => oracle.push((pos, p)),
            Err(e) => {
                assert_eq!(e, AppendError::Full);
                return;
            }
        }
        assert!(oracle.len() < 100, "the writer does not stop");
    }
}

async fn finishes<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(TEST_TIMEOUT, f)
        .await
        .expect("still stalled")
}

/// The reader reads everything, but only its commits let the writer go on. They come from
/// another thread, one segment at a time
#[test]
fn writer_waits_for_the_commit() {
    with_ring(
        &retain_config(),
        &new_disk(&retain_config()),
        async |ring| {
            let mut reader = ring.reader(retaining(StartAt::Committed)).unwrap();
            let mut oracle = Vec::new();
            for segment in 0..10 {
                fill_until_full(ring, &mut oracle).await;
                // segments up to 5 after the one of the commit
                assert_eq!(oracle.len(), segment + 6);
                assert_eq!(ring.tail(), segment as u64 * SEG);
                let end = ring.write_pos();
                read_to(&mut reader, end).await;
                assert_eq!(ring.try_append(&[1]), Err(AppendError::Full));

                let p = payload(oracle.len() as u64, MAX_PAYLOAD);
                let append = spawn_local({
                    let (ring, p) = (ring.clone(), p.clone());
                    async move { ring.append(&p).await.unwrap() }
                });
                for _ in 0..10 {
                    yield_now().await;
                }
                assert!(!append.is_finished());
                let handle = reader.commit_handle().unwrap();
                let pos = oracle[segment].0 + SEG;
                std::thread::spawn(move || handle.commit(pos));
                oracle.push((finishes(append).await.unwrap(), p));
            }
            // the shutdown need not wait for the rest
            drop(reader);
        },
    );
}

/// Without the option, reading on is enough, as before
#[test]
fn reading_is_enough_without_the_option() {
    with_ring(
        &retain_config(),
        &new_disk(&retain_config()),
        async |ring| {
            let mut reader = ring
                .reader(ReaderOptions {
                    retain_uncommitted: false,
                    ..retaining(StartAt::Committed)
                })
                .unwrap();
            let mut oracle = Vec::new();
            fill_until_full(ring, &mut oracle).await;
            let end = ring.write_pos();
            read_to(&mut reader, end).await;
            finishes(ring.append(&[1])).await.unwrap();
            drop(reader);
        },
    );
}

/// The records are kept after the reader is gone, and after restarts without one. Then the
/// reader gets all of them
#[test]
fn records_are_kept_without_a_reader() {
    for power_loss in [false, true] {
        let cfg = retain_config();
        let mut disk = new_disk(&cfg);
        let mut oracle = Vec::new();
        let crashed = with_ring(&cfg, &disk, async |ring| {
            let mut reader = ring.reader(retaining(StartAt::Committed)).unwrap();
            for i in 0..2 {
                let p = payload(i, MAX_PAYLOAD);
                oracle.push((ring.append(&p).await.unwrap(), p));
            }
            read_to(&mut reader, SEG).await;
            reader.commit_handle().unwrap().commit(SEG);
            read_to(&mut reader, 2 * SEG).await;
            drop(reader);
            fill_until_full(ring, &mut oracle).await;
            assert_eq!((oracle.len(), ring.tail()), (7, SEG));
            disk.crash(&mut SimRng::new(0))
        });
        if power_loss {
            disk = crashed;
        }
        for _ in 0..2 {
            with_ring(&cfg, &disk, async |ring| {
                assert_eq!(ring.monitor().readers()[0].committed, SEG);
                fill_until_full(ring, &mut oracle).await;
                assert_eq!((oracle.len(), ring.tail()), (7, SEG));
            });
        }
        with_ring(&cfg, &disk, async |ring| {
            let mut reader = ring.reader(retaining(StartAt::Committed)).unwrap();
            let end = ring.write_pos();
            assert_eq!(read_to(&mut reader, end).await, oracle[1..]);
            reader.commit_handle().unwrap().commit(end);
            finishes(ring.append(&[1])).await.unwrap();
            drop(reader);
        });
    }
}

/// A reader with the same name but without the option releases the records, also after a
/// restart. This and setting the option are saved without any data to flush
#[test]
fn another_reader_releases_the_records() {
    for kind in [ReaderKind::Blocking, ReaderKind::Lossy] {
        let mut cfg = retain_config();
        cfg.flush_interval = Duration::from_millis(1);
        let disk = new_disk(&cfg);
        let retained = |disk: &SimDisk| {
            let disk = disk.crash(&mut SimRng::new(0));
            let ring = super::SimRing::open(cfg.clone(), disk).unwrap();
            ring.core.reader_slots().first().map(|s| s.retain)
        };
        let saved = async |expected| {
            finishes(async {
                while retained(&disk) != Some(expected) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
        };
        let release = ReaderOptions {
            kind,
            retain_uncommitted: false,
            ..retaining(StartAt::Latest)
        };
        with_ring(&cfg, &disk, async |ring| {
            drop(ring.reader(retaining(StartAt::Committed)).unwrap());
            saved(true).await;
            fill_until_full(ring, &mut Vec::new()).await;
            let append = spawn_local({
                let ring = ring.clone();
                async move { ring.append(&[1]).await.unwrap() }
            });
            for _ in 0..10 {
                yield_now().await;
            }
            assert!(!append.is_finished());
            drop(ring.reader(release).unwrap());
            finishes(append).await.unwrap();
            saved(false).await;
        });
        with_ring(&cfg, &disk, async |ring| {
            for i in 0..20 {
                finishes(ring.append(&payload(i, MAX_PAYLOAD)))
                    .await
                    .unwrap();
            }
        });
    }
}

/// Where a reader starts is committed. Otherwise the writer would wait for a commit that cannot
/// come, because the reader has nothing to read
#[test]
fn starting_later_commits() {
    for start in [StartAt::Latest, StartAt::Oldest] {
        with_ring(
            &retain_config(),
            &new_disk(&retain_config()),
            async |ring| {
                // commits nothing, and tail passes its commit
                let lossy = ReaderOptions {
                    kind: ReaderKind::Lossy,
                    retain_uncommitted: false,
                    ..retaining(StartAt::Oldest)
                };
                drop(ring.reader(lossy).unwrap());
                for i in 0..10 {
                    ring.append(&payload(i, MAX_PAYLOAD)).await.unwrap();
                }
                assert!(ring.tail() > 0);
                let err = ring.reader(retaining(StartAt::Committed)).unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::NotFound);
                // the failed reader does not hold the writer
                finishes(ring.append(&payload(10, MAX_PAYLOAD)))
                    .await
                    .unwrap();

                let reader = ring.reader(retaining(start)).unwrap();
                let pos = reader.position();
                assert_eq!(reader.commit_handle().unwrap().committed(), pos);
                assert!(pos >= ring.tail());
                drop(reader);
                let reader = ring.reader(retaining(StartAt::Committed)).unwrap();
                assert_eq!(reader.position(), pos);
                // from the oldest record, the writer is a lap ahead already
                if start == StartAt::Latest {
                    finishes(ring.append(&payload(11, MAX_PAYLOAD)))
                        .await
                        .unwrap();
                }
                drop(reader);
            },
        );
    }
}

#[test]
fn invalid_options_are_rejected() {
    with_ring(
        &retain_config(),
        &new_disk(&retain_config()),
        async |ring| {
            let lossy = ReaderOptions {
                kind: ReaderKind::Lossy,
                ..retaining(StartAt::Oldest)
            };
            let unnamed = ReaderOptions {
                name: None,
                ..retaining(StartAt::Oldest)
            };
            for opts in [lossy, unnamed] {
                let err = ring.reader(opts).unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
            }
            // a name in use fails before anything changes
            let live = ring.reader(retaining(StartAt::Oldest)).unwrap();
            let other = ReaderOptions {
                retain_uncommitted: false,
                ..retaining(StartAt::Latest)
            };
            let err = ring.reader(other).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
            drop(live);
            fill_until_full(ring, &mut Vec::new()).await;
            assert_eq!(ring.tail(), 0);
        },
    );
}

/// A larger R leaves less history. Opening fails instead of dropping retained records, and the
/// file can still be opened with the old R
#[test]
fn larger_runway_must_keep_the_records() {
    let small = config(4, 10, 1);
    let mut large = config(4, 10, 3);
    large.max_flush_bytes = SEG;
    let disk = new_disk(&small);
    let mut oracle = Vec::new();
    with_ring(&small, &disk, async |ring| {
        drop(ring.reader(retaining(StartAt::Oldest)).unwrap());
        fill_until_full(ring, &mut oracle).await;
        assert_eq!((oracle.len(), ring.tail()), (9, 0));
    });
    let err = Ring::with_storage(&large, disk.storage()).err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    with_ring(&small, &disk, async |ring| {
        let mut reader = ring.reader(retaining(StartAt::Committed)).unwrap();
        let end = ring.write_pos();
        assert_eq!(read_to(&mut reader, end).await, oracle);
        // 2 segments less of history
        reader.commit_handle().unwrap().commit(2 * SEG);
        drop(reader);
    });
    with_ring(&large, &disk, async |ring| {
        assert_eq!(ring.tail(), 2 * SEG);
        let mut reader = ring.reader(retaining(StartAt::Committed)).unwrap();
        let end = ring.write_pos();
        assert_eq!(read_to(&mut reader, end).await, oracle[2..]);
        drop(reader);
    });
}

/// Random appends, reads, commits and power losses, with and without a reader. After each power
/// loss, every durable record after the commit must still be there
#[test]
fn nothing_uncommitted_is_lost_at_random() {
    let (seeds, rounds) = if cfg!(miri) { (1, 4) } else { (20, 20) };
    let (mut stalls, mut uncommitted) = (0, 0);
    for seed in 0..seeds {
        let mut rng = SimRng::new(seed);
        let mut cfg = retain_config();
        cfg.flush_interval = Duration::from_millis(1);
        let mut disk = new_disk(&cfg);
        let mut oracle: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        // the commit and the durable position are at least this after a power loss
        let (mut min_commit, mut min_head, mut max_commit) = (0, 0, 0);
        with_ring(&cfg, &disk, async |ring| {
            drop(ring.reader(retaining(StartAt::Oldest)).unwrap());
            // saves the slot
            let p = payload(0, 16);
            oracle.insert(ring.append(&p).await.unwrap(), p);
            min_head = ring.flush().await.unwrap();
        });
        for round in 0..rounds {
            disk = runtime().block_on(async {
                let (ring, driver) = open(&cfg, &disk);
                let driver = spawn_local(driver.run());
                let (tail, head) = (ring.tail(), ring.write_pos());
                let commit = ring.monitor().readers()[0].committed;
                assert!(
                    tail <= commit && min_commit <= commit && commit <= max_commit,
                    "seed {seed}, round {round}: tail={tail}, commit={commit} of {min_commit}..={max_commit}"
                );
                assert!(min_head <= head);
                oracle.retain(|&pos, _| pos < head);
                max_commit = commit;

                // in some runs, nobody reads
                let mut reader = None;
                if rng.below(3) > 0 {
                    let mut r = ring
                        .reader(ReaderOptions {
                            visibility: Visibility::Durable,
                            ..retaining(StartAt::Committed)
                        })
                        .unwrap();
                    let expected: Records = oracle
                        .range(commit..)
                        .map(|(pos, data)| (*pos, data.clone()))
                        .collect();
                    uncommitted += expected.len();
                    let got = if commit < head {
                        read_to(&mut r, head).await
                    } else {
                        Vec::new()
                    };
                    assert_eq!(got, expected, "seed {seed}, round {round}");
                    reader = Some(r);
                }
                let ends: Vec<u64> = oracle.keys().copied().filter(|&p| p > commit).collect();
                let mut next_commits = ends.into_iter();
                for _ in 0..rng.below(40) {
                    match rng.below(8) {
                        0..5 => {
                            let len = 16 + rng.below(MAX_PAYLOAD as u64 - 16) as usize;
                            let p = payload(rng.next_u64(), len);
                            let mut res = ring.try_append(&p);
                            if res == Err(AppendError::Full) {
                                ring.flush().await.unwrap();
                                res = ring.try_append(&p);
                            }
                            match res {
                                Ok(pos) => drop(oracle.insert(pos, p)),
                                Err(_) => stalls += 1,
                            }
                        }
                        5 => {
                            if let (Some(r), Some(pos)) = (&reader, next_commits.next()) {
                                r.commit_handle().unwrap().commit(pos);
                                max_commit = pos;
                            }
                        }
                        6 => tokio::time::sleep(Duration::from_millis(1)).await,
                        _ => yield_now().await,
                    }
                }
                // everything that is known to be on disk at this point
                min_head = ring.durable_pos();
                min_commit = commit;
                // while a flush may be running
                let crashed = disk.crash(&mut rng);
                drop(reader);
                ring.shutdown().await.unwrap();
                driver.await.unwrap().unwrap();
                crashed
            });
        }
    }
    if !cfg!(miri) {
        assert!(stalls > 100 && uncommitted > 1000, "{stalls} {uncommitted}");
    }
}
