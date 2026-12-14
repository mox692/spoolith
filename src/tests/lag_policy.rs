//! Where a lossy reader resumes after it lagged, and the guard near tail.

use std::pin::pin;
use std::task::{Context, Poll, Waker};

use tokio::task::spawn_local;

use super::ring::{config, new_disk, runtime};
use super::{MAX_PAYLOAD, Records, S, payload};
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

/// One record per segment
async fn fill(ring: &Ring, oracle: &mut Records, segments: usize) {
    for _ in 0..segments {
        let p = payload(oracle.len() as u64, MAX_PAYLOAD);
        oracle.push((ring.append(&p).await.unwrap(), p));
    }
}

fn reader(ring: &Ring, lag_policy: LagPolicy) -> Reader {
    ring.reader(ReaderOptions {
        start: StartAt::Oldest,
        lag_policy,
        ..Default::default()
    })
    .unwrap()
}

fn read_one(reader: &mut Reader) -> Result<Option<(u64, Vec<u8>)>, ReadError> {
    reader.read_with(|r| (r.pos, r.data.to_vec()))
}

#[test]
fn each_policy_resumes_at_its_position() {
    let cfg = config(2, 16, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver, _reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        fill(&ring, &mut Vec::new(), 20).await;
        let (tail, mem_low, write) = (ring.tail(), ring.mem_low(), ring.write_pos());
        assert!(tail > 0 && tail + 3 * SEG < mem_low);
        let cases = [
            (LagPolicy::Oldest { slack_segments: 0 }, tail),
            (LagPolicy::Oldest { slack_segments: 3 }, tail + 3 * SEG),
            // at most mem_low
            (
                LagPolicy::Oldest {
                    slack_segments: 100,
                },
                mem_low,
            ),
            (LagPolicy::Hot, mem_low),
            (LagPolicy::Latest, write),
        ];
        for (policy, target) in cases {
            let mut r = reader(&ring, policy);
            r.seek(0).unwrap();
            assert_eq!(
                read_one(&mut r),
                Err(ReadError::Lagged {
                    skipped_bytes: target
                }),
                "{policy:?}"
            );
            assert_eq!(r.position(), target, "{policy:?}");
        }
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// A reader does not read from disk within `cold_guard_segments` of tail: it lags without
/// issuing a read, past the guard even if its slack is smaller
#[test]
fn guard_near_tail() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_guard_segments = 3;
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver, reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut oracle = Vec::new();
        fill(&ring, &mut oracle, 20).await;
        let tail = ring.tail();

        // `Oldest` starts past the guard
        let fresh = reader(&ring, LagPolicy::Hot);
        assert_eq!(fresh.position(), tail + 3 * SEG);

        let mut r = reader(&ring, LagPolicy::Oldest { slack_segments: 1 });
        r.seek(tail).unwrap();
        // ready resolves at once, without a read from disk: the read lags
        {
            let ready = pin!(r.ready());
            let poll = ready.poll(&mut Context::from_waker(Waker::noop()));
            assert_eq!(poll, Poll::Ready(Ok(())));
        }
        assert_eq!(
            read_one(&mut r),
            Err(ReadError::Lagged {
                skipped_bytes: 3 * SEG
            })
        );
        assert_eq!(reads.len(), 0, "no read within the guard");

        // past the guard it reads from disk
        assert_eq!(read_one(&mut r), Ok(None));
        assert!(reads.len() > 0);
        reads.run_all();
        let expected = oracle.iter().find(|o| o.0 == tail + 3 * SEG).unwrap();
        assert_eq!(read_one(&mut r).unwrap().as_ref(), Some(expected));
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// A chunk requested before tail came close is still used: the guard only stops new requests
#[test]
fn guard_keeps_a_requested_chunk() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_guard_segments = 3;
    cfg.cold_readahead = 1;
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver, reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut oracle = Vec::new();
        fill(&ring, &mut oracle, 20).await;
        let mut r = reader(&ring, LagPolicy::Hot);
        let pos = r.position();
        assert_eq!(read_one(&mut r), Ok(None));
        assert_eq!(reads.len(), 1);

        // tail moves one segment: the reader is now within the guard, with its chunk requested
        fill(&ring, &mut oracle, 1).await;
        assert!(pos < ring.tail() + 3 * SEG && pos >= ring.tail());
        reads.run_all();
        let expected = oracle.iter().find(|o| o.0 == pos).unwrap();
        assert_eq!(read_one(&mut r).unwrap().as_ref(), Some(expected));
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// Before the first lap, the writer is not close to overtaking anything: a reader at 0 reads
/// everything. The guard then grows by a segment at a time, and covers its full size before tail
/// first moves. With H = 14, segment 0 leaves the history when the writer enters segment 15
#[test]
fn guard_grows_before_the_first_lap() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_guard_segments = 3;
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver, reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut oracle = Vec::new();
        let mut late = reader(&ring, LagPolicy::Oldest { slack_segments: 0 });
        fill(&ring, &mut oracle, 12).await;
        assert_eq!(reader(&ring, LagPolicy::Hot).position(), 0);
        let mut got = Vec::new();
        while got.len() < oracle.len() {
            match read_one(&mut late).unwrap() {
                Some(r) => got.push(r),
                None => reads.run_all(),
            }
        }
        assert_eq!(got, oracle);

        for guarded in 1..=3 {
            fill(&ring, &mut oracle, 1).await;
            assert_eq!(ring.tail(), 0);
            assert_eq!(
                reader(&ring, LagPolicy::Hot).position(),
                guarded * SEG,
                "the writer is in segment {}",
                oracle.len() - 1
            );
            // the slack also counts from where tail is about to be, not from 0
            for (slack_segments, target) in [(0, guarded), (5, guarded + 2)] {
                let mut r = reader(&ring, LagPolicy::Oldest { slack_segments });
                r.seek(0).unwrap();
                assert_eq!(
                    read_one(&mut r),
                    Err(ReadError::Lagged {
                        skipped_bytes: target * SEG
                    })
                );
                assert_eq!(reads.len(), 0, "no read within the guard");
            }
        }
        fill(&ring, &mut oracle, 1).await;
        assert_eq!(ring.tail(), SEG);
        assert_eq!(reader(&ring, LagPolicy::Hot).position(), 4 * SEG);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// Reopened with a smaller R, and so a larger H, tail stays where it was until the writer has
/// used up the difference: nothing is close to being overtaken, though tail is not 0
#[test]
fn no_guard_while_the_recovered_tail_stays() {
    let mut cfg = config(8, 16, 4);
    cfg.cold_guard_segments = 3;
    let disk = new_disk(&cfg);
    let mut oracle = Vec::new();
    let tail = runtime().block_on(async {
        let (ring, driver, _reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        fill(&ring, &mut oracle, 20).await;
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
        ring.tail()
    });
    assert_eq!(tail, 8 * SEG);

    cfg.runway_segments = 1;
    cfg.max_flush_bytes = SEG;
    runtime().block_on(async {
        let (ring, driver, _reads) = open_held(&cfg, &disk);
        let driver = spawn_local(driver.run());
        assert_eq!(ring.tail(), tail);
        assert_eq!(reader(&ring, LagPolicy::Hot).position(), tail);
        // a reader that is behind tail loses only what is gone
        let mut r = reader(&ring, LagPolicy::Oldest { slack_segments: 0 });
        r.seek(0).unwrap();
        assert_eq!(
            read_one(&mut r),
            Err(ReadError::Lagged {
                skipped_bytes: tail
            })
        );
        // the guard is back before tail moves
        fill(&ring, &mut oracle, 1).await;
        assert_eq!(ring.tail(), tail);
        assert_eq!(reader(&ring, LagPolicy::Hot).position(), tail + SEG);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}
