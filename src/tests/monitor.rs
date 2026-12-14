//! RingMonitor: positions observed from other threads.

use std::time::Duration;

use tokio::task::spawn_local;

use super::ring::{config, new_disk, open, runtime};
use super::{MAX_PAYLOAD, payload};
use crate::config::Config;
use crate::io::sim::SimDisk;
use crate::monitor::{ReaderPosition, RingMonitor};
use crate::reader::{LagPolicy, ReaderOptions, StartAt};
use crate::ring::Ring;

const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<RingMonitor>();
};

/// The positions as another thread sees them
fn observe(monitor: &RingMonitor) -> [u64; 4] {
    let monitor = monitor.clone();
    std::thread::spawn(move || {
        [
            monitor.write_pos(),
            monitor.durable_pos(),
            monitor.tail(),
            monitor.mem_low(),
        ]
    })
    .join()
    .unwrap()
}

fn positions(ring: &Ring) -> [u64; 4] {
    [
        ring.write_pos(),
        ring.durable_pos(),
        ring.tail(),
        ring.mem_low(),
    ]
}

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

fn named(name: &str, start: StartAt) -> ReaderOptions {
    ReaderOptions {
        start,
        name: Some(name.into()),
        ..Default::default()
    }
}

/// With M = 2 and D = 5 the ring wraps both the memory and the disk, so every position moves
#[test]
fn positions_follow_the_ring() {
    let cfg = config(2, 5, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let monitor = ring.monitor();
        assert_eq!(observe(&monitor), [0; 4]);
        ring.try_append(&[1; 100]).unwrap();
        assert_eq!(observe(&monitor), positions(ring));
        for i in 0..12 {
            ring.append(&payload(i, MAX_PAYLOAD)).await.unwrap();
            assert_eq!(observe(&monitor), positions(ring));
        }
        ring.flush().await.unwrap();
        let seen = observe(&monitor);
        assert_eq!(seen, positions(ring));
        assert!(
            seen[2] > 0 && seen[3] > seen[2],
            "tail and mem_low moved: {seen:?}"
        );
    });
}

#[test]
fn positions_are_published_after_recovery() {
    let cfg = config(2, 5, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        for i in 0..6 {
            ring.append(&payload(i, MAX_PAYLOAD)).await.unwrap();
        }
    });
    with_ring(&cfg, &disk, async |ring| {
        assert!(ring.write_pos() > 0);
        assert_eq!(observe(&ring.monitor()), positions(ring));
    });
}

#[test]
fn named_reader_positions() {
    let mut cfg = config(4, 11, 2);
    cfg.flush_interval = Duration::from_millis(5);
    let disk = new_disk(&cfg);
    let committed = with_ring(&cfg, &disk, async |ring| {
        let monitor = ring.monitor();
        let mut reader = ring.reader(named("a", StartAt::Oldest)).unwrap();
        let _anonymous = ring.reader(ReaderOptions::default()).unwrap();
        for len in [100, 200, 300] {
            ring.try_append(&payload(0, len)).unwrap();
        }
        let next = reader.read_with(|r| r.next_pos()).unwrap().unwrap();
        reader.commit_handle().unwrap().commit(next);
        reader.read_with(|_| ()).unwrap().unwrap();
        let pos = reader.position();
        assert_eq!(
            monitor.readers(),
            [ReaderPosition {
                name: "a".into(),
                pos,
                committed: next
            }]
        );
        next
    });

    // until the reader is created again, its position is the commit
    with_ring(&cfg, &disk, async |ring| {
        let monitor = ring.monitor();
        let expected = |pos| ReaderPosition {
            name: "a".into(),
            pos,
            committed,
        };
        assert_eq!(monitor.readers(), [expected(committed)]);
        let mut reader = ring.reader(named("a", StartAt::Latest)).unwrap();
        assert_eq!(monitor.readers(), [expected(ring.write_pos())]);
        reader.seek(0).unwrap();
        assert_eq!(monitor.readers(), [expected(0)]);
    });
}

/// A lossy reader that skips ahead publishes its new position
#[test]
fn lagged_reader_position_is_published() {
    let cfg = config(2, 5, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let monitor = ring.monitor();
        let mut reader = ring
            .reader(ReaderOptions {
                lag_policy: LagPolicy::Oldest { slack_segments: 0 },
                ..named("slow", StartAt::Oldest)
            })
            .unwrap();
        for i in 0..6 {
            ring.append(&payload(i, MAX_PAYLOAD)).await.unwrap();
        }
        assert!(reader.read_with(|_| ()).is_err());
        assert!(ring.tail() > 0);
        assert_eq!(monitor.readers()[0].pos, ring.tail());
    });
}
