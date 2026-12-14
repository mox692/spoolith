//! With a reader: an uploader on another thread gets every record, while the writer laps the disk.
//!
//! ```text
//!  producer ──channel──▶ ring thread ──▶ flush thread ──▶ file
//!                           │                              │ if the reader is behind
//!                           └── reader ◀───────────────────┘
//!                                 └──subscription──▶ uploader thread, which commits
//! ```

use std::time::Duration;

use spoolith::{Config, Visibility};

use crate::harness::checker::{Checker, Summary};
use crate::harness::disk::verify_disk;
use crate::harness::record::{Lengths, Records};
use crate::harness::ring::{Pace, Stats, Stop, Written, write_and_consume};
use crate::harness::uploader::{Delay, UPLOADER, Uploader, Uploads};
use crate::harness::watchdog::Scenario;
use crate::harness::{BIG_SEGMENTS, MEDIUM, ODD, SMALL, Shape, watchdog};

const KIB: usize = 1 << 10;
const MIB: u64 = 1 << 20;

/// Writes at least `bytes` to a new file. The uploader must get exactly what was written, in
/// order, and its last commit must be on disk.
fn upload(
    ctx: &Scenario,
    cfg: &Config,
    lengths: Lengths,
    bytes: u64,
    pace: Pace,
    uploader: Uploader,
) -> (Stats, Uploads) {
    ctx.stage(format!("{lengths:?} {pace:?} {uploader:?}"));
    let seed = ctx.seed;
    let records = Records { seed, lengths };
    let mut written = Written::new(records, cfg.segment_size);
    written.retain = uploader.retain;
    let count = records.count_for(bytes);
    let stop = Stop::Records(count);
    let checker = Checker::new(records, cfg.segment_size.into(), (0, 0), None);
    let (stats, (checker, uploads)) =
        write_and_consume(ctx, cfg, &mut written, stop, pace, |handle, subscribed| {
            uploader.run(ctx, checker, handle, subscribed)
        });
    let all = Summary {
        received: count,
        ..Summary::default()
    };
    assert_eq!(checker.finish(count, &written.index), Ok(all));

    let verified = verify_disk(ctx, cfg, &written).unwrap();
    let [reader] = &verified.readers[..] else {
        panic!("not one reader: {verified:?}");
    };
    assert_eq!(
        (reader.name.as_str(), reader.committed),
        (UPLOADER, written.end),
        "the last commit is not on disk"
    );
    println!(
        "{} MiB, {count} records; {stats:?} {uploads:?}",
        written.end / MIB
    );
    std::fs::remove_file(&cfg.path).unwrap();
    (stats, uploads)
}

pub fn config(ctx: &Scenario, shape: Shape) -> Config {
    let mut cfg = shape.config(&ctx.path("ring"));
    // the uploader can have about a lap left to upload when the ring shuts down
    cfg.shutdown_timeout = Duration::from_secs(60);
    cfg
}

pub fn each_length(shape: Shape) -> [Lengths; 2] {
    let max_payload = shape.max_payload();
    [
        Lengths::Uniform { min: 16, max: 1000 },
        Lengths::Edges { max_payload },
    ]
}

/// The furthest the writer can be ahead of a reader that still reads from memory. The next record
/// and the padding before it take less than 2 segments more.
fn within_memory(shape: Shape) -> u64 {
    u64::from(shape.memory_segments - 3) * u64::from(shape.segment_size)
}

/// The writer stays close to the reader, so the uploader keeps up: the reader reads only from
/// memory, and the writer never waits for it.
fn fast_uploader(shape: Shape, visibility: Visibility, change: fn(&mut Config)) {
    watchdog::run(move |ctx| {
        let mut not_durable = 0;
        for lengths in each_length(shape) {
            let uploader = Uploader {
                visibility,
                retain: false,
                // never reached, so it uploads because it does not wait any longer
                max_bytes: usize::MAX,
                linger: Some(Duration::from_millis(5)),
                delay: Delay::Fixed(Duration::ZERO),
                max_batch_bytes: 64 * KIB,
                capacity: 4,
            };
            let mut cfg = config(ctx, shape);
            change(&mut cfg);
            let pace = Pace::Follow(within_memory(shape));
            let bytes = 10 * shape.disk_bytes();
            let (stats, uploads) = upload(ctx, &cfg, lengths, bytes, pace, uploader);
            assert_eq!(
                (stats.reader_waits, uploads.cold),
                (0, 0),
                "the uploader did not keep up: {stats:?} {uploads:?}"
            );
            assert!(uploads.hot > 0 && uploads.lingered > 0, "{uploads:?}");
            not_durable += uploads.not_durable;
        }
        // not for each kind of length: with large records, the reader may only get to run while
        // the writer waits for a flush
        assert_eq!(not_durable > 0, visibility == Visibility::Written);
    });
}

#[test]
fn fast_uploader_small() {
    fast_uploader(SMALL, Visibility::Durable, |_| {});
}

#[test]
fn fast_uploader_medium() {
    fast_uploader(MEDIUM, Visibility::Durable, |_| {});
}

/// A `Written` reader does not wait for flushes, which are rare here
#[test]
fn fast_uploader_written() {
    fast_uploader(MEDIUM, Visibility::Written, |cfg| {
        cfg.flush_threshold = u64::MAX;
        cfg.flush_interval = Duration::from_millis(50);
    });
}

/// The writer is not slowed down, and the uploader is so slow that it is about a lap behind: it
/// reads from disk, and the writer has to wait for it.
fn slow_uploader(shape: Shape, bytes: u64, uploader: Uploader) {
    watchdog::run(move |ctx| {
        for lengths in each_length(shape) {
            let cfg = config(ctx, shape);
            assert!(bytes >= 10 * shape.disk_bytes());
            let (stats, uploads) = upload(ctx, &cfg, lengths, bytes, Pace::Free, uploader);
            assert!(uploads.cold > 0, "never read from disk: {uploads:?}");
            assert!(
                stats.reader_waits > 0,
                "the writer never waited for the uploader: {stats:?}"
            );
        }
    });
}

pub fn slow(max_bytes: usize, delay: Delay) -> Uploader {
    Uploader {
        visibility: Visibility::Durable,
        retain: false,
        max_bytes,
        linger: Some(Duration::from_millis(20)),
        delay,
        max_batch_bytes: max_bytes / 4,
        capacity: 2,
    }
}

fn slow_small() -> Uploader {
    slow(16 * KIB, Delay::Random(Duration::from_millis(4)))
}

#[test]
fn slow_uploader_small() {
    slow_uploader(SMALL, 2 * MIB, slow_small());
}

#[test]
fn slow_uploader_medium() {
    let delay = Delay::Fixed(Duration::from_millis(20));
    slow_uploader(MEDIUM, 40 * MIB, slow(512 * KIB, delay));
}

#[test]
fn slow_uploader_big_segments() {
    let delay = Delay::Fixed(Duration::from_millis(40));
    slow_uploader(BIG_SEGMENTS, 120 * MIB, slow(3 << 20, delay));
}

#[test]
fn slow_uploader_written() {
    let uploader = Uploader {
        visibility: Visibility::Written,
        ..slow_small()
    };
    slow_uploader(SMALL, 2 * MIB, uploader);
}

/// The writer waits for the uploader to commit, and not only to read
#[test]
fn slow_uploader_retained() {
    let uploader = Uploader {
        retain: true,
        ..slow_small()
    };
    slow_uploader(SMALL, 2 * MIB, uploader);
    let delay = Delay::Fixed(Duration::from_millis(10));
    let uploader = Uploader {
        retain: true,
        ..slow(512 * KIB, delay)
    };
    slow_uploader(MEDIUM, 40 * MIB, uploader);
}

/// The smallest and the largest runway
#[test]
fn slow_uploader_runways() {
    for runway_segments in [1, SMALL.memory_segments - 1] {
        let shape = Shape {
            runway_segments,
            ..SMALL
        };
        slow_uploader(shape, MIB, slow_small());
    }
    slow_uploader(ODD, MIB, slow_small());
}

/// Each record is an event, and the reader waits until the uploader has taken the last one
#[test]
fn slow_uploader_single_records() {
    let uploader = Uploader {
        max_batch_bytes: 1,
        capacity: 1,
        ..slow_small()
    };
    slow_uploader(SMALL, MIB, uploader);
}

/// The uploader stops now and then. The writer runs until it has to wait for it, then lets it
/// catch up: the reader goes back and forth between the disk and memory.
fn stopping_uploader(shape: Shape, bytes: u64, max_bytes: usize, stop: Duration) {
    watchdog::run(move |ctx| {
        for lengths in each_length(shape) {
            let cfg = config(ctx, shape);
            let uploader = slow(max_bytes, Delay::Stops { every: 8, stop });
            let pace = Pace::Bursts(within_memory(shape));
            let (stats, uploads) = upload(ctx, &cfg, lengths, bytes, pace, uploader);
            assert!(
                stats.catch_ups >= 2 && uploads.cold > 0 && uploads.hot > 0,
                "did not go back and forth: {stats:?} {uploads:?}"
            );
        }
    });
}

#[test]
fn stopping_uploader_small() {
    stopping_uploader(SMALL, 2 * MIB, 8 * KIB, Duration::from_millis(20));
}

#[test]
fn stopping_uploader_medium() {
    stopping_uploader(MEDIUM, 40 * MIB, 256 * KIB, Duration::from_millis(150));
}

/// The uploader does not linger, so it uploads and commits the last records only once the
/// subscription has ended. The shutdown waits for that commit: the subscription must end before
/// the shutdown does, or each would wait for the other until the timeout.
fn no_linger(shape: Shape, bytes: u64) {
    const TIMEOUT: Duration = Duration::from_secs(20);
    watchdog::run(move |ctx| {
        for visibility in [Visibility::Durable, Visibility::Written] {
            for lengths in each_length(shape) {
                let uploader = Uploader {
                    visibility,
                    retain: false,
                    // 3 uploads take 6/7 of the records and a few batches, which are small
                    // compared to the last 1/7
                    max_bytes: bytes as usize * 2 / 7,
                    linger: None,
                    delay: Delay::Fixed(Duration::from_millis(5)),
                    max_batch_bytes: shape.segment_size as usize,
                    capacity: 4,
                };
                let mut cfg = config(ctx, shape);
                cfg.shutdown_timeout = TIMEOUT;
                let (stats, uploads) = upload(ctx, &cfg, lengths, bytes, Pace::Free, uploader);
                assert_eq!(
                    (uploads.uploads, uploads.at_end, uploads.lingered),
                    (4, 1, 0),
                    "the last records were not left for the end: {uploads:?}"
                );
                assert!(
                    stats.shutdown < TIMEOUT / 2,
                    "the shutdown waited for the timeout: {stats:?}"
                );
            }
        }
    });
}

#[test]
fn no_linger_small() {
    no_linger(SMALL, MIB);
}

#[test]
fn no_linger_medium() {
    no_linger(MEDIUM, 40 * MIB);
}
