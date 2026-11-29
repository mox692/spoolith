//! With a reader: an uploader on another thread gets every record, while the writer laps the disk.
//!
//! ```text
//!  producer ──channel──▶ ring thread ──▶ flush thread ──▶ file
//!                           │                              │ if the reader is behind
//!                           └── reader ◀───────────────────┘
//!                                 └──subscription──▶ uploader thread, which commits
//! ```

use std::time::Duration;

use spoolith::Config;

use crate::harness::checker::{Checker, Summary};
use crate::harness::disk::verify_disk;
use crate::harness::record::{Lengths, Records};
use crate::harness::ring::{Stats, Stop, Written, write_and_consume};
use crate::harness::uploader::{Delay, UPLOADER, Uploader, Uploads};
use crate::harness::watchdog::Scenario;
use crate::harness::{MEDIUM, SMALL, Shape, watchdog};

const KIB: usize = 1 << 10;
const MIB: u64 = 1 << 20;

/// Writes at least `bytes` to a new file. The uploader must get exactly what was written, in
/// order, and its last commit must be on disk.
fn upload(
    ctx: &Scenario,
    cfg: &Config,
    lengths: Lengths,
    bytes: u64,
    uploader: Uploader,
) -> (Stats, Uploads) {
    ctx.stage(format!("{lengths:?} {uploader:?}"));
    let seed = ctx.seed;
    let records = Records { seed, lengths };
    let mut written = Written::new(records, cfg.segment_size);
    let count = records.count_for(bytes);
    let stop = Stop::Records(count);
    let checker = Checker::new(records, cfg.segment_size.into(), (0, 0), None);
    let (stats, (checker, uploads)) =
        write_and_consume(ctx, cfg, &mut written, stop, |handle, subscribed| {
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

fn config(ctx: &Scenario, shape: Shape) -> Config {
    let mut cfg = shape.config(&ctx.path("ring"));
    // the uploader can have about a lap left to upload when the ring shuts down
    cfg.shutdown_timeout = Duration::from_secs(60);
    cfg
}

/// The writer is not slowed down, and the uploader is so slow that it is about a lap behind: it
/// reads from disk, and the writer has to wait for it.
fn slow_uploader(shape: Shape, bytes: u64, max_bytes: usize, delay: Duration) {
    watchdog::run(move |ctx| {
        let max_payload = shape.max_payload();
        for (lengths, delay) in [
            (Lengths::Uniform { min: 16, max: 1000 }, Delay::Fixed(delay)),
            (Lengths::Edges { max_payload }, Delay::Random(delay * 2)),
        ] {
            let uploader = Uploader {
                max_bytes,
                linger: Duration::from_millis(20),
                delay,
                max_batch_bytes: max_bytes / 4,
                capacity: 2,
            };
            let cfg = config(ctx, shape);
            assert!(bytes >= 10 * shape.disk_bytes());
            let (stats, uploads) = upload(ctx, &cfg, lengths, bytes, uploader);
            assert!(uploads.cold > 0, "never read from disk: {uploads:?}");
            assert!(
                stats.reader_waits > 0,
                "the writer never waited for the uploader: {stats:?}"
            );
        }
    });
}

#[test]
fn slow_uploader_small() {
    slow_uploader(SMALL, 2 * MIB, 16 * KIB, Duration::from_millis(2));
}

#[test]
fn slow_uploader_medium() {
    slow_uploader(MEDIUM, 40 * MIB, 512 * KIB, Duration::from_millis(20));
}
