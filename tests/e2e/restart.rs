//! An uploader that goes on where it left off after a restart, in the same file and with the same
//! name.

use std::time::Duration;

use crate::harness::checker::{Checker, Summary};
use crate::harness::disk::verify_disk;
use crate::harness::record::Records;
use crate::harness::ring::{Pace, Stop, Written, write_and_consume};
use crate::harness::uploader::Delay;
use crate::harness::{MEDIUM, SMALL, Shape, watchdog};
use crate::upload::{config, each_length, slow};

/// Each run laps the disk `laps` times, and ends with a clean shutdown, which waits for the last
/// commit. Together, the runs must get every record exactly once.
fn clean_restarts(shape: Shape, laps: u64, max_bytes: usize, delay: Duration) {
    const RUNS: u64 = 6;
    watchdog::run(move |ctx| {
        for lengths in each_length(shape) {
            let cfg = config(ctx, shape);
            let seed = ctx.seed;
            let records = Records { seed, lengths };
            let uploader = slow(max_bytes, Delay::Random(delay));
            let mut written = Written::new(records, shape.segment_size);
            let mut checker = Checker::new(records, shape.segment_size.into(), (0, 0), None);
            for run in 0..RUNS {
                ctx.stage(format!("{shape:?} {lengths:?}: run {run}"));
                let restored = (run > 0).then_some(written.end);
                // the records left in the channel are sent again by the next run
                let stop = Stop::Bytes(laps * shape.disk_bytes());
                let (stats, uploads);
                (stats, (checker, uploads)) = write_and_consume(
                    ctx,
                    &cfg,
                    &mut written,
                    stop,
                    Pace::Free,
                    |handle, subscribed| uploader.run(ctx, checker, handle, subscribed),
                );
                println!("run {run}: {stats:?} {uploads:?}");
                assert_eq!(
                    (uploads.restored, uploads.repeated),
                    (restored, 0),
                    "did not go on right after the last run"
                );
                assert!(
                    uploads.cold > 0 && stats.reader_waits > 0,
                    "the uploader was not a lap behind: {stats:?} {uploads:?}"
                );
            }
            let all = Summary {
                received: written.next_id,
                ..Summary::default()
            };
            assert_eq!(checker.finish(written.next_id, &written.index), Ok(all));
            let verified = verify_disk(ctx, &cfg, &written).unwrap();
            assert_eq!(verified.readers[0].committed, written.end);
            std::fs::remove_file(&cfg.path).unwrap();
        }
    });
}

#[test]
fn clean_restarts_small() {
    clean_restarts(SMALL, 10, 16 << 10, Duration::from_millis(4));
}

#[test]
fn clean_restarts_medium() {
    clean_restarts(MEDIUM, 2, 512 << 10, Duration::from_millis(40));
}
