//! An uploader that goes on where it left off after a restart, in the same file and with the same
//! name.

use std::io;
use std::time::{Duration, Instant};

use spoolith::{
    AppendError, Config, Event, ReaderOptions, Ring, StartAt, SubscribeOptions, Subscription,
    Visibility,
};
use tokio::task::spawn_local;

use crate::harness::checker::{Checker, Summary};
use crate::harness::disk::verify_disk;
use crate::harness::record::Records;
use crate::harness::ring::{Pace, Stop, Written, uploader_blocks, write_and_consume};
use crate::harness::uploader::{Delay, Uploader, reader_options};
use crate::harness::watchdog::Scenario;
use crate::harness::{MEDIUM, SMALL, Shape, runtime, watchdog};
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

#[derive(Clone, Copy, Debug)]
enum End {
    /// A clean shutdown, which gives up waiting for the uploader to commit.
    Shutdown,
    /// The runtime is dropped, with the driver in it. Like in a crash, nothing more is flushed.
    Drop,
}

const GIVE_UP: Duration = Duration::from_millis(50);

/// Flushes only when told to, or when an append needs room. So it is known what is on disk.
fn manual_flushes(ctx: &Scenario, shape: Shape) -> Config {
    let mut cfg = config(ctx, shape);
    cfg.flush_interval = Duration::from_secs(3600);
    cfg.flush_threshold = u64::MAX;
    cfg.shutdown_timeout = GIVE_UP;
    cfg
}

async fn append(ring: &Ring, written: &mut Written, count: u64) {
    for _ in 0..count {
        let payload = written.records.payload(written.next_id);
        let pos = ring.append(&payload).await.unwrap();
        written.index.record(pos, written.next_id);
        written.next_id += 1;
    }
}

/// Subscribes like the uploader. Each record is an event, so that the test can stop after any.
async fn subscribe(ring: &Ring, start: StartAt, retain: bool) -> io::Result<Subscription> {
    let opts = SubscribeOptions {
        reader: ReaderOptions {
            start,
            ..reader_options(Visibility::Durable, retain)
        },
        max_batch_bytes: 1,
        ..Default::default()
    };
    ring.handle().subscribe(opts).await
}

async fn receive(ctx: &Scenario, sub: &mut Subscription, checker: &mut Checker, next_id: u64) {
    while checker.next_id() < next_id {
        match sub.recv().await {
            Some(Event::Data(batch)) => batch.records().for_each(|r| checker.record(&r).unwrap()),
            event => panic!("unexpected {event:?}"),
        }
        ctx.step();
    }
}

/// What must be restored after a run that leaves received records uncommitted.
#[derive(Debug)]
struct Left {
    committed: u64,
    /// Received, but not before the commit.
    uncommitted: u64,
}

/// Commits twice: only the first commit is sure to be on disk at the end. Then receives more
/// without committing, and ends with one record that is not durable.
fn leave_uncommitted(
    ctx: &Scenario,
    cfg: &Config,
    written: &mut Written,
    checker: &mut Checker,
    end: End,
) -> Left {
    // all of this takes less than a lap, even with the largest records
    const STEP: u64 = 4;
    let (ring, driver) = ctx.open(cfg);
    assert_eq!(ring.write_pos(), written.end);
    if let [reader] = &ring.monitor().readers()[..] {
        assert_eq!(checker.restart(reader.committed), Ok(0));
    }
    let rt = runtime();
    let (sub, left) = rt.block_on(async {
        let driver = spawn_local(driver.run());
        let mut sub = subscribe(&ring, StartAt::Committed, written.retain)
            .await
            .unwrap();

        append(&ring, written, STEP).await;
        ring.flush().await.unwrap();
        receive(ctx, &mut sub, checker, written.next_id).await;
        let (first, first_id) = (checker.commit(), checker.next_id());
        sub.commit(first);
        // a flush without data would return at once, without saving the commit
        append(&ring, written, 1).await;
        ring.flush().await.unwrap();

        append(&ring, written, 2 * STEP).await;
        ring.flush().await.unwrap();
        receive(ctx, &mut sub, checker, written.next_id - STEP).await;
        let (second, second_id) = (checker.commit(), checker.next_id());
        sub.commit(second);
        receive(ctx, &mut sub, checker, written.next_id).await;
        let durable = ring.durable_pos();
        assert_eq!((checker.end(), ring.write_pos()), (durable, durable));

        // it fits in the runway, so this does not flush anything
        let payload = written.records.payload(written.next_id);
        let pos = ring.try_append(&payload).unwrap();
        assert_eq!(ring.durable_pos(), durable);
        let (committed, committed_id) = match end {
            End::Shutdown => {
                let start = Instant::now();
                ring.shutdown().await.unwrap();
                assert!(start.elapsed() >= GIVE_UP, "did not wait for the uploader");
                driver.await.unwrap().unwrap();
                written.index.record(pos, written.next_id);
                written.next_id += 1;
                (second, second_id)
            }
            // the last record is lost, so the next run sends it again
            End::Drop => (first, first_id),
        };
        assert!(ring.tail() <= first, "tail passed the commit");
        let left = Left {
            committed,
            uncommitted: checker.next_id() - committed_id,
        };
        // kept until after the end, like by an uploader that is still uploading
        (sub, left)
    });
    drop(rt);
    written.end = ring.durable_pos();
    written.clean = matches!(end, End::Shutdown);
    drop(sub);
    left
}

/// A run ends while the uploader has records it has not committed. The next one must get all of
/// them again, from the commit on disk, and no others. Between these runs, the writer laps the
/// disk, so that they also start from positions after the first lap.
#[test]
fn uncommitted_records_come_again() {
    watchdog::run(|ctx| {
        for lengths in each_length(SMALL) {
            let cfg = config(ctx, SMALL);
            let seed = ctx.seed;
            let records = Records { seed, lengths };
            let uploader = slow(16 << 10, Delay::Random(Duration::from_millis(2)));
            let mut written = Written::new(records, SMALL.segment_size);
            let mut checker = Checker::new(records, SMALL.segment_size.into(), (0, 0), None);
            let mut repeated = 0;
            for end in [End::Shutdown, End::Drop, End::Drop, End::Shutdown] {
                ctx.stage(format!("{lengths:?}: {end:?} from {}", written.end));
                let manual = manual_flushes(ctx, SMALL);
                let left = leave_uncommitted(ctx, &manual, &mut written, &mut checker, end);
                assert!(left.uncommitted > 0);

                let stop = Stop::Bytes(2 * SMALL.disk_bytes());
                let uploads;
                (_, (checker, uploads)) = write_and_consume(
                    ctx,
                    &cfg,
                    &mut written,
                    stop,
                    Pace::Free,
                    |handle, subscribed| uploader.run(ctx, checker, handle, subscribed),
                );
                println!("{end:?}: {left:?} {uploads:?}");
                assert_eq!(
                    (uploads.restored, uploads.repeated),
                    (Some(left.committed), left.uncommitted)
                );
                repeated += uploads.repeated;
            }
            let all = Summary {
                received: written.next_id,
                repeated,
                ..Summary::default()
            };
            assert_eq!(checker.finish(written.next_id, &written.index), Ok(all));
            let verified = verify_disk(ctx, &cfg, &written).unwrap();
            assert_eq!(verified.readers[0].committed, written.end);
            std::fs::remove_file(&cfg.path).unwrap();
        }
    });
}

/// Appends until the uploader keeps the writer out of the next segment.
async fn append_until_blocked(ring: &Ring, cfg: &Config, written: &mut Written) {
    loop {
        let payload = written.records.payload(written.next_id);
        let mut res = ring.try_append(&payload);
        if res == Err(AppendError::Full) {
            ring.flush().await.unwrap();
            res = ring.try_append(&payload);
        }
        // with everything durable, only the uploader can still be in the way
        if res == Err(AppendError::Full) && uploader_blocks(ring, cfg, written.retain) {
            return;
        }
        // full for another reason: moving to the next segment left data to flush
        if res == Err(AppendError::Full) {
            res = ring.append(&payload).await;
        }
        written.index.record(res.unwrap(), written.next_id);
        written.next_id += 1;
    }
}

/// Commits once, which is saved. Then receives some segments without committing, and stops
/// receiving. The writer goes on until it has to wait for the reader, which is past the commit, so
/// `tail` has passed the commit too. If records are retained, it waits for the commit instead.
/// Returns the commit and the id after it.
fn leave_a_lap_behind(
    ctx: &Scenario,
    cfg: &Config,
    written: &mut Written,
    checker: &mut Checker,
    end: End,
) -> (u64, u64) {
    let received = 4 * u64::from(cfg.segment_size);
    let (ring, driver) = ctx.open(cfg);
    assert_eq!(ring.write_pos(), written.end);
    if let [reader] = &ring.monitor().readers()[..] {
        assert_eq!(checker.restart(reader.committed), Ok(0));
    }
    let rt = runtime();
    let (sub, left) = rt.block_on(async {
        let driver = spawn_local(driver.run());
        let mut sub = subscribe(&ring, StartAt::Committed, written.retain)
            .await
            .unwrap();
        append(&ring, written, 1).await;
        ring.flush().await.unwrap();
        receive(ctx, &mut sub, checker, written.next_id).await;
        let left = (checker.commit(), checker.next_id());
        sub.commit(left.0);
        // saves the commit
        append(&ring, written, 1).await;
        ring.flush().await.unwrap();

        while checker.end() < left.0 + received {
            append(&ring, written, 1).await;
            ring.flush().await.unwrap();
            receive(ctx, &mut sub, checker, written.next_id).await;
        }
        append_until_blocked(&ring, cfg, written).await;
        // the reader is ahead of what was received, by what is in the channel. All of it can be
        // lost, unless it is retained
        let (tail, reader) = (ring.tail(), ring.monitor().readers()[0].pos);
        assert!(
            if written.retain {
                tail <= left.0
            } else {
                left.0 < tail && tail <= reader
            } && left.0 + received <= checker.end()
                && checker.end() <= reader,
            "commit={}, tail={tail}, received up to {}, reader at {reader}",
            left.0,
            checker.end()
        );
        assert_eq!(ring.durable_pos(), ring.write_pos());
        if let End::Shutdown = end {
            ring.shutdown().await.unwrap();
            driver.await.unwrap().unwrap();
        }
        (sub, left)
    });
    drop(rt);
    written.end = ring.durable_pos();
    written.clean = matches!(end, End::Shutdown);
    drop(sub);
    left
}

/// A run ends with the writer waiting for an uploader that received records without committing
/// them. Some of them have been overwritten, so they are lost, perhaps with some that were still
/// in the channel. The next runs must say so, and not go on as if nothing was missing. The uploader can then accept the loss, and go on with the
/// records that are left.
#[test]
fn lost_records_are_reported() {
    watchdog::run(|ctx| {
        for lengths in each_length(SMALL) {
            let cfg = config(ctx, SMALL);
            let seg = SMALL.segment_size;
            let seed = ctx.seed;
            let records = Records { seed, lengths };
            let uploader = slow(16 << 10, Delay::Random(Duration::from_millis(2)));
            let mut written = Written::new(records, seg);
            let mut checker = Checker::new(records, seg.into(), (0, 0), None);
            // the second one starts after the first lap
            for end in [End::Shutdown, End::Drop] {
                ctx.stage(format!("{lengths:?}: {end:?} from {}", written.end));
                let manual = manual_flushes(ctx, SMALL);
                let (committed, next_id) =
                    leave_a_lap_behind(ctx, &manual, &mut written, &mut checker, end);

                // it keeps failing
                for _ in 0..2 {
                    let (ring, driver) = ctx.open(&manual);
                    assert_eq!(ring.recovery_info().clean_shutdown, written.clean);
                    assert_eq!(ring.write_pos(), written.end);
                    assert_eq!(ring.monitor().readers()[0].committed, committed);
                    assert!(ring.tail() > committed);
                    runtime().block_on(async {
                        let driver = spawn_local(driver.run());
                        let err = subscribe(&ring, StartAt::Committed, false)
                            .await
                            .unwrap_err();
                        assert_eq!(err.kind(), io::ErrorKind::NotFound);
                        ring.shutdown().await.unwrap();
                        driver.await.unwrap().unwrap();
                    });
                    written.clean = true;
                }

                // accept the loss
                let (ring, driver) = ctx.open(&manual);
                let tail = ring.tail();
                let first_id = written.index.id_at(tail).unwrap();
                let lost = first_id - next_id;
                println!("{end:?}: {lost} records lost after {committed}, tail={tail}");
                assert!(lost > 0);
                checker = Checker::new(records, seg.into(), (tail, first_id), None);
                runtime().block_on(async {
                    let driver = spawn_local(driver.run());
                    let mut sub = subscribe(&ring, StartAt::Oldest, false).await.unwrap();
                    receive(ctx, &mut sub, &mut checker, written.next_id).await;
                    sub.commit(checker.commit());
                    ring.shutdown().await.unwrap();
                    driver.await.unwrap().unwrap();
                });
                drop(ring);

                let stop = Stop::Bytes(2 * SMALL.disk_bytes());
                let uploads;
                let before = written.end;
                (_, (checker, uploads)) = write_and_consume(
                    ctx,
                    &cfg,
                    &mut written,
                    stop,
                    Pace::Free,
                    |handle, subscribed| uploader.run(ctx, checker, handle, subscribed),
                );
                assert_eq!((uploads.restored, uploads.repeated), (Some(before), 0));
            }
            checker.finish(written.next_id, &written.index).unwrap();
            let verified = verify_disk(ctx, &cfg, &written).unwrap();
            assert_eq!(verified.readers[0].committed, written.end);
            std::fs::remove_file(&cfg.path).unwrap();
        }
    });
}

/// Like above, but the uploader retains what it has not committed, so nothing is lost. After each
/// restart, the writer is held back before the uploader subscribes. It then gets every record
/// after its commit, and the writer can go on.
#[test]
fn retained_records_come_again() {
    watchdog::run(|ctx| {
        for lengths in each_length(SMALL) {
            let cfg = config(ctx, SMALL);
            let seed = ctx.seed;
            let records = Records { seed, lengths };
            let uploader = Uploader {
                retain: true,
                ..slow(16 << 10, Delay::Random(Duration::from_millis(2)))
            };
            let mut written = Written::new(records, SMALL.segment_size);
            written.retain = true;
            let mut checker = Checker::new(records, SMALL.segment_size.into(), (0, 0), None);
            let mut repeated = 0;
            for end in [End::Shutdown, End::Drop, End::Drop, End::Shutdown] {
                ctx.stage(format!("{lengths:?}: {end:?} from {}", written.end));
                let manual = manual_flushes(ctx, SMALL);
                let (committed, next_id) =
                    leave_a_lap_behind(ctx, &manual, &mut written, &mut checker, end);

                // nobody has subscribed, for two runs
                for _ in 0..2 {
                    let (ring, driver) = ctx.open(&manual);
                    assert_eq!(ring.recovery_info().clean_shutdown, written.clean);
                    assert_eq!(ring.write_pos(), written.end);
                    runtime().block_on(async {
                        let driver = spawn_local(driver.run());
                        append_until_blocked(&ring, &manual, &mut written).await;
                        assert!(ring.tail() <= committed);
                        ring.shutdown().await.unwrap();
                        driver.await.unwrap().unwrap();
                    });
                    written.end = ring.write_pos();
                    written.clean = true;
                }

                let received = checker.next_id();
                let stop = Stop::Bytes(2 * SMALL.disk_bytes());
                let (stats, uploads);
                (stats, (checker, uploads)) = write_and_consume(
                    ctx,
                    &cfg,
                    &mut written,
                    stop,
                    Pace::Free,
                    |handle, subscribed| uploader.run(ctx, checker, handle, subscribed),
                );
                println!("{end:?}: {} records came again", uploads.repeated);
                assert_eq!(
                    (uploads.restored, uploads.repeated),
                    (Some(committed), received - next_id)
                );
                assert!(uploads.repeated > 0 && stats.reader_waits > 0);
                repeated += uploads.repeated;
            }
            let all = Summary {
                received: written.next_id,
                repeated,
                ..Summary::default()
            };
            assert_eq!(checker.finish(written.next_id, &written.index), Ok(all));
            let verified = verify_disk(ctx, &cfg, &written).unwrap();
            assert_eq!(verified.readers[0].committed, written.end);
            std::fs::remove_file(&cfg.path).unwrap();
        }
    });
}
