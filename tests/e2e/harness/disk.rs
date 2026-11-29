//! Checks what is on disk after a shutdown.

use spoolith::{Config, ReaderKind, ReaderOptions, ReaderPosition, StartAt};
use tokio::task::spawn_local;

use super::checker::Checker;
use super::ring::Written;
use super::runtime;
use super::watchdog::Scenario;

#[derive(Debug)]
pub struct Verified {
    pub tail: u64,
    pub first_id: u64,
    /// Records that were read from disk by the reader, and not when the ring was opened.
    pub cold: u64,
    /// The named readers as they were when the ring was opened, so with the commits on disk.
    pub readers: Vec<ReaderPosition>,
}

/// Opens the ring again, which does not have the memory of the last run, and checks every record
/// from tail to the last one.
pub fn verify_disk(ctx: &Scenario, cfg: &Config, written: &Written) -> Result<Verified, String> {
    let mut cfg = cfg.clone();
    // reads as much as possible like a reader that is behind
    cfg.warm_segments = 0;
    let (ring, driver) = ctx.open(&cfg);
    let info = ring.recovery_info();
    assert_eq!((info.clean_shutdown, info.lost_bytes), (true, 0));
    assert_eq!(
        (ring.durable_pos(), ring.write_pos()),
        (written.end, written.end)
    );
    let readers = ring.monitor().readers();
    let (tail, mem_low) = (ring.tail(), ring.mem_low());
    let first_id = written
        .index
        .id_at(tail)
        .ok_or_else(|| format!("no record was written at tail={tail}"))?;
    let mut checker = Checker::new(
        written.records,
        cfg.segment_size.into(),
        (tail, first_id),
        None,
    );
    let cold = runtime().block_on(async {
        // reading from disk needs the driver
        let driver = spawn_local(driver.run());
        // a lossy reader may not start at tail
        let mut reader = ring
            .reader(ReaderOptions {
                kind: ReaderKind::Blocking,
                start: StartAt::Oldest,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(reader.position(), tail);
        let (mut cold, mut res) = (0, Ok(()));
        while reader.position() < written.end && res.is_ok() {
            reader.ready().await.map_err(|e| e.to_string())?;
            let read = reader.read_batch_with(1 << 20, |r| {
                cold += u64::from(r.pos < mem_low);
                if res.is_ok() {
                    res = checker.record(&r);
                }
            });
            read.map_err(|e| e.to_string())?;
            ctx.step();
        }
        res?;
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
        Ok::<_, String>(cold)
    })?;
    checker.finish(written.next_id, &written.index)?;
    Ok(Verified {
        tail,
        first_id,
        cold,
        readers,
    })
}

mod tests {
    use std::fs;

    use spoolith::ChecksumMode;

    use super::super::record::{Lengths, Records};
    use super::super::ring::{Stop, write};
    use super::super::{SMALL, watchdog};
    use super::*;

    fn written(seed: u64) -> Written {
        let lengths = Lengths::Uniform { min: 16, max: 1000 };
        Written::new(Records { seed, lengths }, SMALL.segment_size)
    }

    /// Both ways to stop, over three runs on the same file
    #[test]
    fn writes_and_verifies() {
        watchdog::run(|ctx| {
            let cfg = SMALL.config(&ctx.path("ring"));
            let mut written = written(ctx.seed);

            // half a lap: everything is still there
            let half = SMALL.disk_bytes() / 2;
            write(ctx, &cfg, &mut written, Stop::Bytes(half));
            assert!(written.end >= half);
            let verified = verify_disk(ctx, &cfg, &written).unwrap();
            assert_eq!((verified.tail, verified.first_id), (0, 0));
            assert!(verified.cold > 0);

            let before = written.next_id;
            write(ctx, &cfg, &mut written, Stop::Records(1000));
            assert_eq!(written.next_id, before + 1000);
            assert!(written.end > 4 * SMALL.disk_bytes());
            let verified = verify_disk(ctx, &cfg, &written).unwrap();
            assert!(verified.tail > 0 && verified.first_id > before);

            // the records left in the channel are sent again
            let (before, end) = (written.next_id, written.end);
            write(ctx, &cfg, &mut written, Stop::Bytes(half));
            let verified = verify_disk(ctx, &cfg, &written).unwrap();
            assert!(verified.tail < end && verified.first_id < before);
        });
    }

    /// Flips a bit of a record in the file. Without checksums, only the contents of the record
    /// show it. With them, the ring itself refuses the record
    #[test]
    fn notices_a_changed_file() {
        watchdog::run(|ctx| {
            for checksum in [ChecksumMode::None, ChecksumMode::PerRecord] {
                let mut cfg = SMALL.config(&ctx.path(&format!("{checksum:?}")));
                cfg.checksum = checksum;
                let mut written = written(ctx.seed);
                write(ctx, &cfg, &mut written, Stop::Bytes(SMALL.disk_bytes() / 2));
                verify_disk(ctx, &cfg, &written).unwrap();

                let id = written.next_id / 2;
                let payload = written.records.payload(id);
                let mut file = fs::read(&cfg.path).unwrap();
                let at = file
                    .windows(payload.len())
                    .position(|w| w == payload)
                    .unwrap();
                file[at + payload.len() - 1] ^= 1;
                fs::write(&cfg.path, file).unwrap();
                let err = verify_disk(ctx, &cfg, &written).unwrap_err();
                let by_checker = err.contains(&format!("record {id} is corrupt"));
                let by_ring = err.starts_with("corrupt record at ");
                let expected = match checksum {
                    ChecksumMode::None => (true, false),
                    ChecksumMode::PerRecord => (false, true),
                };
                assert_eq!((by_checker, by_ring), expected, "{err}");
            }
        });
    }

    /// The file is fine, but more was expected in it
    #[test]
    fn notices_missing_records() {
        watchdog::run(|ctx| {
            let cfg = SMALL.config(&ctx.path("ring"));
            let mut written = written(ctx.seed);
            write(ctx, &cfg, &mut written, Stop::Records(20));
            written.next_id += 1;
            let err = verify_disk(ctx, &cfg, &written).unwrap_err();
            assert!(err.contains("the records end before 20"), "{err}");
        });
    }
}
