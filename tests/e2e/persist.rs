//! Without a reader: everything the producer sends ends up on disk.
//!
//! ```text
//!  producer ──channel──▶ ring thread ──▶ flush thread ──▶ file ──▶ opened again and checked
//! ```

use crate::harness::disk::verify_disk;
use crate::harness::record::{Lengths, Records};
use crate::harness::ring::{Stop, Written, write};
use crate::harness::{LARGE, MEDIUM, ODD, SMALL, Shape, TINY, watchdog};

const MIB: u64 = 1 << 20;

fn lengths(shape: Shape) -> [Lengths; 3] {
    let max_payload = shape.max_payload();
    [
        // such as a CAN frame
        Lengths::Fixed(21),
        Lengths::Uniform { min: 16, max: 1000 },
        Lengths::Edges { max_payload },
    ]
}

/// How many records take up at least `bytes`, with their headers but without the padding at the
/// end of segments.
fn records_for(records: Records, bytes: u64) -> u64 {
    let (mut id, mut sum) = (0, 0);
    while sum < bytes {
        sum += 8 + records.len(id).next_multiple_of(8) as u64;
        id += 1;
    }
    id
}

/// Writes less than a lap, then in another file at least `bytes`, which must be `laps` laps.
/// After laps, only the newest records can be checked.
fn write_once(shape: Shape, bytes: u64, laps: u64) {
    watchdog::run(move |ctx| {
        for (i, lengths) in lengths(shape).into_iter().enumerate() {
            let seed = ctx.seed;
            let records = Records { seed, lengths };
            ctx.stage(format!("{shape:?} {lengths:?}: less than a lap"));
            let cfg = shape.config(&ctx.path(&format!("once-{i}")));
            let mut written = Written::new(records, shape.segment_size);
            // the last record can end in the next segment, which still keeps segment 0
            let segments = shape.history_segments().div_ceil(2);
            let few = (segments * u64::from(shape.segment_size)).saturating_sub(1);
            write(ctx, &cfg, &mut written, Stop::Bytes(few));
            let verified = verify_disk(ctx, &cfg, &written).unwrap();
            assert_eq!((verified.tail, verified.first_id), (0, 0));
            std::fs::remove_file(&cfg.path).unwrap();

            if bytes > 100 * MIB && matches!(lengths, Lengths::Fixed(_)) {
                // millions of records take most of the time of all tests, and smaller rings
                // already lap with them
                continue;
            }
            ctx.stage(format!("{shape:?} {lengths:?}: {laps} laps"));
            let cfg = shape.config(&ctx.path(&format!("laps-{i}")));
            let mut written = Written::new(records, shape.segment_size);
            let count = records_for(records, bytes);
            let full = write(ctx, &cfg, &mut written, Stop::Records(count));
            assert!(
                written.end >= laps * shape.disk_bytes(),
                "only {} bytes",
                written.end
            );
            if shape.runway_segments == 1 {
                assert!(full > 0, "the writer never waited for a flush");
            }
            let verified = verify_disk(ctx, &cfg, &written).unwrap();
            assert!(verified.tail > 0 && verified.first_id > 0);
            println!(
                "{} MiB, {} laps, {count} records, {full} waits; {verified:?}",
                written.end / MIB,
                written.end / shape.disk_bytes()
            );
            std::fs::remove_file(&cfg.path).unwrap();
        }
    });
}

#[test]
fn write_once_tiny() {
    write_once(TINY, 4 * MIB, 300);
}

#[test]
fn write_once_small() {
    write_once(SMALL, 16 * MIB, 200);
}

#[test]
fn write_once_odd() {
    write_once(ODD, 16 * MIB, 150);
}

#[test]
fn write_once_medium() {
    write_once(MEDIUM, 40 * MIB, 10);
}

#[test]
fn write_once_large() {
    write_once(LARGE, 200 * MIB, 3);
}

/// Writes less than a lap, opens the file again and checks all of it, and goes on in the same
/// file. Over many laps, every record is checked on disk before it is overwritten.
fn generations(shape: Shape) {
    const LAPS: u64 = 10;
    watchdog::run(move |ctx| {
        let seg = u64::from(shape.segment_size);
        let history = shape.history_segments() * seg;
        for (i, lengths) in lengths(shape).into_iter().enumerate() {
            let seed = ctx.seed;
            let cfg = shape.config(&ctx.path(&format!("generations-{i}")));
            let mut written = Written::new(Records { seed, lengths }, shape.segment_size);
            let mut generation = 0;
            while written.end < LAPS * shape.disk_bytes() {
                ctx.stage(format!("{shape:?} {lengths:?}: generation {generation}"));
                let (start, first_id) = (written.end, written.next_id);
                // the last record and the padding before it take less than 2 segments
                write(ctx, &cfg, &mut written, Stop::Bytes(history - 2 * seg));
                assert!(written.end - start < history && written.next_id > first_id);
                let verified = verify_disk(ctx, &cfg, &written).unwrap();
                assert!(
                    verified.tail <= start && verified.first_id <= first_id,
                    "from {start} (record {first_id}): not all is left: {verified:?}"
                );
                assert!(verified.cold > 0);
                generation += 1;
            }
            assert!(generation >= LAPS);
            println!("{generation} generations, {} records", written.next_id);
            std::fs::remove_file(&cfg.path).unwrap();
        }
    });
}

#[test]
fn generations_small() {
    generations(SMALL);
}

#[test]
fn generations_odd() {
    generations(ODD);
}

#[test]
fn generations_medium() {
    generations(MEDIUM);
}
