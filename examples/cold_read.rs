//! A reader that is behind the memory window: it reads from disk ("cold"), then from memory
//! ("hot") once it has caught up. The same calls read both.
//!
//! ```text
//!  tail                                   mem_low            write
//!   |-- guard --|------ cold (disk) ---------|-- hot (memory) --|
//! ```
//!
//! The guard is only there once the writer is about to lap the disk.
//!
//! 1. Write more than the memory holds, then read everything.
//! 2. Write more than the disk holds without reading. The reader lags: it skips the overwritten
//!    records and some more (`LagPolicy`), and catches up from there.
//!
//! `cargo run --release --example cold_read`

use std::io;
use std::path::PathBuf;

use spoolith::{Config, LagPolicy, ReadError, Reader, ReaderKind, ReaderOptions, Ring, StartAt};
use tokio::runtime::{Builder, LocalOptions};
use tokio::task::spawn_local;

const KIB: u64 = 1 << 10;
const MIB: u64 = 1 << 20;
const SEGMENT: u64 = 64 * KIB;

fn config(path: PathBuf) -> Config {
    // 16 MiB on disk, only 1 MiB in memory
    let mut cfg = Config::new(path, 256);
    cfg.segment_size = SEGMENT as u32;
    cfg.memory_segments = 16;
    cfg.runway_segments = 8;
    cfg.max_flush_bytes = 4 * SEGMENT;
    cfg.flush_threshold = 4 * SEGMENT;

    // more readahead speeds up catching up, but uses more memory per reader
    cfg.cold_readahead = 4;
    // bounds that memory for all readers together, to about 512 KiB here
    cfg.cold_max_inflight = 8;
    // a lossy reader does not start reading the segments that the writer would likely overwrite
    // first: those that tail passes within this many segments. More than `cold_readahead`
    cfg.cold_guard_segments = 5;
    cfg
}

fn main() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let rt = Builder::new_current_thread()
        .enable_time()
        .build_local(LocalOptions::default())?;
    let (ring, driver) = Ring::open(config(dir.path().join("cold_read.ring")))?;
    rt.block_on(async {
        let driver = spawn_local(driver.run());

        println!("1. write 8 MiB: more than the memory, less than the disk");
        write(&ring, 8 * MIB).await?;
        let mut reader = ring.reader(ReaderOptions {
            // a blocking reader reads from disk too, but makes the writer wait instead of lagging
            kind: ReaderKind::Lossy,
            // from 0: the writer is not close to overwriting anything yet
            start: StartAt::Oldest,
            // after a lag, keep as many old records as possible, but stay 32 segments (2 MiB)
            // ahead of tail, so that a running writer does not overtake the reader at once
            lag_policy: LagPolicy::Oldest { slack_segments: 32 },
            ..Default::default()
        })?;
        catch_up(&ring, &mut reader)
            .await
            .map_err(io::Error::other)?;

        println!("2. write 24 MiB without reading: more than the disk");
        write(&ring, 24 * MIB).await?;
        catch_up(&ring, &mut reader)
            .await
            .map_err(io::Error::other)?;

        // reading from disk stops here
        ring.shutdown().await?;
        driver.await.map_err(io::Error::other)?
    })
}

/// Appends 1 KiB records until the ring has grown by `bytes`.
async fn write(ring: &Ring, bytes: u64) -> io::Result<()> {
    let end = ring.write_pos() + bytes;
    while ring.write_pos() < end {
        ring.append(&[0; KIB as usize])
            .await
            .map_err(io::Error::other)?;
    }
    println!(
        "   tail={} mem_low={} write={}",
        ring.tail(),
        ring.mem_low(),
        ring.write_pos()
    );
    Ok(())
}

/// Reads up to the write position.
async fn catch_up(ring: &Ring, reader: &mut Reader) -> Result<(), ReadError> {
    println!("   reader at {}", reader.position());
    let (mut cold, mut hot) = (0, 0);
    while reader.position() < ring.write_pos() {
        // also waits for the reads from disk, without blocking the ring thread
        reader.ready().await?;
        // only to count the records: the reader switches by itself
        let mem_low = ring.mem_low();
        let read = reader.read_batch_with(SEGMENT as usize, |r| {
            if r.pos < mem_low {
                cold += 1;
            } else {
                hot += 1;
            }
        });
        match read {
            // may be 0: the next segment is not read from disk yet
            Ok(_) => {}
            // the reader has already moved, so just read on
            Err(ReadError::Lagged { skipped_bytes }) => println!(
                "   lagged: skipped {skipped_bytes} bytes, now at {}",
                reader.position()
            ),
            Err(e) => return Err(e),
        }
    }
    println!("   read {cold} records from disk, then {hot} from memory");
    Ok(())
}
