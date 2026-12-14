//! Two readers of one ring, configured for different purposes.
//!
//! - viewer: shows the latest record. Runs on the ring thread and never holds back the writer,
//!   but may skip records.
//! - uploader: processes every durable record at least once, across restarts. Runs on another
//!   thread and commits what it has processed.
//!
//! `cargo run --release --example reader -- [PATH] [SECONDS]`
//!
//! The ring file is kept (default: `$TMPDIR/spoolith_reader_example.ring`, 4 MiB). Run it again
//! to see the uploader resume from its committed position. If the previous run was stopped with
//! Ctrl-C, it may receive the last records again.

use std::io;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use spoolith::{
    Config, Event, LagPolicy, ReadError, Reader, ReaderKind, ReaderOptions, Ring, RingDriver,
    RingHandle, StartAt, SubscribeOptions, Visibility,
};
use tokio::runtime::{Builder, LocalOptions};
use tokio::task::spawn_local;
use tokio::time::sleep;

fn config(path: PathBuf) -> Config {
    let seg = 64 << 10;
    // 4 MiB on disk, 1 MiB in memory
    let mut cfg = Config::new(path, 64);
    cfg.segment_size = seg;
    cfg.memory_segments = 16;
    cfg.runway_segments = 8;
    cfg.max_flush_bytes = 4 * u64::from(seg);
    cfg.flush_threshold = 4 * u64::from(seg);
    // also how long a durable reader waits for new records
    cfg.flush_interval = Duration::from_millis(500);
    cfg
}

fn viewer_options() -> ReaderOptions {
    ReaderOptions {
        kind: ReaderKind::Lossy,
        visibility: Visibility::Written,
        start: StartAt::Latest,
        // old records are useless to a viewer
        lag_policy: LagPolicy::Latest,
        ..Default::default()
    }
}

fn uploader_options() -> ReaderOptions {
    ReaderOptions {
        // a slow uploader reads from disk; it stops the writer only when it is about a disk lap
        // (4 MiB here) behind
        kind: ReaderKind::Blocking,
        // never upload a record that a crash could still remove from the ring
        visibility: Visibility::Durable,
        start: StartAt::Committed,
        name: Some("uploader".into()),
        ..Default::default()
    }
}

fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let path = args.next().map_or_else(
        || std::env::temp_dir().join("spoolith_reader_example.ring"),
        PathBuf::from,
    );
    let seconds = match args.next() {
        Some(n) => n.parse().map_err(io::Error::other)?,
        None => 5,
    };

    let (ring, driver) = Ring::open(config(path))?;
    println!("opened: tail={} write={}", ring.tail(), ring.write_pos());
    let handle = ring.handle();
    let uploader = thread::spawn(move || upload(handle));
    // this drops the runtime and its tasks, which ends the subscription, so `join` cannot hang
    run_ring(ring, driver, Duration::from_secs(seconds))?;
    uploader.join().unwrap()
}

/// Appends 10 records every 10 ms or so, next to the driver and the viewer.
fn run_ring(ring: Ring, driver: RingDriver, duration: Duration) -> io::Result<()> {
    let rt = Builder::new_current_thread()
        .enable_time()
        .build_local(LocalOptions::default())?;
    rt.block_on(async {
        let driver = spawn_local(driver.run());
        let viewer = spawn_local(view(ring.reader(viewer_options())?));

        let start = Instant::now();
        let mut seq = 0u64;
        while start.elapsed() < duration {
            for _ in 0..10 {
                ring.append(&seq.to_le_bytes())
                    .await
                    .map_err(io::Error::other)?;
                seq += 1;
            }
            sleep(Duration::from_millis(10)).await;
        }

        // waits for the uploader to commit everything (up to `Config::shutdown_timeout`)
        ring.shutdown().await?;
        driver.await.map_err(io::Error::other)??;
        viewer
            .await
            .map_err(io::Error::other)?
            .map_err(io::Error::other)
    })
}

async fn view(mut reader: Reader) -> Result<(), ReadError> {
    loop {
        match reader.ready().await {
            Err(ReadError::Closed) => return Ok(()),
            res => res?,
        }
        let mut latest = None;
        match reader.read_batch_with(usize::MAX, |r| latest = Some((r.pos, r.data.to_vec()))) {
            Ok(_) => {}
            Err(ReadError::Lagged { skipped_bytes }) => {
                println!("viewer:   skipped {skipped_bytes} bytes");
                continue;
            }
            Err(e) => return Err(e),
        }
        if let Some((pos, data)) = latest {
            let seq = u64::from_le_bytes(data.try_into().unwrap());
            println!("viewer:   latest record: seq={seq} pos={pos}");
        }
        sleep(Duration::from_millis(500)).await;
    }
}

fn upload(handle: RingHandle) -> io::Result<()> {
    let rt = Builder::new_current_thread().enable_time().build()?;
    rt.block_on(async {
        let mut sub = handle
            .subscribe(SubscribeOptions {
                reader: uploader_options(),
                max_batch_bytes: 64 << 10,
                ..Default::default()
            })
            .await?;
        while let Some(event) = sub.recv().await {
            match event {
                Event::Data(batch) => {
                    // a fake upload
                    sleep(Duration::from_millis(100)).await;
                    // only now: a crash before this delivers the batch again
                    sub.commit(batch.end_pos());
                    println!(
                        "uploader: {} records from pos={}, committed={} (write={})",
                        batch.len(),
                        batch.records().next().map_or(0, |r| r.pos),
                        batch.end_pos(),
                        handle.monitor().write_pos(),
                    );
                }
                Event::Lagged { .. } => unreachable!("a blocking reader never lags"),
                Event::Error(e) => return Err(io::Error::other(e)),
            }
        }
        Ok(())
    })
}
