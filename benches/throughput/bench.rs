//! Append throughput, in the shape of `examples/local_runtime.rs`: a ring on a tokio
//! `LocalRuntime` with a `RingDriver` flushing to a real file in the background.
//!
//! ```text
//!  channel: "producer" (std thread) ──mpsc──▶ "ring" (LocalRuntime): append ──FlushJob──▶ "ring-flush"
//!  direct:  "ring" (LocalRuntime): append in a loop (no producer thread, no channel) ──▶ "ring-flush"
//! ```
//!
//! `direct` is the cost of the ring itself; `channel` adds the cross-thread hand-off of a
//! real application. Every case runs unthrottled for a fixed time, so a case ends up
//! limited by whichever of append, channel or disk is slowest (`appends stalled` shows if
//! the disk was).
//!
//! `cargo bench --bench throughput -- [SECONDS] [DIR]`
//!
//! DIR defaults to `$TMPDIR`. Put it on the disk you care about: tmpfs measures no I/O.

use std::io;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use spoolith::{ChecksumMode, Config, Preallocate, Ring, SyncMode};
use tokio::runtime::{Builder, LocalOptions};
use tokio::sync::mpsc;
use tokio::task::spawn_local;

const PAYLOADS: [usize; 4] = [16, 64, 256, 1024];

#[derive(Clone, Copy)]
enum Source {
    Direct,
    Channel,
}

struct Case {
    source: Source,
    payload: usize,
    sync: SyncMode,
    checksum: ChecksumMode,
}

struct Outcome {
    appends: u64,
    bytes: u64,
    elapsed: Duration,
    /// Appends that found the runway full and had to wait for the disk.
    stalls: u64,
}

fn config(path: &Path, sync: SyncMode, checksum: ChecksumMode) -> Config {
    let seg = 256 << 10;
    // 64 MiB on disk, 16 MiB in memory
    let mut cfg = Config::new(path, 256);
    cfg.segment_size = seg;
    cfg.memory_segments = 64;
    cfg.runway_segments = 16;
    cfg.max_flush_bytes = 8 * u64::from(seg);
    cfg.flush_interval = Duration::from_millis(100);
    cfg.flush_threshold = 8 * u64::from(seg);
    cfg.io.preallocate = Preallocate::Fallocate;
    cfg.warm_segments = 1;
    cfg.sync = sync;
    cfg.checksum = checksum;
    cfg
}

fn main() -> io::Result<()> {
    // `cargo bench` appends `--bench`; ignore flags
    let mut args = std::env::args().skip(1).filter(|a| !a.starts_with('-'));
    let seconds: f64 = match args.next() {
        Some(s) => s.parse().map_err(io::Error::other)?,
        None => 2.0,
    };
    let dir = match args.next() {
        Some(d) => tempfile::tempdir_in(d)?,
        None => tempfile::tempdir()?,
    };
    let duration = Duration::from_secs_f64(seconds);

    println!(
        "{seconds}s per case, dir = {}\n\n{:<8} {:>7} {:<5} {:<6} {:>12} {:>10} {:>10} {:>9}",
        dir.path().display(),
        "source",
        "payload",
        "sync",
        "crc",
        "appends/s",
        "MiB/s",
        "ns/append",
        "stalled"
    );
    for source in [Source::Direct, Source::Channel] {
        // `sync = none` separates the cost of fdatasync (F_FULLFSYNC on macOS) from the rest
        for (sync, checksum) in [
            (SyncMode::Data, ChecksumMode::None),
            (SyncMode::None, ChecksumMode::None),
            (SyncMode::Data, ChecksumMode::PerRecord),
        ] {
            for payload in PAYLOADS {
                let case = Case {
                    source,
                    payload,
                    sync,
                    checksum,
                };
                let path = dir.path().join("bench.ring");
                let _ = std::fs::remove_file(&path);
                let out = run(&case, config(&path, sync, checksum), duration)?;
                report(&case, &out);
            }
        }
    }
    Ok(())
}

fn report(case: &Case, out: &Outcome) {
    let secs = out.elapsed.as_secs_f64();
    println!(
        "{:<8} {:>6}B {:<5} {:<6} {:>12.0} {:>10.1} {:>10.0} {:>9}",
        match case.source {
            Source::Direct => "direct",
            Source::Channel => "channel",
        },
        case.payload,
        match case.sync {
            SyncMode::None => "none",
            SyncMode::Data => "data",
            SyncMode::Full => "full",
        },
        match case.checksum {
            ChecksumMode::None => "none",
            ChecksumMode::PerRecord => "record",
        },
        out.appends as f64 / secs,
        out.bytes as f64 / secs / (1 << 20) as f64,
        secs * 1e9 / out.appends as f64,
        out.stalls,
    );
}

fn run(case: &Case, cfg: Config, duration: Duration) -> io::Result<Outcome> {
    match case.source {
        Source::Direct => {
            let payload = case.payload;
            // the ring is !Send: it lives on its own thread, like in the example
            thread::Builder::new()
                .name("ring".into())
                .spawn(move || ring_thread(cfg, |ring| direct(ring, payload, duration)))?
                .join()
                .unwrap()
        }
        Source::Channel => {
            let (tx, mut rx) = mpsc::channel::<Vec<u8>>(4096);
            let payload = vec![0xa5u8; case.payload];
            let producer = thread::Builder::new()
                .name("producer".into())
                .spawn(move || {
                    let end = Instant::now() + duration;
                    // check the clock every 256 sends: Instant::now is not free
                    'outer: loop {
                        for _ in 0..256 {
                            if tx.blocking_send(payload.clone()).is_err() {
                                break 'outer;
                            }
                        }
                        if Instant::now() >= end {
                            break;
                        }
                    }
                })?;
            let ring = thread::Builder::new()
                .name("ring".into())
                .spawn(move || ring_thread(cfg, |ring| channel(ring, &mut rx)))?;
            producer.join().unwrap();
            ring.join().unwrap()
        }
    }
}

/// Opens the ring on a `LocalRuntime`, runs `body` next to the driver, then shuts down.
fn ring_thread<B, F>(cfg: Config, body: B) -> io::Result<Outcome>
where
    B: FnOnce(Ring) -> F,
    F: Future<Output = io::Result<Outcome>>,
{
    let rt = Builder::new_current_thread()
        .enable_time()
        .build_local(LocalOptions::default())?;
    let (ring, driver) = Ring::open(cfg)?;
    rt.block_on(async {
        let driver = spawn_local(driver.run());
        let out = body(ring.clone()).await?;
        // the final flush is not part of the measured time
        ring.shutdown().await?;
        driver.await.map_err(io::Error::other)??;
        Ok(out)
    })
}

/// Appends in a loop on the ring thread until `duration` has passed.
async fn direct(ring: Ring, payload: usize, duration: Duration) -> io::Result<Outcome> {
    let payload = vec![0xa5u8; payload];
    let mut appends = 0u64;
    let mut stalls = 0u64;
    let first = ring.write_pos();
    let start = Instant::now();
    loop {
        for _ in 0..256 {
            // try_append first so that a full runway is counted; `append` then waits for the disk
            if ring.try_append(&payload).is_err() {
                stalls += 1;
                ring.append(&payload).await.map_err(io::Error::other)?;
            }
        }
        appends += 256;
        if start.elapsed() >= duration {
            break;
        }
    }
    Ok(Outcome {
        appends,
        bytes: ring.write_pos() - first,
        elapsed: start.elapsed(),
        stalls,
    })
}

/// Appends whatever the producer thread sends, like the example's ingest task.
async fn channel(ring: Ring, rx: &mut mpsc::Receiver<Vec<u8>>) -> io::Result<Outcome> {
    let mut batch = Vec::with_capacity(512);
    let mut appends = 0u64;
    let mut stalls = 0u64;
    let first = ring.write_pos();
    let start = Instant::now();
    while rx.recv_many(&mut batch, 512).await > 0 {
        for p in batch.drain(..) {
            if ring.try_append(&p).is_err() {
                stalls += 1;
                ring.append(&p).await.map_err(io::Error::other)?;
            }
            appends += 1;
        }
    }
    Ok(Outcome {
        appends,
        bytes: ring.write_pos() - first,
        elapsed: start.elapsed(),
        stalls,
    })
}
