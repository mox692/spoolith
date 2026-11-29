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
//! limited by whichever of append, channel or disk is slowest (`stalled` shows if the disk
//! was).
//!
//! `cargo bench --bench throughput -- [SECONDS] [DIR] [OPTIONS]` (options: `benches/common`)
//!
//! DIR defaults to `$TMPDIR`. Put it on the disk you care about: tmpfs measures no I/O.

use std::io;
use std::path::Path;
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::{Duration, Instant};

use spoolith::{ChecksumMode, Config, Ring, SyncMode};
use tokio::sync::mpsc;

use crate::common::flush::FlushProbe;
use crate::common::probe::{Probe, ProbeResult};
use crate::common::ring::{self, ring_thread};
use crate::common::{self, Metric};

const PAYLOADS: [usize; 4] = [16, 64, 256, 1024];

#[derive(Clone, Copy)]
enum Source {
    Direct,
    Channel,
}

pub struct Case {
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
    probe: ProbeResult,
    /// Empty without the `metrics` feature.
    flush: Vec<Metric>,
}

/// All cases, in table order.
pub fn cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for source in [Source::Direct, Source::Channel] {
        // `sync = none` separates the cost of fdatasync from the rest
        for (sync, checksum) in [
            (SyncMode::Data, ChecksumMode::None),
            (SyncMode::None, ChecksumMode::None),
            (SyncMode::Data, ChecksumMode::PerRecord),
        ] {
            for payload in PAYLOADS {
                cases.push(Case {
                    source,
                    payload,
                    sync,
                    checksum,
                });
            }
        }
    }
    cases
}

impl Case {
    fn source_name(&self) -> &'static str {
        match self.source {
            Source::Direct => "direct",
            Source::Channel => "channel",
        }
    }

    fn sync_name(&self) -> &'static str {
        match self.sync {
            SyncMode::None => "none",
            SyncMode::Data => "data",
            SyncMode::Full => "full",
        }
    }

    fn crc_name(&self) -> &'static str {
        match self.checksum {
            ChecksumMode::None => "none",
            ChecksumMode::PerRecord => "record",
        }
    }
}

impl common::Case for Case {
    fn name(&self) -> String {
        format!(
            "throughput/{}/{}B/{}/{}",
            self.source_name(),
            self.payload,
            self.sync_name(),
            self.crc_name()
        )
    }

    fn params(&self) -> Vec<(&'static str, String)> {
        vec![
            ("source", self.source_name().into()),
            ("payload", format!("{}B", self.payload)),
            ("sync", self.sync_name().into()),
            ("crc", self.crc_name().into()),
        ]
    }

    fn run(&self, dir: &Path, duration: Duration) -> io::Result<Vec<Metric>> {
        let path = dir.join("bench.ring");
        let mut cfg = ring::config(&path);
        cfg.sync = self.sync;
        cfg.checksum = self.checksum;
        let out = run(self, cfg, duration)?;
        // the file is 64 MiB; do not keep one per run until the parent cleans up
        std::fs::remove_file(&path)?;
        let secs = out.elapsed.as_secs_f64();
        let mut metrics = vec![
            Metric::new(
                "appends_per_sec",
                "appends/s",
                "1/s",
                0,
                out.appends as f64 / secs,
            ),
            Metric::new(
                "mib_per_sec",
                "MiB/s",
                "MiB/s",
                1,
                out.bytes as f64 / secs / (1 << 20) as f64,
            ),
            Metric::new(
                "ns_per_append",
                "ns/append",
                "ns",
                0,
                secs * 1e9 / out.appends as f64,
            ),
            Metric::new("stalls", "stalled", "count", 0, out.stalls as f64),
        ];
        metrics.extend(out.probe.metrics(out.appends));
        metrics.extend(out.flush);
        Ok(metrics)
    }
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
            // the producer must outlive the probe on the ring thread, which samples its CPU
            let (release_tx, release_rx) = std_mpsc::channel::<()>();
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
                    drop(tx);
                    // returns once the ring thread is done measuring, or has failed
                    let _ = release_rx.recv();
                })?;
            let ring = thread::Builder::new().name("ring".into()).spawn(move || {
                ring_thread(cfg, |ring| channel(ring, &mut rx, duration, release_tx))
            })?;
            producer.join().unwrap();
            ring.join().unwrap()
        }
    }
}

/// Appends in a loop on the ring thread until `duration` has passed.
async fn direct(ring: Ring, payload: usize, duration: Duration) -> io::Result<Outcome> {
    let payload = vec![0xa5u8; payload];
    let mut appends = 0u64;
    let mut stalls = 0u64;
    let first = ring.write_pos();
    let probe = Probe::start(&["ring", "ring-flush"], duration)?;
    let flush = FlushProbe::start(&ring);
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
    let elapsed = start.elapsed();
    let flush = flush.finish(&ring, appends * payload.len() as u64);
    Ok(Outcome {
        appends,
        bytes: ring.write_pos() - first,
        elapsed,
        stalls,
        probe: probe.finish()?,
        flush,
    })
}

/// Appends whatever the producer thread sends, like the example's ingest task. `release` lets
/// the producer exit once it has been measured.
async fn channel(
    ring: Ring,
    rx: &mut mpsc::Receiver<Vec<u8>>,
    duration: Duration,
    release: std_mpsc::Sender<()>,
) -> io::Result<Outcome> {
    let mut batch = Vec::with_capacity(512);
    let mut appends = 0u64;
    let mut payload_bytes = 0u64;
    let mut stalls = 0u64;
    let first = ring.write_pos();
    let probe = Probe::start(&["ring", "ring-flush", "producer"], duration)?;
    let flush = FlushProbe::start(&ring);
    let start = Instant::now();
    while rx.recv_many(&mut batch, 512).await > 0 {
        for p in batch.drain(..) {
            if ring.try_append(&p).is_err() {
                stalls += 1;
                ring.append(&p).await.map_err(io::Error::other)?;
            }
            appends += 1;
            payload_bytes += p.len() as u64;
        }
    }
    let elapsed = start.elapsed();
    let flush = flush.finish(&ring, payload_bytes);
    let probe = probe.finish()?;
    let _ = release.send(());
    Ok(Outcome {
        appends,
        bytes: ring.write_pos() - first,
        elapsed,
        stalls,
        probe,
        flush,
    })
}
