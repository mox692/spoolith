//! Fixed-rate ingest: CAN-like 21-byte frames from a producer thread at a fixed rate, as in
//! `examples/local_runtime.rs`.
//!
//! ```text
//!  "producer" (std thread, paced) ──mpsc──▶ "ring" (LocalRuntime): append ──FlushJob──▶ "ring-flush"
//! ```
//!
//! Unlike the throughput bench, the ring is not saturated, so this shows what a given input
//! rate costs: the CPU share of each thread and how long appends take.
//!
//! - `batch`: time to append one batch taken from the channel (`recv_many`).
//! - `lat`: from the producer sending a frame until it is appended. Taken for the oldest frame
//!   of each batch, so it includes the time spent waiting in the channel.
//! - `stall`: how long an append waited for a full runway (0 when it never happened).

use std::io;
use std::path::Path;
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::{Duration, Instant};

use spoolith::{Config, Ring};
use tokio::sync::mpsc;

use crate::common::flush::FlushProbe;
use crate::common::hist::{Hist, Unit};
use crate::common::probe::{Probe, ProbeResult};
use crate::common::ring::{self, ring_thread};
use crate::common::{self, Metric};

/// Frames per second.
const RATES: [u64; 3] = [10_000, 100_000, 1_000_000];
const FLUSH_INTERVALS: [Duration; 2] = [Duration::from_millis(10), Duration::from_secs(1)];

/// The producer sends whatever has become due, then sleeps this long. Short enough that frames
/// arrive spread out rather than in large bursts.
const PRODUCER_TICK: Duration = Duration::from_micros(100);

/// A classic CAN frame, stamped with the time it was sent (ns since the run started).
#[derive(Clone, Copy)]
struct Frame {
    sent_ns: u64,
    id: u32,
    dlc: u8,
    data: [u8; 8],
}

impl Frame {
    const LEN: usize = 21;

    fn encode(&self) -> [u8; Self::LEN] {
        let mut buf = [0; Self::LEN];
        buf[..8].copy_from_slice(&self.sent_ns.to_le_bytes());
        buf[8..12].copy_from_slice(&self.id.to_le_bytes());
        buf[12] = self.dlc;
        buf[13..].copy_from_slice(&self.data);
        buf
    }
}

pub struct Case {
    rate: u64,
    flush_interval: Duration,
}

/// All cases, in table order.
pub fn cases() -> Vec<Case> {
    FLUSH_INTERVALS
        .into_iter()
        .flat_map(|flush_interval| {
            RATES.into_iter().map(move |rate| Case {
                rate,
                flush_interval,
            })
        })
        .collect()
}

impl Case {
    fn rate_name(&self) -> String {
        match self.rate {
            r if r.is_multiple_of(1_000_000) => format!("{}M", r / 1_000_000),
            r if r.is_multiple_of(1_000) => format!("{}k", r / 1_000),
            r => r.to_string(),
        }
    }

    fn interval_name(&self) -> String {
        let ms = self.flush_interval.as_millis();
        if ms.is_multiple_of(1000) {
            format!("{}s", ms / 1000)
        } else {
            format!("{ms}ms")
        }
    }
}

impl common::Case for Case {
    fn name(&self) -> String {
        format!(
            "fixed-rate/channel/{}B/data/none/{}/{}",
            Frame::LEN,
            self.rate_name(),
            self.interval_name()
        )
    }

    fn params(&self) -> Vec<(&'static str, String)> {
        vec![("rate", self.rate_name()), ("flush", self.interval_name())]
    }

    fn run(&self, dir: &Path, duration: Duration) -> io::Result<Vec<Metric>> {
        let path = dir.join("bench.ring");
        let mut cfg = ring::config(&path);
        cfg.flush_interval = self.flush_interval;
        let metrics = measure(cfg, self.rate, duration)?;
        // the file is 64 MiB; do not keep one per run until the parent cleans up
        std::fs::remove_file(&path)?;
        Ok(metrics)
    }
}

/// Runs the fixed-rate ingest with `cfg` at `rate` frames per second and returns its metrics.
/// Other scenarios reuse it with their own ring geometry.
pub fn measure(cfg: Config, rate: u64, duration: Duration) -> io::Result<Vec<Metric>> {
    let out = run(cfg, rate, duration)?;
    let mut metrics = vec![Metric::new(
        "appends_per_sec",
        "appends/s",
        "1/s",
        0,
        out.appends as f64 / out.elapsed.as_secs_f64(),
    )];
    metrics.extend(out.probe.metrics(out.appends));
    metrics.extend(out.flush);
    metrics.push(
        Metric::new(
            "batch_mean",
            "batch",
            "count",
            1,
            out.appends as f64 / out.batches.max(1) as f64,
        )
        .json_only(),
    );
    metrics.extend(out.batch.metrics("batch", "batch", Unit::Nanos));
    metrics.extend(out.latency.metrics("lat", "lat", Unit::Micros));
    metrics.push(Metric::new("stalls", "stalled", "count", 0, out.stalls as f64).json_only());
    metrics.extend(
        out.stall
            .metrics("stall", "stall", Unit::Micros)
            .into_iter()
            .map(Metric::json_only),
    );
    Ok(metrics)
}

struct Outcome {
    appends: u64,
    batches: u64,
    elapsed: Duration,
    stalls: u64,
    batch: Hist,
    latency: Hist,
    stall: Hist,
    probe: ProbeResult,
    flush: Vec<Metric>,
}

fn run(cfg: Config, rate: u64, duration: Duration) -> io::Result<Outcome> {
    let (tx, mut rx) = mpsc::channel::<Frame>(4096);
    // the producer starts once the ring is open and the probe is running, so the setup does not
    // leave a backlog in the channel; it exits only after the probe has sampled it
    let (go_tx, go_rx) = std_mpsc::channel::<Instant>();
    let (release_tx, release_rx) = std_mpsc::channel::<()>();
    let producer = thread::Builder::new()
        .name("producer".into())
        .spawn(move || {
            if let Ok(origin) = go_rx.recv() {
                produce(&tx, origin, rate, duration);
            }
            drop(tx);
            let _ = release_rx.recv();
        })?;
    let ring = thread::Builder::new().name("ring".into()).spawn(move || {
        ring_thread(cfg, |ring| {
            ingest(ring, &mut rx, duration, go_tx, release_tx)
        })
    })?;
    producer.join().unwrap();
    ring.join().unwrap()
}

/// Sends `rate` frames per second for `duration`, stamped relative to `origin`.
fn produce(tx: &mpsc::Sender<Frame>, origin: Instant, rate: u64, duration: Duration) {
    const IDS: [u32; 4] = [0x0c0, 0x1a0, 0x2f0, 0x7e8];
    let mut sent = 0u64;
    loop {
        let elapsed = origin.elapsed();
        if elapsed >= duration {
            return;
        }
        let due = (elapsed.as_secs_f64() * rate as f64) as u64;
        while sent < due {
            let frame = Frame {
                sent_ns: origin.elapsed().as_nanos() as u64,
                id: IDS[sent as usize % IDS.len()],
                dlc: 8,
                data: sent.to_le_bytes(),
            };
            if tx.blocking_send(frame).is_err() {
                // the ring thread is gone; it reports the error
                return;
            }
            sent += 1;
        }
        thread::sleep(PRODUCER_TICK);
    }
}

/// Appends the frames the producer sends, like the example's ingest task.
async fn ingest(
    ring: Ring,
    rx: &mut mpsc::Receiver<Frame>,
    duration: Duration,
    go: std_mpsc::Sender<Instant>,
    release: std_mpsc::Sender<()>,
) -> io::Result<Outcome> {
    let mut batch = Vec::with_capacity(512);
    let (mut batch_hist, mut latency, mut stall) = (Hist::new(), Hist::new(), Hist::new());
    let (mut appends, mut batches, mut stalls) = (0u64, 0u64, 0u64);
    let probe = Probe::start(&["ring", "ring-flush", "producer"], duration)?;
    let flush = FlushProbe::start(&ring);
    let origin = Instant::now();
    go.send(origin).map_err(io::Error::other)?;
    while rx.recv_many(&mut batch, 512).await > 0 {
        let start = Instant::now();
        let oldest = batch[0].sent_ns;
        for frame in batch.drain(..) {
            let buf = frame.encode();
            if ring.try_append(&buf).is_err() {
                stalls += 1;
                let t = Instant::now();
                ring.append(&buf).await.map_err(io::Error::other)?;
                stall.record(t.elapsed());
            }
            appends += 1;
        }
        let end = Instant::now();
        batch_hist.record(end - start);
        let appended_ns = (end - origin).as_nanos() as u64;
        latency.record(Duration::from_nanos(appended_ns.saturating_sub(oldest)));
        batches += 1;
    }
    let elapsed = origin.elapsed();
    let flush = flush.finish(&ring, appends * Frame::LEN as u64);
    let probe = probe.finish()?;
    let _ = release.send(());
    Ok(Outcome {
        appends,
        batches,
        elapsed,
        stalls,
        batch: batch_hist,
        latency,
        stall,
        probe,
        flush,
    })
}
