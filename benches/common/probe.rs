//! CPU and memory over the measured window of a run.
//!
//! Start the probe right before the measured loop and finish it right after, while every
//! measured thread is still alive. Sampling allocates nothing inside the window, so
//! `allocs_per_append` counts only the code under test.

use std::io;
use std::time::{Duration, Instant};

use super::Metric;
use super::cpu::{CpuSample, CpuUsage, ThreadHandle};
use super::mem::{self, HeapSample, RssSampler};

const RSS_INTERVAL: Duration = Duration::from_millis(50);

/// Measures the given threads and the process memory between `start` and `finish`.
pub struct Probe {
    start: Instant,
    threads: Vec<(ThreadHandle, CpuSample)>,
    heap: HeapSample,
    rss: RssSampler,
}

/// What a [`Probe`] measured.
pub struct ProbeResult {
    pub wall: Duration,
    /// In the order given to [`Probe::start`].
    pub threads: Vec<(&'static str, CpuUsage)>,
    pub allocs: u64,
    pub alloc_bytes: u64,
    pub heap_peak: u64,
    /// Median of the RSS samples taken during the window.
    pub rss: u64,
    pub rss_peak: u64,
}

impl Probe {
    /// Starts measuring the threads named in `threads` (they must already be running). `expected`
    /// is how long the window will roughly last, to size the RSS sample buffer.
    pub fn start(threads: &[&'static str], expected: Duration) -> io::Result<Probe> {
        let threads = threads
            .iter()
            .map(|name| ThreadHandle::find(name, Duration::from_secs(1)))
            .collect::<io::Result<Vec<_>>>()?;
        let capacity = (expected.as_secs_f64() / RSS_INTERVAL.as_secs_f64()) as usize * 2 + 16;
        let rss = RssSampler::start(RSS_INTERVAL, capacity)?;
        let threads = threads
            .into_iter()
            .map(|t| t.sample().map(|s| (t, s)))
            .collect::<io::Result<Vec<_>>>()?;
        mem::reset_heap_peak();
        let heap = HeapSample::now();
        Ok(Probe {
            start: Instant::now(),
            threads,
            heap,
            rss,
        })
    }

    /// Ends the window.
    pub fn finish(self) -> io::Result<ProbeResult> {
        let wall = self.start.elapsed();
        let heap = HeapSample::now();
        let heap_peak = mem::heap_peak();
        let threads = self
            .threads
            .iter()
            .map(|(t, before)| t.sample().map(|now| (t.name, now.since(before))))
            .collect::<io::Result<Vec<_>>>()?;
        let mut samples = self.rss.stop();
        if samples.is_empty() {
            samples.push(mem::rss()?);
        }
        samples.sort_unstable();
        Ok(ProbeResult {
            wall,
            threads,
            allocs: heap.allocs - self.heap.allocs,
            alloc_bytes: heap.alloc_bytes - self.heap.alloc_bytes,
            heap_peak,
            rss: samples[samples.len() / 2],
            rss_peak: mem::rss_peak()?,
        })
    }
}

impl ProbeResult {
    /// The standard CPU and memory metrics. `appends` is the work done in the window; the CPU
    /// per append is charged to the first thread, the one doing the appends.
    pub fn metrics(&self, appends: u64) -> Vec<Metric> {
        let wall = self.wall.as_secs_f64();
        let per_append = |x: f64| x / appends.max(1) as f64;
        let mib = |b: u64| b as f64 / (1 << 20) as f64;
        let mut out = Vec::new();
        for (name, usage) in &self.threads {
            let key = name.replace('-', "_");
            out.push(Metric::new(
                &format!("{key}_cpu_util"),
                &format!("{name} cpu"),
                "ratio",
                2,
                usage.cpu.as_secs_f64() / wall,
            ));
            out.push(
                Metric::new(
                    &format!("{key}_sys_ratio"),
                    &format!("{name} sys"),
                    "ratio",
                    2,
                    usage.sys_ratio,
                )
                .json_only(),
            );
            out.push(
                Metric::new(
                    &format!("{key}_vcsw_per_sec"),
                    &format!("{name} vcsw/s"),
                    "1/s",
                    0,
                    usage.voluntary as f64 / wall,
                )
                .json_only(),
            );
            out.push(
                Metric::new(
                    &format!("{key}_ivcsw_per_sec"),
                    &format!("{name} ivcsw/s"),
                    "1/s",
                    0,
                    usage.involuntary as f64 / wall,
                )
                .json_only(),
            );
        }
        if let Some((name, usage)) = self.threads.first() {
            out.push(Metric::new(
                &format!("{}_cpu_ns_per_append", name.replace('-', "_")),
                "cpu ns/append",
                "ns",
                1,
                per_append(usage.cpu.as_nanos() as f64),
            ));
        }
        let total: Duration = self.threads.iter().map(|(_, u)| u.cpu).sum();
        out.push(
            Metric::new(
                "total_cpu_ns_per_append",
                "total cpu ns/append",
                "ns",
                1,
                per_append(total.as_nanos() as f64),
            )
            .json_only(),
        );
        out.push(Metric::new(
            "allocs_per_append",
            "allocs/append",
            "count",
            3,
            per_append(self.allocs as f64),
        ));
        out.push(
            Metric::new(
                "alloc_bytes_per_append",
                "alloc B/append",
                "B",
                1,
                per_append(self.alloc_bytes as f64),
            )
            .json_only(),
        );
        out.push(Metric::new("rss_mib", "rss MiB", "MiB", 1, mib(self.rss)));
        out.push(
            Metric::new("rss_peak_mib", "rss peak MiB", "MiB", 1, mib(self.rss_peak)).json_only(),
        );
        out.push(
            Metric::new(
                "heap_peak_mib",
                "heap peak MiB",
                "MiB",
                1,
                mib(self.heap_peak),
            )
            .json_only(),
        );
        out
    }
}
