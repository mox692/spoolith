//! Flush statistics over the measured window, from `Ring::stats`.
//!
//! Needs the crate's `metrics` feature. Without it, `FlushProbe` reports nothing, so a bench
//! can use it unconditionally and still build without the feature.
//!
//! The flush size and latency quantiles come from power-of-two buckets: each value is the
//! upper bound of its bucket, so it is accurate to a factor of 2.

#[cfg(feature = "metrics")]
pub use imp::FlushProbe;
#[cfg(not(feature = "metrics"))]
pub use off::FlushProbe;

#[cfg(feature = "metrics")]
mod imp {
    use std::path::Path;
    use std::time::Instant;

    use spoolith::{Ring, RingStats};

    use crate::common::{Metric, procfs};

    /// Flush statistics between `start` and `finish`.
    pub struct FlushProbe {
        before: RingStats,
        write_pos: u64,
        block_writes: Option<u64>,
        start: Instant,
    }

    impl FlushProbe {
        /// Starts the window. Call it on the ring thread, right before the measured loop.
        pub fn start(ring: &Ring) -> FlushProbe {
            FlushProbe {
                before: ring.stats(),
                write_pos: ring.write_pos(),
                block_writes: block_write_bytes(),
                start: Instant::now(),
            }
        }

        /// Ends the window. `payload_bytes` is what the bench appended, to compute how many
        /// bytes reached the file per byte of payload.
        pub fn finish(self, ring: &Ring, payload_bytes: u64) -> Vec<Metric> {
            let wall = self.start.elapsed().as_secs_f64();
            let s = ring.stats().since(&self.before);
            let block = block_write_bytes()
                .zip(self.block_writes)
                .map(|(now, before)| now - before);
            let kib = |b: u64| b as f64 / 1024.0;
            let us = |ns: u64| ns as f64 / 1e3;
            let per_payload = |b: u64| b as f64 / payload_bytes.max(1) as f64;
            // Ring bytes per payload byte (frame headers, padding), times the share the headers
            // add to each flush. Taking the ring bytes from the write position rather than from
            // the flushes keeps the data still unflushed at the end of the window from making it
            // look smaller.
            let ring_bytes = ring.write_pos() - self.write_pos;
            let header_share = s.header_bytes as f64 / s.flushed_bytes.max(1) as f64;
            let wamp = per_payload(ring_bytes) * (1.0 + header_share);
            let mut out = vec![
                Metric::new(
                    "flushes_per_sec",
                    "flush/s",
                    "1/s",
                    1,
                    s.flushes as f64 / wall,
                ),
                Metric::new(
                    "flush_mean_kib",
                    "flush KiB",
                    "KiB",
                    1,
                    kib(s.flushed_bytes) / s.flushes.max(1) as f64,
                ),
                Metric::new(
                    "flush_size_p50_kib",
                    "flush p50 KiB",
                    "KiB",
                    1,
                    kib(s.flush_size.quantile_upper(0.5)),
                )
                .json_only(),
                Metric::new(
                    "flush_size_p99_kib",
                    "flush p99 KiB",
                    "KiB",
                    1,
                    kib(s.flush_size.quantile_upper(0.99)),
                )
                .json_only(),
                Metric::new(
                    "flush_latency_p50_us",
                    "flush p50 us",
                    "us",
                    0,
                    us(s.flush_latency.quantile_upper(0.5)),
                )
                .json_only(),
                Metric::new(
                    "flush_latency_p99_us",
                    "flush p99 us",
                    "us",
                    0,
                    us(s.flush_latency.quantile_upper(0.99)),
                ),
                Metric::new(
                    "flush_latency_max_us",
                    "flush max us",
                    "us",
                    0,
                    us(s.flush_latency.quantile_upper(1.0)),
                )
                .json_only(),
                Metric::new("write_amplification", "wamp", "ratio", 2, wamp),
                Metric::new(
                    "flush_failures",
                    "flush failures",
                    "count",
                    0,
                    s.flush_failures as f64,
                )
                .json_only(),
                Metric::new("ring_stalls", "ring stalls", "count", 0, s.stalls as f64).json_only(),
                Metric::new(
                    "ring_stall_ms",
                    "ring stall ms",
                    "ms",
                    1,
                    s.stall_nanos as f64 / 1e6,
                )
                .json_only(),
                Metric::new(
                    "driver_wakeups_per_sec",
                    "driver wakeups/s",
                    "1/s",
                    0,
                    s.driver_wakeups as f64 / wall,
                )
                .json_only(),
            ];
            // what the process sent to the block layer per byte of payload; 0 on tmpfs, and
            // missing where /proc/self/io is not readable
            if let Some(block) = block {
                out.push(
                    Metric::new(
                        "block_write_amplification",
                        "block wamp",
                        "ratio",
                        2,
                        per_payload(block),
                    )
                    .json_only(),
                );
            }
            out
        }
    }

    fn block_write_bytes() -> Option<u64> {
        let mut buf = [0u8; 1024];
        let io = procfs::read(Path::new("/proc/self/io"), &mut buf).ok()?;
        io.lines()
            .find_map(|l| l.strip_prefix("write_bytes:"))
            .and_then(|v| v.trim().parse().ok())
    }
}

#[cfg(not(feature = "metrics"))]
mod off {
    use spoolith::Ring;

    use crate::common::Metric;

    /// Reports nothing: the `metrics` feature is off.
    pub struct FlushProbe;

    impl FlushProbe {
        /// Does nothing.
        pub fn start(_ring: &Ring) -> FlushProbe {
            FlushProbe
        }

        /// Returns no metrics.
        pub fn finish(self, _ring: &Ring, _payload_bytes: u64) -> Vec<Metric> {
            Vec::new()
        }
    }
}
