//! Memory: the fixed-rate ingest (100k frames/s) with rings of different sizes.
//!
//! The process should hold the memory window (M·S) and little else, whatever the size of the
//! file (D·S). `rss_over_ring` is what the process uses beyond the window; it should stay small
//! and not grow with M or D.
//!
//! The files are preallocated (up to 16 GiB, for 256 MiB × 64), so DIR needs that much free
//! space. The 1 GiB × 64 case (a 64 GiB file) is left out for that reason; growing D from 4× to
//! 64× already shows whether memory depends on D.

use std::io;
use std::path::Path;
use std::time::Duration;

use crate::common::ring;
use crate::common::{self, Metric};
use crate::fixed_rate;

/// Frames per second, a busy but not saturated ring.
const RATE: u64 = 100_000;
/// M·S in MiB.
const WINDOWS_MIB: [u64; 3] = [16, 256, 1024];
/// D as a multiple of M.
const DISK_FACTORS: [u32; 2] = [4, 64];
/// Largest file the cases create.
const MAX_FILE: u64 = 16 << 30;

pub struct Case {
    window_mib: u64,
    disk_factor: u32,
}

/// All cases, in table order.
pub fn cases() -> Vec<Case> {
    WINDOWS_MIB
        .into_iter()
        .flat_map(|window_mib| {
            DISK_FACTORS.into_iter().map(move |disk_factor| Case {
                window_mib,
                disk_factor,
            })
        })
        .filter(|c| (c.window_mib * u64::from(c.disk_factor)) << 20 <= MAX_FILE)
        .collect()
}

impl Case {
    fn window_name(&self) -> String {
        match self.window_mib {
            m if m.is_multiple_of(1024) => format!("{}GiB", m / 1024),
            m => format!("{m}MiB"),
        }
    }
}

impl common::Case for Case {
    fn name(&self) -> String {
        format!(
            "memory/channel/21B/data/none/{}/x{}",
            self.window_name(),
            self.disk_factor
        )
    }

    fn params(&self) -> Vec<(&'static str, String)> {
        vec![
            ("window", self.window_name()),
            ("disk", format!("x{}", self.disk_factor)),
        ]
    }

    fn run(&self, dir: &Path, duration: Duration) -> io::Result<Vec<Metric>> {
        let path = dir.join("bench.ring");
        let mut cfg = ring::config(&path);
        let window = self.window_mib << 20;
        // the segment size and everything sized in segments stay as in the other scenarios
        let segments = (window / u64::from(cfg.segment_size)) as u32;
        cfg.memory_segments = segments;
        cfg.disk_segments = segments * self.disk_factor;
        let mut metrics = fixed_rate::measure(cfg, RATE, duration)?;
        std::fs::remove_file(&path)?;

        let rss = |key: &str| {
            metrics
                .iter()
                .find(|m| m.key == key)
                .map(|m| m.value)
                .ok_or_else(|| io::Error::other(format!("missing metric {key}")))
        };
        let window_mib = self.window_mib as f64;
        let over = rss("rss_mib")? - window_mib;
        let peak_over = rss("rss_peak_mib")? - window_mib;
        metrics.push(Metric::new(
            "rss_over_ring_mib",
            "rss - M·S MiB",
            "MiB",
            1,
            over,
        ));
        metrics.push(
            Metric::new(
                "rss_peak_over_ring_mib",
                "rss peak - M·S MiB",
                "MiB",
                1,
                peak_over,
            )
            .json_only(),
        );
        Ok(metrics)
    }
}
