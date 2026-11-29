//! Latency histograms (HDR: fixed relative error, no allocation when recording).

use std::time::Duration;

use hdrhistogram::Histogram;

use super::Metric;

/// Durations from 1 ns to 60 s, at 3 significant digits.
pub struct Hist(Histogram<u64>);

impl Hist {
    /// Creates an empty histogram. Allocates; do it before the measured window.
    pub fn new() -> Hist {
        Hist(Histogram::new_with_bounds(1, 60_000_000_000, 3).unwrap())
    }

    /// Records one duration; longer than 60 s counts as 60 s.
    pub fn record(&mut self, d: Duration) {
        self.0
            .saturating_record(d.as_nanos().min(u128::from(u64::MAX)) as u64);
    }

    /// p50 / p99 / p99.9 / max as `{key}_{p50,p99,p999,max}_{unit}`, all 0 when nothing was
    /// recorded. p99 and max go in the table; the rest only in the JSON.
    pub fn metrics(&self, key: &str, label: &str, unit: Unit) -> Vec<Metric> {
        let scale = |ns: u64| ns as f64 / unit.nanos();
        let (u, precision) = (unit.name(), unit.precision());
        let points = [
            ("p50", "p50", self.0.value_at_quantile(0.5), false),
            ("p99", "p99", self.0.value_at_quantile(0.99), true),
            ("p999", "p99.9", self.0.value_at_quantile(0.999), false),
            ("max", "max", self.0.max(), true),
        ];
        points
            .into_iter()
            .map(|(k, l, ns, table)| {
                let m = Metric::new(
                    &format!("{key}_{k}_{u}"),
                    &format!("{label} {l} {u}"),
                    u,
                    precision,
                    scale(ns),
                );
                if table { m } else { m.json_only() }
            })
            .collect()
    }
}

/// Unit the histogram values are reported in.
#[derive(Clone, Copy)]
pub enum Unit {
    Nanos,
    Micros,
}

impl Unit {
    fn nanos(self) -> f64 {
        match self {
            Unit::Nanos => 1.0,
            Unit::Micros => 1e3,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Unit::Nanos => "ns",
            Unit::Micros => "us",
        }
    }

    fn precision(self) -> usize {
        match self {
            Unit::Nanos => 0,
            Unit::Micros => 1,
        }
    }
}
