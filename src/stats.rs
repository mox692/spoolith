//! Flush and stall statistics, behind the `metrics` feature.
//!
//! Without the feature, `Stats` is a zero-sized type whose methods do nothing, so the call
//! sites need no `cfg` and the default build pays nothing: no fields, no clock reads. With it,
//! the counters are updated once per flush, stall and driver wake-up, never per record.

pub(crate) use imp::Stats;
#[cfg(feature = "metrics")]
pub use imp::{Log2Histogram, RingStats};

#[cfg(feature = "metrics")]
mod imp {
    use std::cell::RefCell;
    use std::time::Instant;

    use crate::header::HEADER_SIZE;

    /// Counters of a ring since it was opened. Subtract two snapshots with
    /// [`RingStats::since`] to get the numbers for a time window.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct RingStats {
        /// Completed flushes. Each one is one sync.
        pub flushes: u64,
        /// Ring bytes made durable (record frames and segment padding).
        pub flushed_bytes: u64,
        /// Header bytes written, one header per completed flush.
        pub header_bytes: u64,
        pub flush_failures: u64,
        /// Calls to `Ring::append` that had to wait: for a flush to free the runway, for a
        /// blocking reader to move on, or for a `SharedSlice` to be dropped.
        pub stalls: u64,
        /// Total time those calls waited.
        pub stall_nanos: u64,
        /// Times the driver woke up from waiting: an append kicking it, a commit, a remote
        /// subscribe request, or a timer.
        pub driver_wakeups: u64,
        /// From submitting a flush to the I/O thread until it completed, in nanoseconds.
        pub flush_latency: Log2Histogram,
        /// Ring bytes per completed flush (0 for a header-only flush).
        pub flush_size: Log2Histogram,
    }

    impl RingStats {
        /// What happened between `earlier` and `self`.
        pub fn since(&self, earlier: &RingStats) -> RingStats {
            RingStats {
                flushes: self.flushes - earlier.flushes,
                flushed_bytes: self.flushed_bytes - earlier.flushed_bytes,
                header_bytes: self.header_bytes - earlier.header_bytes,
                flush_failures: self.flush_failures - earlier.flush_failures,
                stalls: self.stalls - earlier.stalls,
                stall_nanos: self.stall_nanos - earlier.stall_nanos,
                driver_wakeups: self.driver_wakeups - earlier.driver_wakeups,
                flush_latency: self.flush_latency.since(&earlier.flush_latency),
                flush_size: self.flush_size.since(&earlier.flush_size),
            }
        }
    }

    /// A histogram with power-of-two buckets: fixed size, no allocation, accurate to a factor
    /// of 2. Bucket `i` counts the values in `[2^i, 2^(i+1))`; bucket 0 also counts 0.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct Log2Histogram {
        pub buckets: [u64; 64],
    }

    impl Default for Log2Histogram {
        fn default() -> Self {
            Log2Histogram { buckets: [0; 64] }
        }
    }

    impl Log2Histogram {
        pub(crate) fn record(&mut self, value: u64) {
            self.buckets[(63 - (value | 1).leading_zeros()) as usize] += 1;
        }

        /// Number of recorded values.
        pub fn count(&self) -> u64 {
            self.buckets.iter().sum()
        }

        /// Upper bound of the bucket holding the `q` quantile (`0.0..=1.0`), or 0 if empty.
        pub fn quantile_upper(&self, q: f64) -> u64 {
            let count = self.count();
            if count == 0 {
                return 0;
            }
            let rank = ((q * count as f64).ceil() as u64).clamp(1, count);
            let mut seen = 0;
            for (i, &n) in self.buckets.iter().enumerate() {
                seen += n;
                if seen >= rank {
                    return u64::MAX >> (63 - i);
                }
            }
            unreachable!("rank is at most count")
        }

        /// What was recorded between `earlier` and `self`.
        pub fn since(&self, earlier: &Log2Histogram) -> Log2Histogram {
            let mut out = *self;
            for (b, e) in out.buckets.iter_mut().zip(&earlier.buckets) {
                *b -= e;
            }
            out
        }
    }

    // boxed: inline, the ~1 KiB of histograms would spread the hot fields of the ring's state
    // over more cache lines and slow down every append
    pub(crate) struct Stats(Box<RefCell<RingStats>>);

    pub(crate) type Timer = Instant;

    impl Stats {
        pub fn new() -> Stats {
            Stats(Box::new(RefCell::new(RingStats::default())))
        }

        pub fn timer(&self) -> Timer {
            Instant::now()
        }

        pub fn flush_done(&self, bytes: u64, started: Timer) {
            let mut s = self.0.borrow_mut();
            s.flushes += 1;
            s.flushed_bytes += bytes;
            s.header_bytes += HEADER_SIZE as u64;
            s.flush_latency.record(nanos(started));
            s.flush_size.record(bytes);
        }

        pub fn flush_failed(&self) {
            self.0.borrow_mut().flush_failures += 1;
        }

        pub fn stall_done(&self, started: Timer) {
            let mut s = self.0.borrow_mut();
            s.stalls += 1;
            s.stall_nanos += nanos(started);
        }

        pub fn driver_woke(&self) {
            self.0.borrow_mut().driver_wakeups += 1;
        }

        pub fn snapshot(&self) -> RingStats {
            *self.0.borrow()
        }
    }

    fn nanos(since: Instant) -> u64 {
        since.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
    }
}

#[cfg(not(feature = "metrics"))]
mod imp {
    pub(crate) struct Stats;

    #[derive(Clone, Copy)]
    pub(crate) struct Timer;

    impl Stats {
        #[inline(always)]
        pub fn new() -> Stats {
            Stats
        }

        #[inline(always)]
        pub fn timer(&self) -> Timer {
            Timer
        }

        #[inline(always)]
        pub fn flush_done(&self, _bytes: u64, _started: Timer) {}

        #[inline(always)]
        pub fn flush_failed(&self) {}

        #[inline(always)]
        pub fn stall_done(&self, _started: Timer) {}

        #[inline(always)]
        pub fn driver_woke(&self) {}
    }
}

#[cfg(all(test, feature = "metrics"))]
mod tests {
    use super::Log2Histogram;

    #[test]
    fn log2_buckets() {
        let mut h = Log2Histogram::default();
        for v in [0, 1, 2, 3, 4, 1000, u64::MAX] {
            h.record(v);
        }
        assert_eq!(h.buckets[0], 2);
        assert_eq!(h.buckets[1], 2);
        assert_eq!(h.buckets[2], 1);
        assert_eq!(h.buckets[9], 1);
        assert_eq!(h.buckets[63], 1);
        assert_eq!(h.count(), 7);
    }

    #[test]
    fn quantile_upper() {
        let mut h = Log2Histogram::default();
        assert_eq!(h.quantile_upper(0.5), 0);
        for _ in 0..99 {
            h.record(10);
        }
        h.record(5000);
        assert_eq!(h.quantile_upper(0.5), 15);
        assert_eq!(h.quantile_upper(0.99), 15);
        assert_eq!(h.quantile_upper(1.0), 8191);
        assert_eq!(h.quantile_upper(0.0), 15);
    }

    #[test]
    fn since() {
        let mut a = Log2Histogram::default();
        a.record(10);
        let mut b = a;
        b.record(10);
        b.record(100);
        let d = b.since(&a);
        assert_eq!(d.count(), 2);
        assert_eq!(d.buckets[3], 1);
        assert_eq!(d.buckets[6], 1);
    }
}
