pub mod checker;
pub mod disk;
pub mod record;
pub mod ring;
pub mod uploader;
pub mod watchdog;

use std::panic::resume_unwind;
use std::path::Path;
use std::thread::ScopedJoinHandle;
use std::time::Duration;

use spoolith::{Config, SyncMode};
use tokio::runtime::{Builder, LocalOptions, LocalRuntime};

/// The size of a ring.
#[derive(Clone, Copy, Debug)]
pub struct Shape {
    pub segment_size: u32,
    pub memory_segments: u32,
    pub disk_segments: u32,
    pub runway_segments: u32,
}

/// The smallest ring there can be. The writer waits for a flush at every segment.
pub const TINY: Shape = Shape {
    segment_size: 4 << 10,
    memory_segments: 2,
    disk_segments: 3,
    runway_segments: 1,
};

/// Laps hundreds of times within a second.
pub const SMALL: Shape = Shape {
    segment_size: 4 << 10,
    memory_segments: 4,
    disk_segments: 16,
    runway_segments: 2,
};

/// The largest runway for its memory. The disk is not a multiple of the memory, so the two wrap
/// at different places.
pub const ODD: Shape = Shape {
    segment_size: 4 << 10,
    memory_segments: 8,
    disk_segments: 21,
    runway_segments: 7,
};

pub const MEDIUM: Shape = Shape {
    segment_size: 64 << 10,
    memory_segments: 16,
    disk_segments: 64,
    runway_segments: 4,
};

/// The default segment size.
pub const LARGE: Shape = Shape {
    segment_size: 1 << 20,
    memory_segments: 16,
    disk_segments: 64,
    runway_segments: 8,
};

/// Segments as large as in `LARGE`, but a disk small enough to lap many times.
pub const BIG_SEGMENTS: Shape = Shape {
    segment_size: 1 << 20,
    memory_segments: 4,
    disk_segments: 12,
    runway_segments: 2,
};

impl Shape {
    pub fn config(&self, path: &Path) -> Config {
        let mut cfg = Config::new(path, self.disk_segments);
        cfg.segment_size = self.segment_size;
        cfg.memory_segments = self.memory_segments;
        cfg.runway_segments = self.runway_segments;
        cfg.max_flush_bytes =
            u64::from(self.segment_size) * u64::from(self.runway_segments.div_ceil(2));
        cfg.flush_threshold = cfg.max_flush_bytes;
        cfg.flush_interval = Duration::from_millis(5);
        // these tests cannot cut the power, and syncing is slow, above all on macOS
        cfg.sync = SyncMode::None;
        cfg
    }

    pub fn disk_bytes(&self) -> u64 {
        u64::from(self.segment_size) * u64::from(self.disk_segments)
    }

    /// Segments that stay readable behind the one being written.
    pub fn history_segments(&self) -> u64 {
        u64::from(self.disk_segments - 1 - self.runway_segments)
    }

    /// The longest payload, as `Ring::max_payload`.
    pub fn max_payload(&self) -> usize {
        self.segment_size as usize - 8
    }
}

pub fn runtime() -> LocalRuntime {
    Builder::new_current_thread()
        .enable_time()
        .build_local(LocalOptions::default())
        .unwrap()
}

/// Joins the thread. If it panicked, panics with the same message.
pub fn join<T>(thread: ScopedJoinHandle<'_, T>) -> T {
    thread.join().unwrap_or_else(|e| resume_unwind(e))
}

/// SplitMix64. The same seed gives the same inputs; how the threads interleave still differs.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number in `min..=max`. Slightly biased, which does not matter here.
    pub fn range(&mut self, min: usize, max: usize) -> usize {
        min + (self.next() % (max - min + 1) as u64) as usize
    }
}
