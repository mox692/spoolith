//! Memory of the bench process: heap allocations (through a counting global allocator) and RSS.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::procfs;

/// `System`, counting every allocation of the process (all threads, including the crate's).
struct Counting;

static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
static LIVE: AtomicU64 = AtomicU64::new(0);
static PEAK: AtomicU64 = AtomicU64::new(0);

#[global_allocator]
static GLOBAL: Counting = Counting;

impl Counting {
    fn grow(size: usize) {
        ALLOCS.fetch_add(1, Relaxed);
        ALLOC_BYTES.fetch_add(size as u64, Relaxed);
        let live = LIVE.fetch_add(size as u64, Relaxed) + size as u64;
        PEAK.fetch_max(live, Relaxed);
    }

    fn shrink(size: usize) {
        LIVE.fetch_sub(size as u64, Relaxed);
    }
}

// SAFETY: every call is forwarded to `System` unchanged; the counters only observe.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: same contract as the caller's
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            Self::grow(layout.size());
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: same contract as the caller's
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            Self::grow(layout.size());
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: same contract as the caller's
        unsafe { System.dealloc(ptr, layout) };
        Self::shrink(layout.size());
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: same contract as the caller's
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            // counted as one allocation of the new size replacing the old one
            Self::shrink(layout.size());
            Self::grow(new_size);
        }
        p
    }
}

/// Heap counters at one point in time.
#[derive(Clone, Copy)]
pub struct HeapSample {
    pub allocs: u64,
    pub alloc_bytes: u64,
}

impl HeapSample {
    /// Reads the counters.
    pub fn now() -> HeapSample {
        HeapSample {
            allocs: ALLOCS.load(Relaxed),
            alloc_bytes: ALLOC_BYTES.load(Relaxed),
        }
    }
}

/// Restarts the peak of live heap bytes from the current live bytes.
pub fn reset_heap_peak() {
    PEAK.store(LIVE.load(Relaxed), Relaxed);
}

/// Highest live heap bytes since the last [`reset_heap_peak`].
pub fn heap_peak() -> u64 {
    PEAK.load(Relaxed)
}

/// RSS of this process, in bytes.
pub fn rss() -> io::Result<u64> {
    status_kib("VmRSS:").map(|k| k * 1024)
}

/// Peak RSS of this process since it started, in bytes. Each run is its own process, so this
/// is the peak of the run (including setup, such as prefaulting the ring memory).
pub fn rss_peak() -> io::Result<u64> {
    status_kib("VmHWM:").map(|k| k * 1024)
}

fn status_kib(key: &str) -> io::Result<u64> {
    let path = Path::new("/proc/self/status");
    let mut buf = [0u8; 4096];
    let status = procfs::read(path, &mut buf)?;
    status
        .lines()
        .find_map(|l| l.strip_prefix(key))
        .and_then(|v| v.trim().strip_suffix("kB"))
        .and_then(|v| v.trim().parse().ok())
        .ok_or_else(|| procfs::malformed(path))
}

/// Samples RSS on a background thread at a fixed interval.
pub struct RssSampler {
    stop: Arc<AtomicBool>,
    samples: Arc<Mutex<Vec<u64>>>,
    thread: JoinHandle<()>,
}

impl RssSampler {
    /// Starts sampling. `capacity` samples are reserved up front so the sampler does not
    /// allocate while it runs.
    pub fn start(interval: Duration, capacity: usize) -> io::Result<RssSampler> {
        let stop = Arc::new(AtomicBool::new(false));
        let samples = Arc::new(Mutex::new(Vec::with_capacity(capacity)));
        let thread = thread::Builder::new().name("rss-sampler".into()).spawn({
            let (stop, samples) = (stop.clone(), samples.clone());
            move || {
                while !stop.load(Relaxed) {
                    if let Ok(rss) = rss() {
                        let mut s = samples.lock().unwrap();
                        if s.len() < s.capacity() {
                            s.push(rss);
                        }
                    }
                    thread::sleep(interval);
                }
            }
        })?;
        Ok(RssSampler {
            stop,
            samples,
            thread,
        })
    }

    /// Stops sampling and returns the samples in order.
    pub fn stop(self) -> Vec<u64> {
        self.stop.store(true, Relaxed);
        self.thread.join().unwrap();
        let mut samples = self.samples.lock().unwrap();
        std::mem::take(&mut *samples)
    }
}
