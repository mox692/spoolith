//! Open / recovery: how long `Ring::open` takes on an existing file.
//!
//! Each run first fills the ring once around (not measured) and leaves it either cleanly shut
//! down or as a crash would: everything up to the last flush is on disk, but the header is not
//! marked clean, so the open has to verify the last flush range. Then it times one
//! `Ring::open`, which also covers allocating and prefaulting the memory window and loading
//! `warm_segments` into it.
//!
//! - `cache=warm`: open right away, with the file still in the page cache.
//! - `cache=cold`: drop the file from the page cache first, so the reads hit the disk, as after
//!   a reboot. `posix_fadvise(DONTNEED)` does this without root, since the pages are clean after
//!   the sync. It has no effect on tmpfs.
//!
//! The run duration (SECONDS) is not used: each run is one open; `--repeat` gives more.

use std::fs::File;
use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

use rustix::fs::{Advice, fadvise};
use spoolith::{Config, Ring};
use tokio::runtime::{Builder, LocalOptions};
use tokio::task::spawn_local;

use crate::common::ring;
use crate::common::{self, Metric};

const WARM_SEGMENTS: [u32; 3] = [0, 1, 16];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shutdown {
    Clean,
    Crash,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Cache {
    Warm,
    Cold,
}

pub struct Case {
    shutdown: Shutdown,
    warm_segments: u32,
    cache: Cache,
}

/// All cases, in table order.
pub fn cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for shutdown in [Shutdown::Clean, Shutdown::Crash] {
        for cache in [Cache::Warm, Cache::Cold] {
            for warm_segments in WARM_SEGMENTS {
                cases.push(Case {
                    shutdown,
                    warm_segments,
                    cache,
                });
            }
        }
    }
    cases
}

impl Case {
    fn shutdown_name(&self) -> &'static str {
        match self.shutdown {
            Shutdown::Clean => "clean",
            Shutdown::Crash => "crash",
        }
    }

    fn cache_name(&self) -> &'static str {
        match self.cache {
            Cache::Warm => "warm",
            Cache::Cold => "cold",
        }
    }
}

impl common::Case for Case {
    fn name(&self) -> String {
        format!(
            "open/{}/{}/warm{}",
            self.shutdown_name(),
            self.cache_name(),
            self.warm_segments
        )
    }

    fn params(&self) -> Vec<(&'static str, String)> {
        vec![
            ("shutdown", self.shutdown_name().into()),
            ("cache", self.cache_name().into()),
            ("warm segs", self.warm_segments.to_string()),
        ]
    }

    fn run(&self, dir: &Path, _duration: Duration) -> io::Result<Vec<Metric>> {
        let path = dir.join("bench.ring");
        let mut cfg = ring::config(&path);
        cfg.warm_segments = self.warm_segments;
        prepare(&cfg, self.shutdown)?;
        if self.cache == Cache::Cold {
            let file = File::open(&path)?;
            file.sync_all()?;
            fadvise(&file, 0, None, Advice::DontNeed)?;
        }

        let start = Instant::now();
        let (ring, driver) = Ring::open(cfg)?;
        let open = start.elapsed();
        let info = ring.recovery_info();
        // without a runtime to run the driver, this fails the ring; nothing is written
        drop(driver);
        drop(ring);
        std::fs::remove_file(&path)?;

        if info.clean_shutdown != (self.shutdown == Shutdown::Clean) {
            return Err(io::Error::other(
                "the open did not see the expected shutdown",
            ));
        }
        Ok(vec![
            Metric::new("open_ms", "open ms", "ms", 2, open.as_secs_f64() * 1e3),
            Metric::new("lost_bytes", "lost bytes", "B", 0, info.lost_bytes as f64).json_only(),
        ])
    }
}

/// Creates the ring file and fills it once around, then closes it as `shutdown` says.
fn prepare(cfg: &Config, shutdown: Shutdown) -> io::Result<()> {
    let rt = Builder::new_current_thread()
        .enable_time()
        .build_local(LocalOptions::default())?;
    let (ring, driver) = Ring::open(cfg.clone())?;
    let fill = u64::from(cfg.disk_segments) * u64::from(cfg.segment_size);
    rt.block_on(async {
        let driver = spawn_local(driver.run());
        let payload = [0xa5u8; 1000];
        while ring.write_pos() < fill {
            ring.append(&payload).await.map_err(io::Error::other)?;
        }
        ring.flush().await?;
        if shutdown == Shutdown::Clean {
            ring.shutdown().await?;
            driver.await.map_err(io::Error::other)??;
        }
        Ok::<_, io::Error>(())
    })?;
    // Crash: dropping the runtime drops the driver without a shutdown, so the ring fails and
    // writes nothing more. The flush above has completed, so no write is left in flight.
    drop(rt);
    drop(ring);
    Ok(())
}
