//! The ring setup shared by the benchmarks, in the shape of `examples/local_runtime.rs`.

use std::io;
use std::path::Path;
use std::time::Duration;

use spoolith::{Config, Preallocate, Ring};
use tokio::runtime::{Builder, LocalOptions};
use tokio::task::spawn_local;

/// 64 MiB on disk and 16 MiB in memory, flushing every 100 ms or every 2 MiB.
pub fn config(path: &Path) -> Config {
    let seg = 256 << 10;
    let mut cfg = Config::new(path, 256);
    cfg.segment_size = seg;
    cfg.memory_segments = 64;
    cfg.runway_segments = 16;
    cfg.max_flush_bytes = 8 * u64::from(seg);
    cfg.flush_interval = Duration::from_millis(100);
    cfg.flush_threshold = 8 * u64::from(seg);
    cfg.io.preallocate = Preallocate::Fallocate;
    cfg.warm_segments = 1;
    cfg
}

/// Opens the ring on a `LocalRuntime`, runs `body` next to the driver, then shuts down. Call
/// it on the thread named `ring`; the ring is `!Send`, so it lives on that thread.
pub fn ring_thread<B, F, T>(cfg: Config, body: B) -> io::Result<T>
where
    B: FnOnce(Ring) -> F,
    F: Future<Output = io::Result<T>>,
{
    let rt = Builder::new_current_thread()
        .enable_time()
        .build_local(LocalOptions::default())?;
    let (ring, driver) = Ring::open(cfg)?;
    rt.block_on(async {
        let driver = spawn_local(driver.run());
        let out = body(ring.clone()).await?;
        // the final flush is not part of the measured time
        ring.shutdown().await?;
        driver.await.map_err(io::Error::other)??;
        Ok(out)
    })
}
