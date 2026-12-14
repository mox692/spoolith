# spoolith

A crash-safe, disk-backed ring buffer.

Records are buffered in memory and flushed to a fixed-size file, overwriting the oldest when full. The ring lives on a single thread, which suits resource-constrained systems that need predictable CPU usage.

## Why spoolith

- **One thread owns the ring.** `Ring` is `!Send` by design: appends, local reads and flush scheduling all stay on one thread, in a tokio `LocalRuntime` or `LocalSet`. Blocking file I/O goes to a small, fixed set of threads (three by default), never to a shared thread pool. So you can measure its CPU usage thread by thread, and pin the ring to a core.
- **No locks, no extra copies.** With a single owner, a typical append is a bounds check, an 8-byte header and a `memcpy`. Flushes write straight from the ring's memory, and other threads can read records without copying them.
- **Fine-grained control for each reader.** On one ring, a live view can skip to the latest record while an uploader gets every record at least once, even across restarts. See [Choosing a reader](#choosing-a-reader).
- **Cheap crash safety.** Each flush needs a single `fdatasync`. Recovery checks only the last flush, so it takes no longer for a 256 GB ring than for a small one.
- **Your runtime, your channels.** spoolith never creates a runtime. `Ring::open` returns a driver future for you to spawn, and how records reach the ring is up to you.

## Quick start

```toml
[dependencies]
spoolith = { git = "https://github.com/mox692/spoolith" }
tokio = { version = "1", features = ["rt", "time"] }
```

```rust
use spoolith::{Config, ReaderOptions, Ring};
use tokio::runtime::{Builder, LocalOptions};
use tokio::task::spawn_local;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut cfg = Config::new("events.ring", 256); // 256 MiB on disk (1 MiB segments)
    cfg.memory_segments = 64; // the newest 64 MiB stay in memory
    cfg.runway_segments = 16; // at most 16 MiB not yet on disk

    let (ring, driver) = Ring::open(cfg)?;
    let rt = Builder::new_current_thread()
        .enable_time()
        .build_local(LocalOptions::default())?;
    rt.block_on(async {
        let driver = spawn_local(driver.run()); // flushes in the background
        let mut reader = ring.reader(ReaderOptions::default())?;

        ring.append(b"hello").await?;
        ring.flush().await?; // optional: wait until it is on disk

        reader.ready().await?;
        reader.read_with(|r| println!("{}: {:?}", r.pos, r.data))?;

        ring.shutdown().await?;
        driver.await??;
        Ok(())
    })
}
```

## Choosing a reader

```rust
// Live view: never holds back the writer, and skips to the latest record when it lags.
let viewer = ReaderOptions {
    kind: ReaderKind::Lossy,
    lag_policy: LagPolicy::Latest,
    ..Default::default()
};

// Uploader: gets every record at least once, and resumes from its last commit after a restart.
// The writer waits only when it would overwrite records that are not committed yet.
let uploader = ReaderOptions {
    kind: ReaderKind::Blocking,
    visibility: Visibility::Durable,
    start: StartAt::Committed,
    name: Some("uploader".into()),
    retain_uncommitted: true,
    ..Default::default()
};
```

Use `Ring::reader` on the ring's thread, or `RingHandle::subscribe` from any other thread or runtime.

See [`examples/`](examples) for complete programs, such as `cargo run --release --example reader`.

## Limitations

- A record must fit in a segment (1 MiB by default).
- Never open the same file twice at the same time: spoolith does not detect it.
- There is no replication.
- Tested on Linux and macOS. I/O is buffered for now; `O_DIRECT` and io_uring are planned.
- It is at an early stage: the API and the file format may still change.

The internals are described in the [design document](docs/design.md).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
