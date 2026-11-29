// Included from main.rs on Linux. Each benchmark builds its ring in `setup`, which is not
// counted, and returns it, so that dropping it (joining the I/O threads) is not counted either.

use std::hint::black_box;
use std::path::Path;
use std::time::Duration;

use gungraun::prelude::*;
use spoolith::{ChecksumMode, Config, Preallocate, Reader, ReaderOptions, Ring, RingDriver};
use tempfile::TempDir;
use tokio::runtime::{Builder, LocalOptions};
use tokio::task::spawn_local;

/// Records per benchmark. They fit in the runway, so no append has to wait for a flush.
const RECORDS: usize = 1000;

/// 16 MiB on disk, 4 MiB in memory, a 2 MiB runway. Smaller than the other benches so that the
/// setup, which also runs under Valgrind, stays quick.
fn config(dir: &Path, checksum: ChecksumMode) -> Config {
    let seg = 64 << 10;
    let mut cfg = Config::new(dir.join("bench.ring"), 256);
    cfg.segment_size = seg;
    cfg.memory_segments = 64;
    cfg.runway_segments = 32;
    cfg.max_flush_bytes = 8 * u64::from(seg);
    cfg.flush_interval = Duration::from_millis(100);
    cfg.flush_threshold = 8 * u64::from(seg);
    cfg.io.preallocate = Preallocate::Fallocate;
    cfg.checksum = checksum;
    cfg
}

/// A ring whose driver is not running: nothing is flushed, so the counts do not depend on
/// when the I/O thread gets to run.
struct Fixture {
    ring: Ring,
    reader: Option<Reader>,
    payload: Vec<u8>,
    _driver: RingDriver,
    _dir: TempDir,
}

fn fixture(payload: usize, checksum: ChecksumMode) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let (ring, driver) = Ring::open(config(dir.path(), checksum)).unwrap();
    Fixture {
        ring,
        reader: None,
        payload: vec![0xa5; payload],
        _driver: driver,
        _dir: dir,
    }
}

/// A fixture with `RECORDS` records appended and a reader positioned before them.
fn filled(payload: usize) -> Fixture {
    let mut f = fixture(payload, ChecksumMode::None);
    f.reader = Some(f.ring.reader(ReaderOptions::default()).unwrap());
    for _ in 0..RECORDS {
        f.ring.try_append(&f.payload).unwrap();
    }
    f
}

#[library_benchmark]
#[bench::p16(args = (16, ChecksumMode::None), setup = fixture)]
#[bench::p64(args = (64, ChecksumMode::None), setup = fixture)]
#[bench::p256(args = (256, ChecksumMode::None), setup = fixture)]
#[bench::p1024(args = (1024, ChecksumMode::None), setup = fixture)]
#[bench::p16_crc(args = (16, ChecksumMode::PerRecord), setup = fixture)]
#[bench::p64_crc(args = (64, ChecksumMode::PerRecord), setup = fixture)]
#[bench::p256_crc(args = (256, ChecksumMode::PerRecord), setup = fixture)]
#[bench::p1024_crc(args = (1024, ChecksumMode::PerRecord), setup = fixture)]
fn try_append(f: Fixture) -> Fixture {
    for _ in 0..RECORDS {
        black_box(f.ring.try_append(black_box(&f.payload)).unwrap());
    }
    f
}

#[library_benchmark]
#[bench::p64(args = (64), setup = filled)]
#[bench::p1024(args = (1024), setup = filled)]
fn read_each(mut f: Fixture) -> Fixture {
    call_read_with(f.reader.as_mut().unwrap());
    f
}

#[library_benchmark]
#[bench::p64(args = (64), setup = filled)]
#[bench::p1024(args = (1024), setup = filled)]
fn read_batch(mut f: Fixture) -> Fixture {
    call_read_batch_with(f.reader.as_mut().unwrap());
    f
}

// Closures passed to the library must be outside the `#[library_benchmark]` functions.
// Callgrind turns counting on or off whenever it enters a function whose name matches the
// module gungraun wraps the benchmark in. A closure inside it puts that module into the names
// of the generic library functions, so what was counted depended on which of them were inlined.

fn call_read_with(reader: &mut Reader) {
    while let Some(len) = reader.read_with(|r| r.data.len()).unwrap() {
        black_box(len);
    }
}

fn call_read_batch_with(reader: &mut Reader) {
    let n = reader
        .read_batch_with(usize::MAX, |r| {
            black_box(r.data);
        })
        .unwrap();
    assert_eq!(n, RECORDS);
}

/// A ring file filled with 4 MiB, closed cleanly or left as after a crash (the last flush is
/// on disk, the header is not marked clean).
struct Prepared {
    cfg: Config,
    dir: TempDir,
}

fn prepared(clean: bool) -> Prepared {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), ChecksumMode::None);
    let rt = Builder::new_current_thread()
        .enable_time()
        .build_local(LocalOptions::default())
        .unwrap();
    let (ring, driver) = Ring::open(cfg.clone()).unwrap();
    rt.block_on(async {
        let driver = spawn_local(driver.run());
        let payload = [0xa5u8; 1000];
        while ring.write_pos() < 4 << 20 {
            ring.append(&payload).await.unwrap();
        }
        ring.flush().await.unwrap();
        if clean {
            ring.shutdown().await.unwrap();
            driver.await.unwrap().unwrap();
        }
    });
    // without a shutdown, dropping the runtime drops the driver: the ring fails and writes
    // nothing more
    drop(rt);
    drop(ring);
    Prepared { cfg, dir }
}

// Includes allocating and prefaulting the memory window and spawning the I/O threads (the
// system calls themselves are not counted).
#[library_benchmark]
#[bench::clean(args = (true), setup = prepared)]
#[bench::crash(args = (false), setup = prepared)]
fn open(p: Prepared) -> (Ring, RingDriver, TempDir) {
    let (ring, driver) = Ring::open(p.cfg).unwrap();
    (ring, driver, p.dir)
}

library_benchmark_group!(name = append, benchmarks = [try_append]);
library_benchmark_group!(name = read, benchmarks = [read_each, read_batch]);
library_benchmark_group!(name = recovery, benchmarks = [open]);

main!(library_benchmark_groups = append, read, recovery);
