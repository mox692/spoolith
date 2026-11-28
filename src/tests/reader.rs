//! Local readers (Step 4a) on a Ring over a SimDisk.

use tokio::task::spawn_local;

use super::ring::{config, new_disk, open, runtime};
use super::{MAX_PAYLOAD, Records, S, payload};
use crate::reader::{Reader, ReaderOptions, StartAt, Visibility};
use crate::ring::{ReadError, Ring};

const SEG: u64 = S as u64;

fn oldest(visibility: Visibility) -> ReaderOptions {
    ReaderOptions {
        visibility,
        start: StartAt::Oldest,
    }
}

fn append_all(ring: &Ring, oracle: &mut Records, lens: impl IntoIterator<Item = usize>) {
    for len in lens {
        let p = payload(oracle.len() as u64, len);
        oracle.push((ring.try_append(&p).unwrap(), p));
    }
}

fn read_all(reader: &mut Reader) -> Records {
    let mut out = Vec::new();
    while let Some(r) = reader.read_with(|r| (r.pos, r.data.to_vec())).unwrap() {
        out.push(r);
    }
    out
}

#[test]
fn reads_in_order_across_segments() {
    let cfg = config(8, 16, 7);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    let mut reader = ring.reader(oldest(Visibility::Written));
    let mut oracle = Vec::new();
    append_all(&ring, &mut oracle, [10, 2000, 3000, 0, MAX_PAYLOAD]);
    assert_eq!(read_all(&mut reader), oracle);
    assert_eq!(reader.position(), ring.write_pos());

    // continues where it stopped
    let mut more = Vec::new();
    append_all(&ring, &mut more, [100]);
    assert_eq!(read_all(&mut reader), more[..]);
}

#[test]
fn latest_skips_existing_records() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    append_all(&ring, &mut Vec::new(), [100, 200]);
    let mut reader = ring.reader(ReaderOptions::default());
    assert_eq!(reader.position(), ring.write_pos());
    assert_eq!(read_all(&mut reader), []);
    let mut oracle = Vec::new();
    append_all(&ring, &mut oracle, [300]);
    assert_eq!(read_all(&mut reader), oracle);
}

#[test]
fn durable_reader_waits_for_flush() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut durable = ring.reader(oldest(Visibility::Durable));
        let mut written = ring.reader(oldest(Visibility::Written));
        let mut oracle = Vec::new();
        append_all(&ring, &mut oracle, [100, 200]);
        assert_eq!(read_all(&mut written), oracle);
        assert_eq!(read_all(&mut durable), []);
        ring.flush().await.unwrap();
        assert_eq!(read_all(&mut durable), oracle);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

/// Without cold read, a reader behind the memory window skips to mem_low
#[test]
fn lagged_reader_skips_to_mem_low() {
    let cfg = config(2, 5, 1);
    let disk = new_disk(&cfg);
    runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let mut reader = ring.reader(oldest(Visibility::Written));
        let mut oracle = Vec::new();
        for i in 0..8 {
            let p = payload(i, MAX_PAYLOAD);
            oracle.push((ring.append(&p).await.unwrap(), p));
        }
        let mem_low = ring.mem_low();
        assert!(mem_low > 0);
        assert_eq!(
            reader.read_with(|_| ()),
            Err(ReadError::Lagged {
                skipped_bytes: mem_low
            })
        );
        assert_eq!(reader.position(), mem_low);
        oracle.retain(|r| r.0 >= mem_low);
        assert_eq!(read_all(&mut reader), oracle);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
    });
}

#[test]
fn read_batch_with_stops_at_max_bytes() {
    let cfg = config(4, 11, 3);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    let mut reader = ring.reader(oldest(Visibility::Written));
    let mut oracle = Vec::new();
    // the 3rd record does not fit in the first segment, so the batch skips an end marker
    append_all(&ring, &mut oracle, [1500, 1500, 1500, 10]);
    let mut out = Vec::new();
    let mut read = |reader: &mut Reader, max| {
        reader
            .read_batch_with(max, |r| out.push((r.pos, r.data.to_vec())))
            .unwrap()
    };
    assert_eq!(read(&mut reader, 3000), 2);
    assert_eq!(read(&mut reader, 0), 1);
    assert_eq!(read(&mut reader, usize::MAX), 1);
    assert_eq!(read(&mut reader, usize::MAX), 0);
    assert_eq!(oracle[2].0, SEG);
    assert_eq!(out, oracle);
}

#[test]
fn seek() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    let mut reader = ring.reader(oldest(Visibility::Written));
    let mut oracle = Vec::new();
    append_all(&ring, &mut oracle, [100, 200, 300]);
    reader.seek(oracle[1].0).unwrap();
    assert_eq!(read_all(&mut reader), oracle[1..]);
    assert_eq!(
        reader.seek(ring.write_pos() + 8),
        Err(ReadError::InvalidPosition)
    );
    assert_eq!(reader.seek(4), Err(ReadError::InvalidPosition));
    reader.seek(0).unwrap();
    assert_eq!(read_all(&mut reader), oracle);
}

#[test]
#[should_panic(expected = "inside a read_hot closure")]
fn append_inside_read_with_panics() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    let (ring, _driver) = open(&cfg, &disk);
    let mut reader = ring.reader(oldest(Visibility::Written));
    ring.try_append(&[1; 10]).unwrap();
    let _ = reader.read_with(|_| ring.try_append(&[2; 10]));
}

/// Reading still works after the ring is closed and every handle is dropped
#[test]
fn reader_outlives_the_ring() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    let (mut reader, oracle) = runtime().block_on(async {
        let (ring, driver) = open(&cfg, &disk);
        let driver = spawn_local(driver.run());
        let reader = ring.reader(oldest(Visibility::Durable));
        let mut oracle = Vec::new();
        append_all(&ring, &mut oracle, [100, 200]);
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
        (reader, oracle)
    });
    assert_eq!(read_all(&mut reader), oracle);
}
