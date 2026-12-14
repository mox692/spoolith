//! `SharedSlice`: records read on other threads while the writer goes on.

use std::time::Duration;

use tokio::task::{spawn_local, yield_now};

use super::ring::{config, new_disk, open, runtime};
use super::{MAX_PAYLOAD, Records, S, TEST_TIMEOUT, payload};
use crate::config::Config;
use crate::io::sim::SimDisk;
use crate::reader::{Reader, ReaderOptions, StartAt, Visibility};
use crate::ring::{AppendError, Ring};
use crate::shared::SharedSlice;

const SEG: u64 = S as u64;

const _: () = {
    const fn send_sync<T: Send + Sync + 'static>() {}
    send_sync::<SharedSlice>();
};

fn with_ring<T>(cfg: &Config, disk: &SimDisk, f: impl AsyncFnOnce(&Ring) -> T) -> T {
    runtime().block_on(async {
        let (ring, driver) = open(cfg, disk);
        let driver = spawn_local(driver.run());
        let out = f(&ring).await;
        ring.shutdown().await.unwrap();
        driver.await.unwrap().unwrap();
        out
    })
}

fn oldest(ring: &Ring, visibility: Visibility) -> Reader {
    ring.reader(ReaderOptions {
        visibility,
        start: StartAt::Oldest,
        ..Default::default()
    })
    .unwrap()
}

async fn append(ring: &Ring, oracle: &mut Records, len: usize) {
    let p = payload(oracle.len() as u64, len);
    oracle.push((ring.append(&p).await.unwrap(), p));
}

fn contents(slice: &SharedSlice) -> Records {
    slice.records().map(|r| (r.pos, r.data.to_vec())).collect()
}

async fn within_timeout<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(TEST_TIMEOUT, f)
        .await
        .expect("timed out")
}

/// A slice holds records of one segment, up to `max_bytes`, and the reader goes on after it
#[test]
fn shares_records_of_one_segment() {
    let cfg = config(8, 16, 7);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut reader = oldest(ring, Visibility::Written);
        assert!(reader.next_shared(usize::MAX).unwrap().is_none());
        let mut oracle = Vec::new();
        // the 4th does not fit in the first segment, which then ends with a marker; the 5th
        // fills a segment exactly, so it has none
        for len in [0, 1500, 1500, 1500, MAX_PAYLOAD, 10] {
            append(ring, &mut oracle, len).await;
        }
        let mut next = |max| {
            let slice = reader.next_shared(max).unwrap().unwrap();
            assert_eq!(slice.start_pos(), contents(&slice)[0].0);
            assert_eq!(slice.end_pos(), slice.records().last().unwrap().next_pos());
            assert_eq!(slice.end_pos(), reader.position());
            contents(&slice)
        };
        // at least one record, then until the payloads add up to max_bytes
        assert_eq!(next(0), oracle[..1]);
        assert_eq!(next(1500), oracle[1..2]);
        assert_eq!(next(usize::MAX), oracle[2..3]);
        assert_eq!(next(usize::MAX), oracle[3..4]);
        assert_eq!(next(usize::MAX), oracle[4..5]);
        assert_eq!(next(usize::MAX), oracle[5..]);
        assert!(reader.next_shared(usize::MAX).unwrap().is_none());
    });
}

#[test]
fn durable_reader_shares_only_durable_records() {
    let cfg = config(4, 11, 2);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut reader = oldest(ring, Visibility::Durable);
        let mut oracle = Vec::new();
        append(ring, &mut oracle, 100).await;
        assert!(reader.next_shared(usize::MAX).unwrap().is_none());
        ring.flush().await.unwrap();
        append(ring, &mut oracle, 200).await;
        let slice = reader.next_shared(usize::MAX).unwrap().unwrap();
        assert_eq!(contents(&slice), oracle[..1]);
        assert!(reader.next_shared(usize::MAX).unwrap().is_none());
    });
}

/// The writer does not reuse the memory while another thread reads it, and goes on as soon as
/// that thread drops the last slice on it
#[test]
fn writer_waits_for_slices_on_another_thread() {
    let cfg = config(2, 11, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut oracle = Vec::new();
        append(ring, &mut oracle, 1000).await;
        append(ring, &mut oracle, 1000).await;
        let mut reader = oldest(ring, Visibility::Written);
        let slices = [(); 2].map(|()| reader.next_shared(0).unwrap().unwrap());
        // the rest of segment 0 and segment 1 can be written while segment 0 is leased
        append(ring, &mut oracle, 1000).await;
        append(ring, &mut oracle, MAX_PAYLOAD).await;
        ring.flush().await.unwrap();
        // segment 2 needs the memory of segment 0
        assert_eq!(ring.try_append(&[1]), Err(AppendError::Full));
        assert_eq!(ring.write_pos(), 2 * SEG);

        let expected = oracle[..2].to_vec();
        let consumer = std::thread::spawn(move || {
            let [first, second] = slices;
            for _ in 0..3 {
                assert_eq!(contents(&first), expected[..1]);
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(first);
            for _ in 0..3 {
                assert_eq!(contents(&second), expected[1..]);
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        within_timeout(append(ring, &mut oracle, MAX_PAYLOAD)).await;
        assert_eq!(oracle.last().unwrap().0, 2 * SEG);
        consumer.join().unwrap();
    });
}

/// Other threads read slices while the writer laps the memory many times. For Miri and
/// ThreadSanitizer, which report a read that is not ordered before the writer reuses the memory.
///
/// Only the leases may order them, or such a race is hidden. So each slice gets its own thread,
/// joined only at the end, because a channel can also order a consumer before the writer. And
/// the writer retries `try_append`, because waiting in `append` is ordered by the wakeup too. The
/// consumers read late, so that the writer catches up with them.
#[test]
fn consumers_race_with_the_writer() {
    // Miri runs the writer slowly, so the consumers have to wait longer for it to catch up
    let (count, read_after) = if cfg!(miri) {
        (12, Duration::from_millis(1000))
    } else {
        (400, Duration::from_millis(1))
    };
    let cfg = config(2, 11, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut reader = oldest(ring, Visibility::Written);
        let mut consumers = Vec::new();
        for id in 0..count {
            let p = payload(id, 2000 + id as usize % 1000);
            let pos = within_timeout(async {
                loop {
                    match ring.try_append(&p) {
                        Err(AppendError::Full) => yield_now().await,
                        res => return res.unwrap(),
                    }
                }
            })
            .await;
            let slice = reader.next_shared(usize::MAX).unwrap().unwrap();
            consumers.push(std::thread::spawn(move || {
                std::thread::sleep(read_after);
                assert_eq!(contents(&slice), [(pos, p)]);
            }));
        }
        assert!(ring.write_pos() > 2 * 2 * SEG, "lapped the memory");
        for c in consumers {
            c.join().unwrap();
        }
    });
}

/// Every task stalled on a lease is woken by its return, also if one that started to wait after
/// it was cancelled. A lease on a slot the writer does not need yet makes no difference
#[test]
fn all_stalled_appends_are_woken() {
    let cfg = config(2, 11, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        append(ring, &mut Vec::new(), MAX_PAYLOAD).await;
        let mut reader = oldest(ring, Visibility::Written);
        let slice = reader.next_shared(0).unwrap().unwrap();
        append(ring, &mut Vec::new(), MAX_PAYLOAD).await;
        let later = reader.next_shared(0).unwrap().unwrap();
        ring.flush().await.unwrap();

        let spawn_append = || {
            let ring = ring.clone();
            spawn_local(async move { ring.append(&[1; 100]).await })
        };
        let stalled = [(); 2].map(|()| spawn_append());
        yield_now().await;
        let cancelled = spawn_append();
        yield_now().await;
        cancelled.abort();
        assert!(cancelled.await.unwrap_err().is_cancelled());
        assert!(stalled.iter().all(|t| !t.is_finished()));

        std::thread::spawn(move || drop(slice)).join().unwrap();
        for t in stalled {
            assert!(within_timeout(t).await.unwrap().unwrap() >= 2 * SEG);
        }
        drop(later);
    });
}

/// A task waiting for a lease sees that another one already moved the writer to the segment,
/// although the new records there are leased again
#[test]
fn stalled_append_goes_on_in_the_entered_segment() {
    let cfg = config(2, 11, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        append(ring, &mut Vec::new(), MAX_PAYLOAD).await;
        let mut reader = oldest(ring, Visibility::Written);
        let slice = reader.next_shared(0).unwrap().unwrap();
        append(ring, &mut Vec::new(), MAX_PAYLOAD).await;
        ring.flush().await.unwrap();
        let task = spawn_local({
            let ring = ring.clone();
            async move { ring.append(&[1; 100]).await }
        });
        yield_now().await;
        assert!(!task.is_finished());

        drop(slice);
        // before the task runs
        let pos = ring.try_append(&[2; 100]).unwrap();
        reader.seek(pos).unwrap();
        let _new = reader.next_shared(0).unwrap().unwrap();
        assert!(within_timeout(task).await.unwrap().unwrap() > pos);
    });
}

/// A shutdown does not wait for slices. They stay valid after the ring is gone
#[test]
fn slices_outlive_the_ring() {
    let cfg = config(2, 11, 1);
    let disk = new_disk(&cfg);
    let mut oracle = Vec::new();
    let slice = with_ring(&cfg, &disk, async |ring| {
        append(ring, &mut oracle, MAX_PAYLOAD).await;
        let slice = oldest(ring, Visibility::Written)
            .next_shared(0)
            .unwrap()
            .unwrap();
        append(ring, &mut oracle, MAX_PAYLOAD).await;
        ring.flush().await.unwrap();
        let stalled = spawn_local({
            let ring = ring.clone();
            async move { ring.append(&[1; 100]).await }
        });
        yield_now().await;
        assert!(!stalled.is_finished());
        within_timeout(ring.shutdown()).await.unwrap();
        assert_eq!(
            within_timeout(stalled).await.unwrap(),
            Err(AppendError::Closed)
        );
        slice
    });
    std::thread::spawn(move || assert_eq!(contents(&slice), oracle[..1]))
        .join()
        .unwrap();
}

/// Shares everything up to `end`, waiting for reads from disk
async fn share_to(reader: &mut Reader, end: u64) -> Vec<SharedSlice> {
    let mut out = Vec::new();
    while reader.position() < end {
        within_timeout(reader.ready()).await.unwrap();
        while reader.position() < end
            && let Some(slice) = reader.next_shared(usize::MAX).unwrap()
        {
            out.push(slice);
        }
    }
    out
}

/// Behind the memory window, the records come from disk, then from memory. All slices can be held
/// at once, and each holds the records of one segment
#[test]
fn shares_from_disk_then_memory() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_readahead = 2;
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut oracle = Vec::new();
        for _ in 0..16 {
            // 2 per segment, then an end marker
            append(ring, &mut oracle, 1500).await;
        }
        let mut reader = oldest(ring, Visibility::Written);
        assert!(reader.position() < ring.mem_low());
        let slices = share_to(&mut reader, ring.write_pos()).await;
        assert_eq!(slices.len(), 8);
        let got: Vec<Records> = slices.iter().map(contents).collect();
        assert!(got.iter().all(|r| r.len() == 2));
        assert_eq!(got.concat(), oracle);
    });
}

/// `max_bytes` also applies to records read from disk, and slices and `read_with` can be mixed
/// within a segment
#[test]
fn shares_part_of_a_segment_from_disk() {
    let cfg = config(2, 16, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut oracle = Vec::new();
        for _ in 0..16 {
            append(ring, &mut oracle, 900).await;
        }
        let mut reader = oldest(ring, Visibility::Written);
        while reader.position() == 0 {
            within_timeout(reader.ready()).await.unwrap();
            let first = reader.read_with(|r| (r.pos, r.data.to_vec())).unwrap();
            assert!(first.is_none_or(|r| r == oracle[0]));
        }
        let second = reader.next_shared(0).unwrap().unwrap();
        let rest = reader.next_shared(901).unwrap().unwrap();
        assert_eq!(contents(&second), oracle[1..2]);
        assert_eq!(contents(&rest), oracle[2..4]);
        assert_eq!(rest.end_pos(), reader.position());
        assert!(reader.position() < SEG);
    });
}

/// Slices read from disk do not stop the writer. They stay intact on another thread, even when it
/// has overwritten their records on disk
#[test]
fn slices_from_disk_do_not_stop_the_writer() {
    let cfg = config(2, 7, 1);
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut oracle = Vec::new();
        for _ in 0..5 {
            append(ring, &mut oracle, MAX_PAYLOAD).await;
        }
        let mut reader = oldest(ring, Visibility::Written);
        let mem_low = ring.mem_low();
        let slices = share_to(&mut reader, mem_low).await;
        assert!(slices.len() >= 2);
        assert!(slices.iter().all(|s| s.end_pos() <= mem_low), "from disk");
        let expected = oracle[..slices.len()].to_vec();
        let end = slices.last().unwrap().end_pos();
        drop(reader);
        let mut more = Vec::new();
        for _ in 0..20 {
            within_timeout(append(ring, &mut more, MAX_PAYLOAD)).await;
        }
        assert!(ring.tail() > end + 7 * SEG, "lapped the disk");
        std::thread::spawn(move || {
            let got: Vec<Records> = slices.iter().map(contents).collect();
            assert_eq!(got.concat(), expected);
        })
        .join()
        .unwrap();
    });
}

/// A buffer is reused only after its last slice is dropped, on any thread, and after the reader
/// has left the segment
#[test]
fn buffers_return_with_the_last_slice() {
    let mut cfg = config(2, 16, 1);
    cfg.cold_readahead = 1;
    let disk = new_disk(&cfg);
    with_ring(&cfg, &disk, async |ring| {
        let mut oracle = Vec::new();
        for _ in 0..8 {
            append(ring, &mut oracle, 2000).await;
            append(ring, &mut oracle, 2000).await;
        }
        let pool = ring.inner.cold_bufs.clone();
        let mut reader = oldest(ring, Visibility::Written);
        let mut slices = Vec::new();
        while slices.len() < 2 {
            within_timeout(reader.ready()).await.unwrap();
            slices.extend(reader.next_shared(0).unwrap());
        }
        // both are of the first segment
        assert_eq!(slices[1].end_pos(), reader.position());
        assert!(reader.position() < SEG);
        // the chunk and the read-ahead are dropped, but the slices keep the first buffer
        drop(reader);
        let free = pool.free();
        let last = slices.pop().unwrap();
        drop(slices);
        assert_eq!(pool.free(), free, "still used by a slice");

        // more reads from disk do not touch it
        let mut reader = oldest(ring, Visibility::Written);
        share_to(&mut reader, ring.mem_low()).await;
        assert_eq!(contents(&last), oracle[1..2]);
        drop(reader);
        let free = pool.free();
        std::thread::spawn(move || drop(last)).join().unwrap();
        assert_eq!(pool.free(), free + 1);
    });
}
