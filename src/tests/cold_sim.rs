//! Reading from disk while the writer laps it: random interleavings of appends, flushes, reads,
//! out-of-order completion of reads from disk, read errors, slices held for a while and power
//! loss.
//!
//! Checks that every record a reader returns is the one written at its position, that a held
//! slice never changes, that a reader only moves forward, and that `Lagged` lands exactly on `tail`.

use std::collections::BTreeMap;

use proptest::prelude::*;
use tokio::task::spawn_local;

use super::ring::runtime;
use super::{MAX_PAYLOAD, Records, payload, small_config};
use crate::config::{ChecksumMode, Config};
use crate::io::sim::{HeldReads, SimDisk, SimRng};
use crate::reader::{LagPolicy, Reader, ReaderKind, ReaderOptions, StartAt};
use crate::ring::{AppendError, ReadError, Ring};
use crate::shared::SharedSlice;

#[derive(Debug, Clone)]
enum Op {
    Append(usize),
    Flush,
    Read(usize),
    /// Share records and hold the slice
    Share(usize),
    /// Drop the i-th held slice (modulo the number held)
    DropSlice(usize),
    /// Run the i-th held read (modulo the number held)
    RunRead(usize),
    FailRead(usize),
    NewReader(ReaderKind, LagPolicy),
    Crash,
}

fn op() -> impl Strategy<Value = Op> {
    // Readers often fall behind (new readers start at tail, appends outnumber reads), reads are
    // mostly partial, held reads run late and flushes are frequent. Then a reader often holds a
    // chunk while its read-ahead waits and the writer overwrites it on disk.
    prop_oneof![
        12 => prop_oneof![0usize..200, 0..=MAX_PAYLOAD].prop_map(Op::Append),
        4 => Just(Op::Flush),
        4 => prop_oneof![3 => 1usize..300, 1 => 1..3 * MAX_PAYLOAD].prop_map(Op::Read),
        2 => (1usize..2 * MAX_PAYLOAD).prop_map(Op::Share),
        2 => any::<usize>().prop_map(Op::DropSlice),
        1 => any::<usize>().prop_map(Op::RunRead),
        1 => any::<usize>().prop_map(Op::FailRead),
        1 => (prop_oneof![3 => Just(ReaderKind::Lossy), 1 => Just(ReaderKind::Blocking)], lag_policy())
            .prop_map(|(kind, policy)| Op::NewReader(kind, policy)),
        1 => Just(Op::Crash),
    ]
}

fn lag_policy() -> impl Strategy<Value = LagPolicy> {
    prop_oneof![
        (0u32..4).prop_map(|slack_segments| LagPolicy::Oldest { slack_segments }),
        Just(LagPolicy::Hot),
        Just(LagPolicy::Latest),
    ]
}

/// M in {2, 4}, 1 <= R <= M - 1, D in [M + R, M + R + 4]: the writer laps the disk quickly
fn config() -> impl Strategy<Value = Config> {
    (1u32..3)
        .prop_flat_map(|m_log| {
            let m = 1 << m_log;
            (
                Just(m),
                1..m,
                0u32..5,
                1u32..4,
                1u32..5,
                0u32..4,
                any::<bool>(),
            )
        })
        .prop_map(
            |(m, r, extra, readahead, max_inflight, guard, per_record)| {
                let mut cfg = small_config(m, m + r + extra, r);
                cfg.flush_interval = std::time::Duration::from_secs(3600);
                cfg.flush_threshold = u64::MAX;
                cfg.cold_readahead = readahead;
                cfg.cold_max_inflight = max_inflight;
                cfg.cold_guard_segments = guard;
                if per_record {
                    cfg.checksum = ChecksumMode::PerRecord;
                }
                cfg
            },
        )
}

struct Sim {
    cfg: Config,
    disk: SimDisk,
    ring: Ring,
    driver: tokio::task::JoinHandle<std::io::Result<()>>,
    reads: HeldReads,
    reader: Reader,
    kind: ReaderKind,
    policy: LagPolicy,
    /// Slices held, with the records they had when they were made
    slices: Vec<(SharedSlice, Records)>,
    /// Every record written, by position. Records lost in a power loss are removed.
    oracle: BTreeMap<u64, Vec<u8>>,
    next_id: u64,
}

fn oldest(lag_policy: LagPolicy) -> ReaderOptions {
    ReaderOptions {
        start: StartAt::Oldest,
        lag_policy,
        ..Default::default()
    }
}

fn oldest_of(kind: ReaderKind, lag_policy: LagPolicy) -> ReaderOptions {
    ReaderOptions {
        kind,
        ..oldest(lag_policy)
    }
}

const AT_TAIL: LagPolicy = LagPolicy::Oldest { slack_segments: 0 };

fn contents(slice: &SharedSlice) -> Records {
    slice.records().map(|r| (r.pos, r.data.to_vec())).collect()
}

impl Sim {
    fn open(cfg: Config, disk: SimDisk) -> Sim {
        let reads = HeldReads::new(&disk);
        let (ring, driver) =
            Ring::with_backends(&cfg, disk.storage(), Box::new(reads.clone())).unwrap();
        let driver = spawn_local(driver.run());
        let reader = ring.reader(oldest(AT_TAIL)).unwrap();
        Sim {
            cfg,
            disk,
            ring,
            driver,
            reads,
            reader,
            kind: ReaderKind::Lossy,
            policy: AT_TAIL,
            slices: Vec::new(),
            oracle: BTreeMap::new(),
            next_id: 0,
        }
    }

    async fn run(&mut self, op: Op, rng: &mut SimRng) {
        match op {
            Op::Append(len) => {
                let p = payload(self.next_id, len);
                self.next_id += 1;
                loop {
                    match self.ring.try_append(&p) {
                        Ok(pos) => {
                            self.oracle.insert(pos, p);
                            break;
                        }
                        // held by the blocking reader or a slice: waiting would never end, as
                        // nothing reads or drops slices while this op runs
                        Err(AppendError::Full)
                            if self.ring.inner.core.reader_stall_at().is_some()
                                || self.ring.inner.core.lease_stall_at().is_some() =>
                        {
                            break;
                        }
                        Err(AppendError::Full) => {
                            self.ring.flush().await.unwrap();
                        }
                        Err(e) => panic!("{e:?}"),
                    }
                }
            }
            Op::Flush => {
                self.ring.flush().await.unwrap();
            }
            Op::Read(max) => self.read(max),
            Op::Share(max) => self.share(max),
            Op::DropSlice(i) if !self.slices.is_empty() => {
                self.slices.swap_remove(i % self.slices.len());
            }
            Op::DropSlice(_) => {}
            Op::RunRead(i) if self.reads.len() > 0 => self.reads.run(i % self.reads.len()),
            Op::FailRead(i) if self.reads.len() > 0 => self.reads.fail(i % self.reads.len()),
            Op::RunRead(_) | Op::FailRead(_) => {}
            Op::NewReader(kind, policy) => {
                // the old reader may be the blocking one holding the writer
                self.reader = self.ring.reader(oldest(AT_TAIL)).unwrap();
                self.reader = self.ring.reader(oldest_of(kind, policy)).unwrap();
                (self.kind, self.policy) = (kind, policy);
            }
            Op::Crash => self.crash(rng).await,
        }
        // includes: no blocking reader is behind tail
        self.ring.inner.core.check_invariants();
        for (slice, expected) in &self.slices {
            assert_eq!(&contents(slice), expected, "a held slice changed");
        }
    }

    fn share(&mut self, max: usize) {
        let before = self.reader.position();
        match self.reader.next_shared(max) {
            Ok(Some(slice)) => {
                let records = contents(&slice);
                assert!(!records.is_empty() && slice.start_pos() >= before);
                assert_eq!(slice.end_pos(), self.reader.position());
                for (pos, data) in &records {
                    assert_eq!(self.oracle.get(pos), Some(data), "wrong record at {pos}");
                }
                self.slices.push((slice, records));
            }
            Ok(None) => {}
            // injected. The reader may have stepped over a segment-end marker first
            Err(ReadError::Io { .. }) => {
                let pos = self.reader.position();
                assert!(pos == before || pos.is_multiple_of(self.cfg.segment_size as u64));
            }
            Err(ReadError::Lagged { skipped_bytes }) => {
                assert_eq!(self.kind, ReaderKind::Lossy, "a blocking reader lagged");
                assert_eq!(self.reader.position(), self.lag_target());
                assert_eq!(before + skipped_bytes, self.reader.position());
            }
            Err(e) => panic!("{e:?} at {before}"),
        }
    }

    fn read(&mut self, max: usize) {
        let before = self.reader.position();
        let mut got = Vec::new();
        let res = self
            .reader
            .read_batch_with(max, |r| got.push((r.pos, r.data.to_vec())));
        let mut last = None;
        for (pos, data) in &got {
            assert!(
                last.is_none_or(|l| l < *pos) && *pos >= before,
                "went backwards to {pos}"
            );
            last = Some(*pos);
            assert_eq!(self.oracle.get(pos), Some(data), "wrong record at {pos}");
        }
        match res {
            Ok(n) => assert_eq!(n, got.len()),
            Err(ReadError::Lagged { skipped_bytes }) => {
                assert_eq!(self.kind, ReaderKind::Lossy, "a blocking reader lagged");
                assert!(got.is_empty());
                assert_eq!(self.reader.position(), self.lag_target());
                assert_eq!(before + skipped_bytes, self.reader.position());
            }
            // injected. The reader may have stepped over a segment-end marker first
            Err(ReadError::Io { .. }) => {
                let pos = self.reader.position();
                assert!(got.is_empty());
                assert!(pos == before || pos.is_multiple_of(self.cfg.segment_size as u64));
            }
            Err(e) => panic!("{e:?} at {before}"),
        }
    }

    /// Where a lagged reader resumes, by its policy
    fn lag_target(&self) -> u64 {
        let s = u64::from(self.cfg.segment_size);
        let (tail, mem_low) = (self.ring.tail(), self.ring.mem_low());
        match self.policy {
            LagPolicy::Oldest { slack_segments } => {
                let slack = slack_segments.max(self.cfg.cold_guard_segments);
                // computed without `tail_after`, which this checks
                let history = u64::from(self.cfg.disk_segments - 1 - self.cfg.runway_segments) * s;
                let writer = self.ring.inner.core.writer_seg() + u64::from(slack) * s;
                tail.max(writer.saturating_sub(history)).min(mem_low)
            }
            LagPolicy::Hot => mem_low,
            LagPolicy::Latest => self.ring.write_pos(),
        }
    }

    /// Power loss: the old ring goes on with its own disk and is shut down; a new one recovers
    /// from the crashed disk
    async fn crash(&mut self, rng: &mut SimRng) {
        let (acked, write) = (self.ring.durable_pos(), self.ring.write_pos());
        let disk = self.disk.crash(rng);
        let mut sim = Sim::open(self.cfg.clone(), disk);
        std::mem::swap(self, &mut sim);
        sim.ring.shutdown().await.unwrap();
        sim.driver.await.unwrap().unwrap();
        let head = self.ring.write_pos();
        assert!(
            acked <= head && head <= write,
            "acked={acked} head={head} write={write}"
        );
        self.oracle = sim.oracle;
        self.oracle.retain(|&pos, _| pos < head);
        self.next_id = sim.next_id;
        // they outlive their ring
        self.slices = sim.slices;
    }

    /// Finally a new reader reads everything readable, running every read
    fn check_all(&mut self) {
        // the old reader would hold room under cold_max_inflight
        self.reader = self.ring.reader(ReaderOptions::default()).unwrap();
        let mut reader = self.ring.reader(oldest(AT_TAIL)).unwrap();
        let start = reader.position();
        let mut got = Vec::new();
        while reader.position() < self.ring.write_pos() {
            match reader.read_with(|r| (r.pos, r.data.to_vec())).unwrap() {
                Some(r) => got.push(r),
                // it may have stepped over the last segment-end marker
                None if reader.position() >= self.ring.write_pos() => {}
                None => {
                    assert!(self.reads.len() > 0, "stuck at {}", reader.position());
                    self.reads.run_all();
                }
            }
        }
        let expected: Vec<_> = self
            .oracle
            .range(start..)
            .map(|(p, d)| (*p, d.clone()))
            .collect();
        assert_eq!(got, expected);
    }
}

fn proptest_config() -> ProptestConfig {
    if cfg!(miri) {
        ProptestConfig {
            cases: 2,
            failure_persistence: None,
            max_shrink_iters: 0,
            ..ProptestConfig::default()
        }
    } else {
        ProptestConfig::with_cases(256)
    }
}

fn op_count() -> std::ops::Range<usize> {
    if cfg!(miri) { 1..20 } else { 1..200 }
}

proptest! {
    #![proptest_config(proptest_config())]

    #[test]
    fn cold_sim(cfg in config(), ops in prop::collection::vec(op(), op_count()), seed in any::<u64>()) {
        runtime().block_on(async {
            let flags = match cfg.checksum {
                ChecksumMode::None => 0,
                ChecksumMode::PerRecord => crate::header::FLAG_CHECKSUM_PER_RECORD,
            };
            let disk = SimDisk::formatted(&cfg.geometry().unwrap(), flags);
            let mut sim = Sim::open(cfg, disk);
            let mut rng = SimRng::new(seed);
            for op in ops {
                sim.run(op, &mut rng).await;
            }
            sim.check_all();
            sim.ring.shutdown().await.unwrap();
        });
    }
}
