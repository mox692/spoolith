//! Checks the records a reader gets, one at a time, without keeping them.

use spoolith::{LagPolicy, Record};

use super::record::Records;

/// The id of the record at the start of each segment, which is where a lagged reader resumes.
/// Built by both the writer and the receiver: comparing the two shows whether a position has the
/// right record after a gap, without storing the position of every record.
#[derive(Clone, Debug)]
pub struct SegmentIndex {
    seg_size: u64,
    /// `(pos, id)`, in order
    starts: Vec<(u64, u64)>,
}

impl SegmentIndex {
    pub fn new(seg_size: u64) -> Self {
        SegmentIndex {
            seg_size,
            starts: Vec::new(),
        }
    }

    /// Call for every record, in order.
    pub fn record(&mut self, pos: u64, id: u64) {
        if pos.is_multiple_of(self.seg_size) {
            self.starts.push((pos, id));
        }
    }

    /// The id of the record at `pos`, the start of a segment.
    pub fn id_at(&self, pos: u64) -> Option<u64> {
        let i = self.starts.binary_search_by_key(&pos, |s| s.0).ok()?;
        Some(self.starts[i].1)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    /// Without those received again.
    pub received: u64,
    /// Records received again after a restart.
    pub repeated: u64,
    /// Records skipped after `Lagged`.
    pub missing: u64,
    /// `Lagged` errors or events.
    pub lags: u64,
}

/// Checks that the records are exactly those sent, in order. A lossy reader may skip some, but
/// only right after it reported `Lagged`.
pub struct Checker {
    records: Records,
    /// None for a blocking reader, which must not lag.
    policy: Option<LagPolicy>,
    first_id: u64,
    next_id: u64,
    /// Where the last record ended.
    end: u64,
    /// Skipped since the last record. Some after `Lagged`, even if it skipped no record.
    skipped: Option<u64>,
    /// The commits: where a record ended, and the id after it. Starts with `first`.
    commits: Vec<(u64, u64)>,
    index: SegmentIndex,
    summary: Summary,
    buf: Vec<u8>,
}

impl Checker {
    /// `first` is the position and the id of the first record to expect.
    pub fn new(
        records: Records,
        seg_size: u64,
        first: (u64, u64),
        policy: Option<LagPolicy>,
    ) -> Self {
        Checker {
            records,
            policy,
            first_id: first.1,
            next_id: first.1,
            end: first.0,
            skipped: None,
            commits: vec![first],
            index: SegmentIndex::new(seg_size),
            summary: Summary::default(),
            buf: Vec::new(),
        }
    }

    /// Where the last record ended.
    pub fn end(&self) -> u64 {
        self.end
    }

    /// The id after the last record.
    pub fn next_id(&self) -> u64 {
        self.next_id
    }

    /// Everything so far is about to be committed. Returns the position to commit.
    pub fn commit(&mut self) -> u64 {
        self.commits.push((self.end, self.next_id));
        self.end
    }

    /// Call when the ring was opened again, with the commit it has restored. It must be one that
    /// was made. The records after it must all come again, and the reader must not lose any.
    /// Returns how many of them had been received.
    pub fn restart(&mut self, committed: u64) -> Result<u64, String> {
        assert!(self.policy.is_none(), "only for blocking readers");
        let Some(&(end, next_id)) = self.commits.iter().rev().find(|c| c.0 == committed) else {
            return Err(format!("{committed} was restored, but never committed"));
        };
        let repeated = self.next_id - next_id;
        self.summary.received -= repeated;
        self.summary.repeated += repeated;
        (self.end, self.next_id) = (end, next_id);
        self.commits.retain(|c| c.0 <= committed);
        self.index.starts.retain(|s| s.0 < committed);
        Ok(repeated)
    }

    pub fn lagged(&mut self, skipped_bytes: u64) -> Result<(), String> {
        if self.policy.is_none() {
            return Err(format!("a blocking reader skipped {skipped_bytes} bytes"));
        }
        *self.skipped.get_or_insert(0) += skipped_bytes;
        self.summary.lags += 1;
        Ok(())
    }

    pub fn record(&mut self, record: &Record<'_>) -> Result<(), String> {
        let (pos, seg) = (record.pos, self.index.seg_size);
        let id = self
            .records
            .check(record.data, &mut self.buf)
            .map_err(|e| format!("at {pos}: {e}"))?;
        let (next, end) = (self.next_id, self.end);
        match self.skipped.take() {
            None => {
                if id != next {
                    return Err(format!("at {pos}: got record {id} instead of {next}"));
                }
                if pos != end && pos != end.next_multiple_of(seg) {
                    return Err(format!(
                        "record {id} is at {pos}, but the last one ended at {end}"
                    ));
                }
            }
            Some(skipped) => {
                if id < next {
                    return Err(format!("went back from record {next} to {id} after a lag"));
                }
                let latest = self.policy == Some(LagPolicy::Latest);
                if !latest && !pos.is_multiple_of(seg) {
                    return Err(format!("resumed at {pos}, inside a segment"));
                }
                // the reader counts from its own position, which may be past the padding after
                // the last record. With `Latest`, padding may also follow where it resumed
                let slack = if latest { 2 * seg } else { seg };
                let resumed = end + skipped;
                if !(resumed..resumed + slack).contains(&pos) {
                    return Err(format!(
                        "skipped {skipped} bytes from {end}, but resumed at {pos}"
                    ));
                }
                self.summary.missing += id - next;
            }
        }
        self.index.record(pos, id);
        self.summary.received += 1;
        self.next_id = id + 1;
        self.end = record.next_pos();
        Ok(())
    }

    /// Call after the last record. `next_id` is the id after the last one appended, and `written`
    /// was built from the positions `append` returned.
    pub fn finish(mut self, next_id: u64, written: &SegmentIndex) -> Result<Summary, String> {
        if self.next_id > next_id || self.next_id < next_id && self.skipped.is_none() {
            return Err(format!(
                "the records end before {}, not before {next_id}",
                self.next_id
            ));
        }
        // a reader that lagged may get nothing more, if nothing was appended after that
        self.summary.missing += next_id - self.next_id;
        for &(pos, id) in &self.index.starts {
            if written.id_at(pos) != Some(id) {
                return Err(format!(
                    "got record {id} at {pos}, where {:?} was written",
                    written.id_at(pos)
                ));
            }
        }
        let Summary {
            received, missing, ..
        } = self.summary;
        if received + missing != next_id - self.first_id {
            return Err(format!(
                "{received} received and {missing} missing records do not add up to {}",
                next_id - self.first_id
            ));
        }
        Ok(self.summary)
    }
}

/// A checker that accepts everything would make every other test pass, so these tests break its
/// input in each way it must notice.
mod tests {
    use super::super::record::Lengths;
    use super::*;

    const SEG: u64 = 4096;
    const N: u64 = 200;

    #[derive(Clone)]
    enum Input {
        Record(u64, Vec<u8>),
        Lagged(u64),
    }
    use Input::{Lagged, Record as Rec};

    fn records(lengths: Lengths) -> Records {
        Records { seed: 7, lengths }
    }

    fn uniform() -> Records {
        records(Lengths::Uniform { min: 16, max: 1000 })
    }

    fn end(pos: u64, data: &[u8]) -> u64 {
        Record { pos, data }.next_pos()
    }

    /// Lays out `N` records like the ring does.
    fn written(records: Records) -> (Vec<Input>, SegmentIndex) {
        let (mut out, mut index, mut pos) = (Vec::new(), SegmentIndex::new(SEG), 0);
        for id in 0..N {
            let data = records.payload(id);
            if end(pos, &data) > (pos / SEG + 1) * SEG {
                pos = pos.next_multiple_of(SEG);
            }
            index.record(pos, id);
            let next = end(pos, &data);
            out.push(Rec(pos, data));
            pos = next;
        }
        (out, index)
    }

    fn run(
        records: Records,
        policy: Option<LagPolicy>,
        input: &[Input],
        index: &SegmentIndex,
    ) -> Result<Summary, String> {
        let mut checker = Checker::new(records, SEG, (0, 0), policy);
        for i in input {
            match i {
                Rec(pos, data) => checker.record(&Record { pos: *pos, data })?,
                Lagged(n) => checker.lagged(*n)?,
            }
        }
        checker.finish(N, index)
    }

    fn pos_of(input: &Input) -> u64 {
        match input {
            Rec(pos, _) => *pos,
            Lagged(_) => panic!("not a record"),
        }
    }

    fn end_of(input: &Input) -> u64 {
        match input {
            Rec(pos, data) => end(*pos, data),
            Lagged(_) => panic!("not a record"),
        }
    }

    /// Reads 10 records, then skips to the start of segment 8. Returns the index of the record
    /// there.
    fn lag(input: &mut Vec<Input>) -> usize {
        let to = input.iter().position(|i| pos_of(i) == 8 * SEG).unwrap();
        let skipped = 8 * SEG - end_of(&input[9]);
        input.splice(10..to, [Lagged(skipped)]);
        to
    }

    const OLDEST: Option<LagPolicy> = Some(LagPolicy::Oldest { slack_segments: 0 });

    #[track_caller]
    fn rejects(policy: Option<LagPolicy>, expected: &str, change: impl FnOnce(&mut Vec<Input>)) {
        let (mut input, index) = written(uniform());
        change(&mut input);
        let err = run(uniform(), policy, &input, &index).unwrap_err();
        assert!(err.contains(expected), "failed for another reason: {err}");
    }

    #[test]
    fn accepts_every_record_in_order() {
        let edges = Lengths::Edges { max_payload: 4088 };
        for lengths in [uniform().lengths, Lengths::Fixed(21), edges] {
            let records = records(lengths);
            let (input, index) = written(records);
            for policy in [None, OLDEST] {
                let summary = run(records, policy, &input, &index).unwrap();
                let expected = Summary {
                    received: N,
                    ..Summary::default()
                };
                assert_eq!(summary, expected);
            }
        }
    }

    #[test]
    fn accepts_and_counts_reported_gaps() {
        let (mut input, index) = written(uniform());
        let to = lag(&mut input) as u64;
        let summary = run(uniform(), OLDEST, &input, &index).unwrap();
        let expected = Summary {
            received: N - (to - 10),
            repeated: 0,
            missing: to - 10,
            lags: 1,
        };
        assert_eq!(summary, expected);

        // reported in two parts
        let Lagged(skipped) = input[10] else {
            panic!("not a lag")
        };
        input.splice(10..11, [Lagged(SEG), Lagged(skipped - SEG)]);
        let summary = run(uniform(), OLDEST, &input, &index).unwrap();
        assert_eq!(
            summary,
            Summary {
                lags: 2,
                ..expected
            }
        );
    }

    /// `Latest` may resume anywhere, and nothing may follow
    #[test]
    fn accepts_latest() {
        let latest = Some(LagPolicy::Latest);
        let (mut input, index) = written(uniform());
        let to = (100..)
            .find(|&i| !pos_of(&input[i]).is_multiple_of(SEG))
            .unwrap();
        let skipped = pos_of(&input[to]) - end_of(&input[9]);
        input.splice(10..to, [Lagged(skipped)]);
        let summary = run(uniform(), latest, &input, &index).unwrap();
        assert_eq!(summary.missing, to as u64 - 10);
        assert!(run(uniform(), OLDEST, &input, &index).is_err());

        input.truncate(11);
        let summary = run(uniform(), latest, &input, &index).unwrap();
        assert_eq!((summary.received, summary.missing), (10, N - 10));
    }

    #[test]
    fn rejects_lost_repeated_and_reordered_records() {
        for policy in [None, OLDEST] {
            rejects(policy, "got record 51 instead of 50", |input| {
                input.remove(50);
            });
            rejects(policy, "got record 50 instead of 51", |input| {
                input.insert(50, input[50].clone());
            });
            rejects(policy, "got record 51 instead of 50", |input| {
                input.swap(50, 51);
            });
            rejects(policy, "the records end before 199", |input| {
                input.pop();
            });
            // a whole segment, without `Lagged`
            rejects(policy, "instead of 10", |input| {
                lag(input);
                input.remove(10);
            });
        }
        rejects(OLDEST, "went back", |input| {
            lag(input);
            input.insert(11, input[5].clone());
        });
        // a gap that comes later than the lag
        rejects(OLDEST, "instead of", |input| {
            lag(input);
            input.remove(12);
        });
    }

    #[test]
    fn rejects_records_past_the_end() {
        let (mut input, index) = written(uniform());
        let pos = end_of(&input[N as usize - 1]).next_multiple_of(SEG);
        input.push(Rec(pos, uniform().payload(N)));
        let err = run(uniform(), None, &input, &index).unwrap_err();
        assert!(err.contains("the records end before 201"), "{err}");
    }

    #[test]
    fn rejects_corrupt_records() {
        let len = uniform().len(50);
        // in the id, the length, the first random byte and the last one
        for at in [0, 8, 16, len - 1] {
            rejects(None, "is corrupt", |input| {
                let Rec(_, data) = &mut input[50] else {
                    panic!("not a record")
                };
                data[at] ^= 1;
            });
        }
        let replace = |data: fn(Vec<u8>) -> Vec<u8>| {
            move |input: &mut Vec<Input>| {
                input[50] = Rec(pos_of(&input[50]), data(uniform().payload(50)));
            }
        };
        rejects(None, "has no id", replace(|_| vec![1; 7]));
        rejects(
            None,
            "record 50 is corrupt",
            replace(|data| data[..data.len() - 1].to_vec()),
        );
        rejects(
            None,
            "record 50 is corrupt",
            replace(|data| [data, vec![0]].concat()),
        );
        // left over from another run
        rejects(
            None,
            "record 50 is corrupt",
            replace(|_| {
                Records {
                    seed: 8,
                    ..uniform()
                }
                .payload(50)
            }),
        );
    }

    #[test]
    fn rejects_wrong_positions() {
        for offset in [8, SEG] {
            rejects(None, "but the last one ended at", |input| {
                for i in &mut input[50..] {
                    let Rec(pos, _) = i else {
                        panic!("not a record")
                    };
                    *pos += offset;
                }
            });
        }
    }

    #[test]
    fn rejects_wrong_lags() {
        rejects(None, "a blocking reader skipped", |input| {
            lag(input);
        });
        // too little by a segment, and too much
        for change in [|n: u64| n - SEG, |n: u64| n + 8] {
            rejects(OLDEST, "but resumed at", |input| {
                lag(input);
                let Lagged(n) = &mut input[10] else {
                    panic!("not a lag")
                };
                *n = change(*n);
            });
        }
        rejects(OLDEST, "inside a segment", |input| {
            lag(input);
            input.remove(11);
        });
    }

    /// Receives the first 100 records with commits after 30 and 60, and starts again from
    /// `restored`, the number of records before the restored commit. Receives `again`, the ids
    /// that come then.
    fn run_with_restart(
        restored: usize,
        again: impl Iterator<Item = usize>,
    ) -> Result<Summary, String> {
        let (input, index) = written(uniform());
        let mut checker = Checker::new(uniform(), SEG, (0, 0), None);
        let receive = |checker: &mut Checker, i: usize| match &input[i] {
            Rec(pos, data) => checker.record(&Record { pos: *pos, data }),
            Lagged(_) => panic!("not a record"),
        };
        for i in 0..100 {
            if i == 30 || i == 60 {
                assert_eq!(checker.commit(), end_of(&input[i - 1]));
            }
            receive(&mut checker, i)?;
        }
        let committed = restored.checked_sub(1).map_or(0, |i| end_of(&input[i]));
        let repeated = checker.restart(committed)?;
        assert_eq!(repeated, 100 - restored as u64);
        for i in again {
            receive(&mut checker, i)?;
        }
        checker.finish(N, &index)
    }

    #[test]
    fn accepts_a_restart_from_any_commit() {
        // the last commit may not be on disk yet, or not even the first one
        for restored in [60, 30, 0] {
            let summary = run_with_restart(restored, restored..N as usize).unwrap();
            let expected = Summary {
                received: N,
                repeated: 100 - restored as u64,
                ..Summary::default()
            };
            assert_eq!(summary, expected);
        }
    }

    #[test]
    fn rejects_wrong_restarts() {
        let n = N as usize;
        let rejects = |restored, again: &mut dyn Iterator<Item = usize>, expected: &str| {
            let err = run_with_restart(restored, again).unwrap_err();
            assert!(err.contains(expected), "failed for another reason: {err}");
        };
        rejects(59, &mut (59..n), "never committed");
        // what was received but not committed does not come again, or not all of it
        rejects(60, &mut (100..n), "got record 100 instead of 60");
        rejects(60, &mut (61..n), "got record 61 instead of 60");
        rejects(60, &mut (60..80).chain(100..n), "instead of 80");
        // what was committed comes again
        rejects(60, &mut (59..n), "got record 59 instead of 60");
        // nothing more comes
        rejects(60, &mut (0..0), "the records end before 60");
    }

    /// The records after a lag are valid and in order, at valid positions, but not those written
    /// there: only the index shows it
    #[test]
    fn rejects_other_records_after_a_lag() {
        let fixed = records(Lengths::Fixed(21));
        let (mut input, index) = written(fixed);
        // these records are small: N of them fill less than 2 segments
        let to = input.iter().position(|i| pos_of(i) == SEG).unwrap();
        let skipped = SEG - end_of(&input[9]);
        input.splice(10..to, [Lagged(skipped)]);
        run(fixed, OLDEST, &input, &index).unwrap();

        input.pop();
        for (i, id) in input[11..].iter_mut().zip(to as u64 + 1..) {
            *i = Rec(pos_of(i), fixed.payload(id));
        }
        let err = run(fixed, OLDEST, &input, &index).unwrap_err();
        assert!(err.contains("was written"), "{err}");
    }
}
