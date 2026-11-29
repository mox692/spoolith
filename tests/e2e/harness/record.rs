//! Records whose length and contents follow from a seed and their id. The receiver can check
//! every byte without the sender keeping what it sent.
//!
//! ```text
//! [ id: u64 ][ len: u64 ][ random bytes ]
//! ```

use super::Rng;

/// The id and the length.
pub const MIN_LEN: usize = 16;

#[derive(Clone, Copy, Debug)]
pub enum Lengths {
    Fixed(usize),
    Uniform {
        min: usize,
        max: usize,
    },
    /// Lengths around those that fill a segment, given `Ring::max_payload`. Each 4 records are:
    /// one that fills a segment, two that together fill the next one, and one that leaves from 0
    /// to a few bytes in its segment.
    Edges {
        max_payload: usize,
    },
}

impl Lengths {
    pub fn max(&self) -> usize {
        match *self {
            Lengths::Fixed(len) => len,
            Lengths::Uniform { max, .. } => max,
            Lengths::Edges { max_payload } => max_payload,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Records {
    pub seed: u64,
    pub lengths: Lengths,
}

impl Records {
    fn rng(&self, n: u64) -> Rng {
        Rng::new(Rng::new(self.seed ^ n).next())
    }

    pub fn len(&self, id: u64) -> usize {
        match self.lengths {
            Lengths::Fixed(len) => len,
            Lengths::Uniform { min, max } => self.rng(id).range(min, max),
            Lengths::Edges { max_payload } => {
                // the two records that share a segment need the same random number
                let mut rng = self.rng(id / 4);
                let first = rng.range(MIN_LEN, max_payload - 64);
                match id % 4 {
                    0 => max_payload,
                    1 => first,
                    // the rest of the segment, after the first record and the 8-byte header of
                    // this one. Both are padded to 8 bytes
                    2 => max_payload - first.next_multiple_of(8) - 8 - rng.range(0, 7),
                    _ => max_payload - [1, 7, 8, 9, 16, 17][rng.range(0, 5)],
                }
            }
        }
    }

    /// How many records, from the first one, take up at least `bytes` with their headers but
    /// without the padding at the end of segments.
    pub fn count_for(&self, bytes: u64) -> u64 {
        let (mut id, mut sum) = (0, 0);
        while sum < bytes {
            sum += 8 + self.len(id).next_multiple_of(8) as u64;
            id += 1;
        }
        id
    }

    /// Replaces the contents of `out` with the payload of record `id`.
    pub fn fill(&self, id: u64, out: &mut Vec<u8>) {
        let len = self.len(id);
        assert!(len >= MIN_LEN, "no room for the id and the length");
        let mut rng = self.rng(id);
        out.clear();
        out.reserve(len + 8);
        out.extend_from_slice(&id.to_le_bytes());
        out.extend_from_slice(&(len as u64).to_le_bytes());
        while out.len() < len {
            out.extend_from_slice(&rng.next().to_le_bytes());
        }
        out.truncate(len);
    }

    pub fn payload(&self, id: u64) -> Vec<u8> {
        let mut out = Vec::new();
        self.fill(id, &mut out);
        out
    }

    /// Checks every byte of a payload and returns its id. `buf` is only there to be reused.
    pub fn check(&self, data: &[u8], buf: &mut Vec<u8>) -> Result<u64, String> {
        let Some(id) = data.first_chunk() else {
            return Err(format!("a record of {} bytes has no id", data.len()));
        };
        let id = u64::from_le_bytes(*id);
        self.fill(id, buf);
        if data == buf.as_slice() {
            return Ok(id);
        }
        let at = data.iter().zip(buf.iter()).position(|(a, b)| a != b);
        Err(format!(
            "record {id} is corrupt: {} bytes instead of {}, first difference at {at:?}",
            data.len(),
            buf.len(),
        ))
    }
}

#[test]
fn edges_fill_segments() {
    use spoolith::Record;

    let seg = 4096;
    let records = Records {
        seed: 1,
        lengths: Lengths::Edges {
            max_payload: seg as usize - 8,
        },
    };
    let frame = |id| {
        let data = &records.payload(id);
        Record { pos: 0, data }.next_pos()
    };
    let mut left = Vec::new();
    for group in (0..4000).step_by(4) {
        assert_eq!(frame(group), seg);
        assert_eq!(frame(group + 1) + frame(group + 2), seg);
        left.push(seg - frame(group + 3));
    }
    // exactly full, only room for the end marker, and more
    for n in [0, 8, 16] {
        assert!(left.contains(&n), "never {n} bytes left");
    }
}
