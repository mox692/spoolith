//! A disk for tests that simulate crashes.
//!
//! Holds a "durable image" and a "list of not-yet-synced writes". `crash` applies a random subset
//! of the not-yet-synced writes to the image, including sector-granular tearing.
//!
//! A failed sync models Linux: the failed pages are marked clean, so the not-yet-synced writes
//! never reach the disk unless they are written again, although reads still see them. A sync
//! on the same handle then reports success without persisting anything until `reopen`. This is
//! stricter than Linux, so that a retry that skips the reopen or the rewrite loses data here.

use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Mutex, MutexGuard};

use super::{ColdReads, ReadDone, ReadJob, Storage};
use crate::header::{HEADER_SIZE, Header, slot_offset};
use crate::pos::Geometry;

const SECTOR: u64 = 512;

#[derive(Clone)]
pub(crate) struct SimDisk {
    state: Arc<Mutex<State>>,
    /// Locked during each sync. Separate from `state`, so that a held sync does not block reads.
    syncing: Arc<Mutex<()>>,
}

/// Syncs of the disk wait until this is dropped.
pub(crate) struct HeldSyncs<'a> {
    _syncing: MutexGuard<'a, ()>,
}

struct State {
    durable: Vec<u8>,
    /// durable with pending applied in order (reads observe this).
    current: Vec<u8>,
    pending: Vec<(u64, Vec<u8>)>,
    /// Some(n): crash after n more operations (every operation afterwards fails).
    ops_until_crash: Option<u64>,
    /// Make the next operation fail with an I/O error exactly once.
    fail_next: bool,
    /// Make the next sync fail with an I/O error exactly once.
    fail_next_sync: bool,
    /// Make every write / sync fail until cleared.
    fail_always: bool,
}

impl SimDisk {
    pub fn new(len: u64) -> SimDisk {
        let image = vec![0u8; len as usize];
        SimDisk {
            state: Arc::new(Mutex::new(State {
                durable: image.clone(),
                current: image,
                pending: Vec::new(),
                ops_until_crash: None,
                fail_next: false,
                fail_next_sync: false,
                fail_always: false,
            })),
            syncing: Arc::default(),
        }
    }

    /// A disk with the initial header written and synced.
    pub fn formatted(geo: &Geometry, flags: u32) -> SimDisk {
        let disk = SimDisk::new(geo.file_len());
        let mut buf = Box::new([0u8; HEADER_SIZE]);
        Header::initial(geo, flags, [1; 16]).encode_into(&mut buf);
        let mut st = disk.storage();
        st.write_at(&buf[..], slot_offset(0)).unwrap();
        st.sync().unwrap();
        disk
    }

    pub fn storage(&self) -> SimStorage {
        SimStorage {
            disk: self.clone(),
            poisoned: false,
        }
    }

    pub fn crash_after(&self, ops: u64) {
        self.state.lock().unwrap().ops_until_crash = Some(ops);
    }

    pub fn fail_next(&self) {
        self.state.lock().unwrap().fail_next = true;
    }

    pub fn fail_next_sync(&self) {
        self.state.lock().unwrap().fail_next_sync = true;
    }

    pub fn fail_always(&self, fail: bool) {
        self.state.lock().unwrap().fail_always = fail;
    }

    pub fn hold_syncs(&self) -> HeldSyncs<'_> {
        HeldSyncs {
            _syncing: self.syncing.lock().unwrap(),
        }
    }

    /// Simulates a power loss. For each not-yet-synced write, chooses one of: drop it / apply all of
    /// it / apply it randomly per sector. Returns a new disk holding the resulting image.
    pub fn crash(&self, rng: &mut SimRng) -> SimDisk {
        let st = self.state.lock().unwrap();
        let mut image = st.durable.clone();
        for (off, data) in &st.pending {
            let mode = rng.below(3);
            let end = off + data.len() as u64;
            let mut sector = off - off % SECTOR;
            while sector < end {
                let lo = sector.max(*off);
                let hi = (sector + SECTOR).min(end);
                let apply = match mode {
                    0 => false,
                    1 => true,
                    _ => rng.below(2) == 0,
                };
                if apply {
                    image[lo as usize..hi as usize]
                        .copy_from_slice(&data[(lo - off) as usize..(hi - off) as usize]);
                }
                sector += SECTOR;
            }
        }
        let disk = SimDisk::new(0);
        {
            let mut new = disk.state.lock().unwrap();
            new.durable = image.clone();
            new.current = image;
        }
        disk
    }
}

pub(crate) struct SimStorage {
    disk: SimDisk,
    /// A sync failed on this handle and it has not been reopened.
    poisoned: bool,
}

impl SimStorage {
    fn begin_op(st: &mut State) -> io::Result<()> {
        if std::mem::take(&mut st.fail_next) || st.fail_always {
            return Err(io::Error::other("injected I/O error"));
        }
        match &mut st.ops_until_crash {
            Some(0) => Err(io::Error::other("simulated crash")),
            Some(n) => {
                *n -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }
}

impl Storage for SimStorage {
    fn write_at(&mut self, buf: &[u8], off: u64) -> io::Result<()> {
        let mut st = self.disk.state.lock().unwrap();
        Self::begin_op(&mut st)?;
        let range = off as usize..off as usize + buf.len();
        st.current[range].copy_from_slice(buf);
        st.pending.push((off, buf.to_vec()));
        Ok(())
    }

    fn read_at(&mut self, buf: &mut [u8], off: u64) -> io::Result<()> {
        let st = self.disk.state.lock().unwrap();
        buf.copy_from_slice(&st.current[off as usize..off as usize + buf.len()]);
        Ok(())
    }

    fn sync(&mut self) -> io::Result<()> {
        let _syncing = self.disk.syncing.lock().unwrap();
        let mut st = self.disk.state.lock().unwrap();
        let st = &mut *st;
        let res = Self::begin_op(st).and_then(|()| {
            if std::mem::take(&mut st.fail_next_sync) {
                Err(io::Error::other("injected sync error"))
            } else {
                Ok(())
            }
        });
        if let Err(e) = res {
            // on a crash, `crash` decides which of the pending writes reached the disk
            if st.ops_until_crash != Some(0) {
                st.pending.clear();
                self.poisoned = true;
            }
            return Err(e);
        }
        if self.poisoned {
            st.pending.clear();
            return Ok(());
        }
        for (off, data) in st.pending.drain(..) {
            st.durable[off as usize..off as usize + data.len()].copy_from_slice(&data);
        }
        Ok(())
    }

    fn reopen(&mut self) -> io::Result<()> {
        self.poisoned = false;
        Ok(())
    }

    fn read_handle(&self) -> io::Result<Self> {
        Ok(self.disk.storage())
    }
}

/// SplitMix64.
pub(crate) struct SimRng(u64);

impl SimRng {
    pub fn new(seed: u64) -> SimRng {
        SimRng(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

/// Reads from disk that run only when the test says so, in any order. A held read has not
/// touched the disk yet: running it late reads whatever is there by then.
#[derive(Clone)]
pub(crate) struct HeldReads {
    disk: SimDisk,
    jobs: Rc<RefCell<Vec<ReadJob>>>,
}

impl HeldReads {
    pub fn new(disk: &SimDisk) -> HeldReads {
        HeldReads {
            disk: disk.clone(),
            jobs: Rc::default(),
        }
    }

    pub fn len(&self) -> usize {
        self.jobs.borrow().len()
    }

    /// Runs the `i`-th held read (in submission order) now.
    pub fn run(&self, i: usize) {
        let job = self.jobs.borrow_mut().remove(i);
        let mut buf = job.buf;
        let res = self
            .disk
            .storage()
            .read_at(&mut buf, job.disk_off)
            .map(|()| buf);
        let _ = job.done.send(res);
    }

    pub fn run_all(&self) {
        while self.len() > 0 {
            self.run(0);
        }
    }

    /// Fails the `i`-th held read with an I/O error.
    pub fn fail(&self, i: usize) {
        let job = self.jobs.borrow_mut().remove(i);
        let _ = job.done.send(Err(io::Error::other("injected read error")));
    }
}

impl ColdReads for HeldReads {
    fn submit_read(&self, disk_off: u64, buf: Box<[u8]>) -> ReadDone {
        let (done, rx) = tokio::sync::oneshot::channel();
        self.jobs.borrow_mut().push(ReadJob {
            disk_off,
            buf,
            done,
        });
        rx
    }
}
