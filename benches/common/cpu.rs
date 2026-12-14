//! CPU time of individual threads, read from procfs.
//!
//! Threads are found by name (`/proc/self/task/*/comm`), so threads the crate spawns
//! internally (`ring-flush`) are measured the same way as the bench's own threads. A thread
//! must still be alive when it is sampled: its procfs entry disappears when it exits.

use std::fs;
use std::io;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use super::procfs;

/// A thread of this process, by kernel thread id.
pub struct ThreadHandle {
    pub name: &'static str,
    schedstat: PathBuf,
    stat: PathBuf,
    status: PathBuf,
}

impl ThreadHandle {
    /// Finds the only thread named `name`, waiting up to `timeout` for that to hold. A new
    /// thread starts with the name of the thread that spawned it and renames itself shortly
    /// after, so right after a spawn the name may be missing or appear twice.
    pub fn find(name: &'static str, timeout: Duration) -> io::Result<ThreadHandle> {
        let deadline = Instant::now() + timeout;
        loop {
            let mut found = Vec::new();
            for entry in fs::read_dir("/proc/self/task")? {
                let dir = entry?.path();
                // the thread may exit while we look
                if fs::read_to_string(dir.join("comm")).is_ok_and(|c| c.trim_end() == name) {
                    found.push(dir);
                }
            }
            match found.len() {
                1 => {
                    let dir = found.pop().unwrap();
                    return Ok(ThreadHandle {
                        name,
                        schedstat: dir.join("schedstat"),
                        stat: dir.join("stat"),
                        status: dir.join("status"),
                    });
                }
                _ if Instant::now() < deadline => thread::sleep(Duration::from_millis(1)),
                n => {
                    return Err(io::Error::other(format!(
                        "expected one thread named {name}, found {n}"
                    )));
                }
            }
        }
    }

    /// Reads the CPU time and context switches so far. Does not allocate.
    pub fn sample(&self) -> io::Result<CpuSample> {
        let mut buf = [0u8; 1024];
        let stat = procfs::read(&self.stat, &mut buf)?;
        // the fields after the command name, which is in parentheses and may contain anything
        let rest = stat
            .rfind(')')
            .map(|i| &stat[i + 1..])
            .ok_or_else(|| procfs::malformed(&self.stat))?;
        // `rest` starts at field 3 (state); utime and stime are fields 14 and 15
        let mut fields = rest.split_ascii_whitespace().skip(11);
        let mut tick = || -> io::Result<u64> {
            fields
                .next()
                .and_then(|f| f.parse().ok())
                .ok_or_else(|| procfs::malformed(&self.stat))
        };
        let (utime, stime) = (tick()?, tick()?);

        let mut buf = [0u8; 256];
        // schedstat has nanosecond resolution; stat only counts ticks. It is missing on kernels
        // without CONFIG_SCHED_INFO, then fall back to the ticks.
        let on_cpu = match procfs::read(&self.schedstat, &mut buf) {
            Ok(s) => s
                .split_ascii_whitespace()
                .next()
                .and_then(|f| f.parse().ok())
                .map(Duration::from_nanos)
                .ok_or_else(|| procfs::malformed(&self.schedstat))?,
            Err(_) => TICK * (utime + stime) as u32,
        };
        let mut buf = [0u8; 4096];
        let status = procfs::read(&self.status, &mut buf)?;
        let count = |key: &str| {
            status
                .lines()
                .find_map(|l| l.strip_prefix(key))
                .and_then(|v| v.trim().parse().ok())
                .ok_or_else(|| procfs::malformed(&self.status))
        };
        Ok(CpuSample {
            on_cpu,
            utime,
            stime,
            voluntary: count("voluntary_ctxt_switches:")?,
            involuntary: count("nonvoluntary_ctxt_switches:")?,
        })
    }
}

/// The kernel reports utime / stime in USER_HZ ticks, which is 100 Hz on every Linux ABI.
const TICK: Duration = Duration::from_millis(10);

/// CPU time used by a thread up to some point.
#[derive(Clone, Copy)]
pub struct CpuSample {
    on_cpu: Duration,
    utime: u64,
    stime: u64,
    voluntary: u64,
    involuntary: u64,
}

impl CpuSample {
    /// The CPU used between `earlier` and `self`.
    pub fn since(&self, earlier: &CpuSample) -> CpuUsage {
        let user = self.utime - earlier.utime;
        let sys = self.stime - earlier.stime;
        CpuUsage {
            cpu: self.on_cpu.saturating_sub(earlier.on_cpu),
            // tick-based, so only a rough split; 0 when the thread barely ran
            sys_ratio: if user + sys == 0 {
                0.0
            } else {
                sys as f64 / (user + sys) as f64
            },
            voluntary: self.voluntary - earlier.voluntary,
            involuntary: self.involuntary - earlier.involuntary,
        }
    }
}

/// CPU used by a thread over a window.
#[derive(Clone, Copy)]
pub struct CpuUsage {
    pub cpu: Duration,
    /// Share of `cpu` spent in the kernel.
    pub sys_ratio: f64,
    /// Times the thread blocked (e.g. waiting for a wake-up).
    pub voluntary: u64,
    /// Times the thread was preempted.
    pub involuntary: u64,
}
