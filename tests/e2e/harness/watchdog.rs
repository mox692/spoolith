//! Runs a scenario: fails it if it stops making progress, and keeps its ring files if it fails.

use std::any::Any;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use std::{env, thread};

use spoolith::{Config, ReaderPosition, Ring, RingDriver, RingMonitor};

/// Without any progress for this long, a scenario hangs. This is not a limit on its total time,
/// so it suits slow machines and long scenarios alike.
const STALL_LIMIT: Duration = Duration::from_secs(30);

const DEFAULT_SEED: u64 = 0x5eed;

/// What a scenario needs, shared by its threads.
#[derive(Clone)]
pub struct Scenario {
    pub seed: u64,
    dir: PathBuf,
    progress: Arc<Progress>,
}

#[derive(Default)]
struct Progress {
    /// Counts what the positions of the ring do not show, such as records read without a name.
    steps: AtomicU64,
    stage: Mutex<String>,
    ring: Mutex<Option<RingMonitor>>,
}

/// Any change of this is progress.
#[derive(Debug, PartialEq)]
struct Snapshot {
    steps: u64,
    stage: String,
    /// write, durable, tail, mem_low
    ring: Option<[u64; 4]>,
    readers: Vec<ReaderPosition>,
}

impl Progress {
    fn snapshot(&self) -> Snapshot {
        let ring = self.ring.lock().unwrap().clone();
        Snapshot {
            steps: self.steps.load(Ordering::Relaxed),
            stage: self.stage.lock().unwrap().clone(),
            readers: ring.as_ref().map_or(Vec::new(), |r| r.readers()),
            ring: ring.map(|r| [r.write_pos(), r.durable_pos(), r.tail(), r.mem_low()]),
        }
    }
}

impl Scenario {
    pub fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }

    /// Tells what the scenario is doing, which is shown if it hangs.
    pub fn stage(&self, stage: impl Into<String>) {
        let stage = stage.into();
        println!("{stage}");
        *self.progress.stage.lock().unwrap() = stage;
    }

    pub fn step(&self) {
        self.progress.steps.fetch_add(1, Ordering::Relaxed);
    }

    /// Opens a ring and watches its positions.
    pub fn open(&self, cfg: &Config) -> (Ring, RingDriver) {
        println!("{cfg:?}");
        let (ring, driver) = Ring::open(cfg.clone()).unwrap();
        *self.progress.ring.lock().unwrap() = Some(ring.monitor());
        (ring, driver)
    }
}

/// Runs a scenario with `SPOOLITH_E2E_SEED`, or always the same seed, in a new directory in
/// `SPOOLITH_E2E_DIR`, or the one for temporary files. The directory is kept if it fails.
pub fn run(scenario: impl FnOnce(&Scenario) + Send + 'static) {
    let seed = env::var("SPOOLITH_E2E_SEED").map_or(DEFAULT_SEED, |s| {
        s.parse().expect("SPOOLITH_E2E_SEED is not a number")
    });
    let parent = env::var_os("SPOOLITH_E2E_DIR").map_or_else(env::temp_dir, PathBuf::from);
    println!("SPOOLITH_E2E_SEED={seed}");
    if let Err(f) = run_in(&parent, seed, STALL_LIMIT, scenario) {
        panic!(
            "{}\nSPOOLITH_E2E_SEED={seed}, ring files kept in {}",
            f.message,
            f.dir.display()
        );
    }
}

struct Failure {
    message: String,
    dir: PathBuf,
}

fn run_in(
    parent: &Path,
    seed: u64,
    stall_limit: Duration,
    scenario: impl FnOnce(&Scenario) + Send + 'static,
) -> Result<(), Failure> {
    let dir = tempfile::Builder::new()
        .prefix("spoolith-e2e-")
        .tempdir_in(parent)
        .unwrap();
    let progress = Arc::new(Progress::default());
    let ctx = Scenario {
        seed,
        dir: dir.path().to_owned(),
        progress: progress.clone(),
    };
    // never sent to: it is dropped when the scenario ends or panics
    let (running, ended) = mpsc::channel::<()>();
    let body = thread::spawn(move || {
        let _running = running;
        scenario(&ctx);
    });

    let (mut last, mut since) = (progress.snapshot(), Instant::now());
    while ended.recv_timeout(stall_limit / 100) == Err(RecvTimeoutError::Timeout) {
        let now = progress.snapshot();
        if now != last {
            (last, since) = (now, Instant::now());
        } else if since.elapsed() >= stall_limit {
            // the threads of the scenario are stuck, and cannot be stopped
            return Err(Failure {
                message: format!("no progress for {stall_limit:?}: {last:#?}"),
                dir: dir.keep(),
            });
        }
    }
    body.join().map_err(|e| Failure {
        message: panic_message(&*e),
        dir: dir.keep(),
    })
}

fn panic_message(e: &(dyn Any + Send)) -> String {
    match (e.downcast_ref::<String>(), e.downcast_ref::<&str>()) {
        (Some(s), _) => s.clone(),
        (_, Some(s)) => (*s).to_owned(),
        _ => "the scenario panicked".to_owned(),
    }
}

mod tests {
    use std::fs;

    use super::super::{SMALL, runtime};
    use super::*;

    #[test]
    fn keeps_the_files_only_after_a_failure() {
        let parent = tempfile::tempdir().unwrap();
        let limit = STALL_LIMIT;
        let write = |ctx: &Scenario| fs::write(ctx.path("file"), "data").unwrap();
        assert!(run_in(parent.path(), 0, limit, write).is_ok());
        assert_eq!(fs::read_dir(parent.path()).unwrap().count(), 0);

        let failure = run_in(parent.path(), 0, limit, move |ctx| {
            write(ctx);
            panic!("failed on {}", "purpose");
        })
        .unwrap_err();
        assert_eq!(failure.message, "failed on purpose");
        assert_eq!(fs::read(failure.dir.join("file")).unwrap(), b"data");
    }

    /// A hang fails with the stage and the positions of the ring
    #[test]
    fn notices_a_hang() {
        let parent = tempfile::tempdir().unwrap();
        let (release, released) = mpsc::channel::<()>();
        let limit = Duration::from_millis(500);
        let failure = run_in(parent.path(), 0, limit, move |ctx| {
            ctx.stage("appending");
            let (ring, _driver) = ctx.open(&SMALL.config(&ctx.path("ring")));
            ring.try_append(&[0; 100]).unwrap();
            // the driver does not run, so this never ends
            runtime().block_on(async {
                let _ = tokio::time::timeout(limit * 20, ring.flush()).await;
            });
            let _ = released.recv();
        })
        .unwrap_err();
        for expected in ["no progress", "appending", "112"] {
            let message = &failure.message;
            assert!(message.contains(expected), "no {expected:?} in {message}");
        }
        assert!(failure.dir.join("ring").exists());
        drop(release);
    }

    /// The limit is not on the total time
    #[test]
    fn slow_progress_is_not_a_hang() {
        let parent = tempfile::tempdir().unwrap();
        let limit = Duration::from_secs(1);
        let res = run_in(parent.path(), 0, limit, |ctx| {
            for _ in 0..40 {
                thread::sleep(Duration::from_millis(50));
                ctx.step();
            }
        });
        assert!(res.is_ok());
    }
}
