//! Model checks of how commits reach the driver.
//!
//! The driver here has no timer or other wakeup, unlike the real one, so a missed wakeup shows
//! up as a deadlock.

use loom::future::block_on;
use loom::thread;

use crate::commit::{CommitHandle, CommitSlot, CommitWake};
use crate::loom::sync::Arc;

/// Waits for `done` in the order of the real driver: arm, read the slots, wait
fn drive(wake: &CommitWake, mut done: impl FnMut() -> bool) {
    block_on(async {
        loop {
            wake.arm();
            if done() {
                return;
            }
            wake.notified().await;
        }
    });
}

#[test]
fn loom_commit_wakes_driver() {
    loom::model(|| {
        let wake = Arc::new(CommitWake::default());
        let slot = CommitSlot::new(0);
        let handle = CommitHandle::new(&slot, &wake);
        let committer = thread::spawn(move || {
            handle.commit(8);
            // only the commit may wake the driver, not the drop
            handle
        });
        drive(&wake, || slot.committed() == 8);
        drop(committer.join().unwrap());
    });
}

#[test]
fn loom_last_drop_wakes_driver() {
    loom::model(|| {
        let wake = Arc::new(CommitWake::default());
        let slot = CommitSlot::new(0);
        let handle = CommitHandle::new(&slot, &wake);
        let committer = thread::spawn(move || drop(handle));
        drive(&wake, || slot.settled(8));
        committer.join().unwrap();
    });
}

/// Only one of two racing commits notifies. The driver must still see both, although they are to
/// different slots
#[test]
fn loom_commits_to_two_slots() {
    loom::model(|| {
        let wake = Arc::new(CommitWake::default());
        let slots = [CommitSlot::new(0), CommitSlot::new(0)];
        let committers = [0, 1].map(|i: usize| {
            let handle = CommitHandle::new(&slots[i], &wake);
            thread::spawn(move || {
                handle.commit(8);
                handle
            })
        });
        drive(&wake, || slots.iter().all(|s| s.committed() == 8));
        for c in committers {
            drop(c.join().unwrap());
        }
    });
}

/// When the slot is settled because the last handle is gone, the commits made through every
/// handle are visible, whichever was dropped last: the final header must include them
#[test]
fn loom_settled_slot_has_the_last_commit() {
    loom::model(|| {
        let wake = Arc::new(CommitWake::default());
        let slot = CommitSlot::new(0);
        let handle = CommitHandle::new(&slot, &wake);
        let other = handle.clone();
        let committers = [
            thread::spawn(move || {
                handle.commit(8);
                drop(handle);
            }),
            thread::spawn(move || drop(other)),
        ];
        // past the commit, so that only the drops settle the slot
        drive(&wake, || slot.settled(16));
        assert_eq!(slot.committed(), 8);
        for c in committers {
            c.join().unwrap();
        }
    });
}
