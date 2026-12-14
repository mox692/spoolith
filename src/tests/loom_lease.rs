//! Model checks of the leases: the writer reuses a slot only after every read of it, and a
//! waiting append is woken by the return of the last lease.
//!
//! `UnsafeCell` stands in for the memory of a slot: loom reports a read and a write of it that
//! are not ordered. Nothing else wakes the writer here, so a missed wakeup shows up as a
//! deadlock.

use std::future::poll_fn;
use std::task::Poll;

use loom::cell::UnsafeCell;
use loom::future::block_on;
use loom::thread;

use crate::lease::{Lease, Leases};
use crate::loom::sync::Arc;

/// Waits until `slot` is free in the order of a stalled append: register, then check
fn wait_until_free(leases: &Leases, slot: usize) {
    block_on(poll_fn(|cx| {
        leases.wake_on_return(cx.waker());
        if leases.is_free(slot) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }));
}

struct Slot(UnsafeCell<u32>);

// SAFETY: the leases order the accesses, which is what these tests check.
unsafe impl Send for Slot {}
// SAFETY: as above.
unsafe impl Sync for Slot {}

impl Slot {
    fn read(&self) -> u32 {
        // SAFETY: loom fails the test if this races with a write.
        self.0.with(|p| unsafe { *p })
    }

    fn write(&self, value: u32) {
        // SAFETY: loom fails the test if this races with another access.
        self.0.with_mut(|p| unsafe { *p = value });
    }
}

/// Reads the slot on another thread, then returns the lease
fn spawn_consumer(memory: &Arc<Slot>, lease: Lease) -> thread::JoinHandle<()> {
    let memory = memory.clone();
    thread::spawn(move || {
        assert_eq!(memory.read(), 1);
        drop(lease);
    })
}

#[test]
fn loom_writer_waits_for_the_read() {
    loom::model(|| {
        let leases = Arc::new(Leases::new(1));
        let memory = Arc::new(Slot(UnsafeCell::new(1)));
        let consumer = spawn_consumer(&memory, Lease::new(&leases, 0));
        wait_until_free(&leases, 0);
        memory.write(2);
        consumer.join().unwrap();
    });
}

/// The reads through every lease are before the write, whichever was returned last
#[test]
fn loom_writer_waits_for_all_reads() {
    loom::model(|| {
        let leases = Arc::new(Leases::new(1));
        let memory = Arc::new(Slot(UnsafeCell::new(1)));
        let consumers = [(); 2].map(|()| spawn_consumer(&memory, Lease::new(&leases, 0)));
        wait_until_free(&leases, 0);
        memory.write(2);
        for c in consumers {
            c.join().unwrap();
        }
    });
}

/// The writer finds the slot free without waiting, as `try_append` does
#[test]
fn loom_check_without_waiting() {
    loom::model(|| {
        let leases = Arc::new(Leases::new(1));
        let memory = Arc::new(Slot(UnsafeCell::new(1)));
        let consumer = spawn_consumer(&memory, Lease::new(&leases, 0));
        if leases.is_free(0) {
            memory.write(2);
        }
        consumer.join().unwrap();
    });
}

/// The return of a lease on another slot takes the wakers and wakes the writer too early. It
/// must wait again, and then still be woken for its own slot
#[test]
fn loom_return_of_another_slot() {
    loom::model(|| {
        let leases = Arc::new(Leases::new(2));
        let returns = [0, 1].map(|slot| {
            let lease = Lease::new(&leases, slot);
            thread::spawn(move || drop(lease))
        });
        wait_until_free(&leases, 0);
        for r in returns {
            r.join().unwrap();
        }
    });
}

/// Two appends wait for the same slot: the return wakes both, not only the latest one
#[test]
fn loom_two_waiting_appends() {
    loom::model(|| {
        let leases = Arc::new(Leases::new(1));
        let lease = Lease::new(&leases, 0);
        // another task; which thread runs it does not matter for the wakeup
        let other = thread::spawn({
            let leases = leases.clone();
            move || wait_until_free(&leases, 0)
        });
        let consumer = thread::spawn(move || drop(lease));
        wait_until_free(&leases, 0);
        other.join().unwrap();
        consumer.join().unwrap();
    });
}
