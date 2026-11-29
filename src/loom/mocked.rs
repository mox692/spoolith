pub(crate) mod sync {
    use std::future::{Future, poll_fn};
    use std::task::{Poll, Waker};

    pub(crate) use ::loom::sync::{Arc, Mutex};

    pub(crate) mod atomic {
        pub(crate) use ::loom::sync::atomic::{
            AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering,
        };
    }

    /// Stands in for tokio's `Notify`, which loom cannot see into: tokio uses loom's types only
    /// in its own tests. Supports one waiter, and keeps one permit if notified before the wait.
    #[derive(Default)]
    pub(crate) struct Notify {
        state: Mutex<NotifyState>,
    }

    #[derive(Default)]
    struct NotifyState {
        permit: bool,
        waiter: Option<Waker>,
    }

    impl Notify {
        pub(crate) fn notify_one(&self) {
            let waiter = {
                let mut state = self.state.lock().unwrap();
                state.permit = true;
                state.waiter.take()
            };
            if let Some(w) = waiter {
                w.wake();
            }
        }

        pub(crate) fn notified(&self) -> impl Future<Output = ()> {
            poll_fn(|cx| {
                let mut state = self.state.lock().unwrap();
                if std::mem::take(&mut state.permit) {
                    return Poll::Ready(());
                }
                state.waiter = Some(cx.waker().clone());
                Poll::Pending
            })
        }
    }
}
