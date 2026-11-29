pub(crate) mod sync {
    pub(crate) use std::sync::{Arc, Mutex};
    pub(crate) use tokio::sync::Notify;

    pub(crate) mod atomic {
        pub(crate) use std::sync::atomic::{
            AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering,
        };
    }
}
