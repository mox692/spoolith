//! A ring buffer with disk persistence. See `docs/design.md` for the design.

mod cold;
mod commit;
mod config;
mod core;
mod frame;
mod header;
mod io;
mod lease;
mod loom;
mod memory;
mod monitor;
mod pos;
mod reader;
mod recovery;
mod remote;
mod ring;
mod shared;
mod stats;

#[cfg(test)]
mod tests;

pub use commit::CommitHandle;
pub use config::{ChecksumMode, Config, IoConfig, Preallocate, SyncMode};
pub use core::RecoveryInfo;
pub use monitor::{ReaderPosition, RingMonitor};
pub use reader::{LagPolicy, Reader, ReaderKind, ReaderOptions, StartAt, Visibility};
pub use remote::{Batch, Delivery, Event, RingHandle, SubscribeOptions, Subscription};
pub use ring::{AppendError, ReadError, Record, Ring, RingDriver};
pub use shared::SharedSlice;
#[cfg(feature = "metrics")]
pub use stats::{Log2Histogram, RingStats};
