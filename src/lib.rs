//! A ring buffer with disk persistence. See `docs/design.md` for the design.

mod config;
mod core;
mod frame;
mod header;
mod io;
mod memory;
mod pos;
mod reader;
mod recovery;
mod ring;
mod stats;

#[cfg(test)]
mod tests;

pub use config::{ChecksumMode, Config, IoConfig, Preallocate, SyncMode};
pub use core::RecoveryInfo;
pub use reader::{Reader, ReaderOptions, StartAt, Visibility};
pub use ring::{AppendError, ReadError, Record, Ring, RingDriver};
#[cfg(feature = "metrics")]
pub use stats::{Log2Histogram, RingStats};
