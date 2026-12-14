//! The concurrency primitives of the protocols checked with loom: the real ones, or loom's in
//! tests built with `--cfg loom`.
//!
//! loom's types work only inside `loom::model`, so with `--cfg loom` run only the tests named
//! `loom_*`.

#[cfg(not(all(test, loom)))]
mod std;
#[cfg(not(all(test, loom)))]
pub(crate) use self::std::*;

#[cfg(all(test, loom))]
mod mocked;
#[cfg(all(test, loom))]
pub(crate) use self::mocked::*;
