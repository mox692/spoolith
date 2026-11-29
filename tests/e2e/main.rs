//! End-to-end tests: they use the ring like a user does, through the public API, with real files
//! and threads, and check every record they get back.

// far too much data for Miri
#![cfg(not(miri))]

mod harness;
mod persist;
mod restart;
mod upload;
