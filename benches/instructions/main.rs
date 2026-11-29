//! Instruction counts of the single-threaded, I/O-free paths, measured with Valgrind
//! (Callgrind) through gungraun. Unlike wall-clock time, the counts barely change from one
//! machine or run to the next, so they can gate pull requests on shared CI runners.
//!
//! Needs Valgrind and `gungraun-runner` of the same version as the `gungraun` dev-dependency:
//!
//! ```text
//! cargo install gungraun-runner --version <version in Cargo.lock>
//! cargo bench --bench instructions
//! ```
//!
//! Valgrind and the counters are Linux-only here, so on other systems the binary only builds
//! (to keep `cargo clippy --all-targets` working) and refuses to run.

// `include!` rather than `mod`: `gungraun::main!` defines `main`, which has to be at the root
#[cfg(target_os = "linux")]
include!("bench.rs");

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("this benchmark runs on Linux only");
    std::process::exit(1);
}
