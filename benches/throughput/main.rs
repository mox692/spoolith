//! Append throughput. The benchmarks measure with Linux-only APIs, so on other systems the
//! binary only builds (to keep `cargo clippy --all-targets` working) and refuses to run.

// each bench uses only part of the shared harness
#[cfg(target_os = "linux")]
#[path = "../common/mod.rs"]
#[allow(dead_code)]
mod common;

#[cfg(target_os = "linux")]
mod bench;

#[cfg(target_os = "linux")]
fn main() {
    common::main("throughput", bench::cases())
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("this benchmark runs on Linux only");
    std::process::exit(1);
}
