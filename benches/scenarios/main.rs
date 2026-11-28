//! Scenarios closer to a real application than the unthrottled throughput bench. The
//! benchmarks measure with Linux-only APIs, so on other systems the binary only builds (to keep
//! `cargo clippy --all-targets` working) and refuses to run.
//!
//! `cargo bench --bench scenarios -- [SECONDS] [DIR] [OPTIONS]` (options: `benches/common`)

// each bench uses only part of the shared harness
#[cfg(target_os = "linux")]
#[path = "../common/mod.rs"]
#[allow(dead_code)]
mod common;

#[cfg(target_os = "linux")]
mod fixed_rate;

#[cfg(target_os = "linux")]
fn main() {
    let cases: Vec<Box<dyn common::Case>> = fixed_rate::cases()
        .into_iter()
        .map(|c| Box::new(c) as Box<dyn common::Case>)
        .collect();
    common::main("scenarios", cases)
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("this benchmark runs on Linux only");
    std::process::exit(1);
}
