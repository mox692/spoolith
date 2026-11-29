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
mod memory;
#[cfg(target_os = "linux")]
mod open;

#[cfg(target_os = "linux")]
fn main() {
    fn boxed<C: common::Case + 'static>(cases: Vec<C>) -> Vec<Box<dyn common::Case>> {
        cases
            .into_iter()
            .map(|c| Box::new(c) as Box<dyn common::Case>)
            .collect()
    }
    let mut cases = boxed(fixed_rate::cases());
    cases.extend(boxed(memory::cases()));
    cases.extend(boxed(open::cases()));
    common::main("scenarios", cases)
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("this benchmark runs on Linux only");
    std::process::exit(1);
}
