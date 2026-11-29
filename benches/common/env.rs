//! What the numbers were measured on. Every field is best-effort and `null` when unknown.
//!
//! Results may be published, so nothing that identifies the host or the user (hostname, IP,
//! user name) goes in here; the machine is named only by `BENCH_MACHINE_ID`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

/// Describes the machine and the file system `dir` is on.
pub fn collect(dir: &Path) -> Value {
    let mount = mount_of(dir);
    let device = mount
        .as_ref()
        .and_then(|m| m.source.strip_prefix("/dev/"))
        .and_then(block_device);
    json!({
        "machine": std::env::var("BENCH_MACHINE_ID").ok(),
        "label": std::env::var("BENCH_MACHINE_LABEL").ok(),
        "cpu": cpu_model(),
        // affected by the affinity mask, which is what the bench can actually use
        "cores": std::thread::available_parallelism().ok().map(|n| n.get()),
        "smt": read("/sys/devices/system/cpu/smt/active").map(|s| s == "1"),
        "governor": read("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "boost": boost(),
        "kernel": read("/proc/sys/kernel/osrelease"),
        "fs": mount.map(|m| json!({
            // not the source: LVM volume names often contain the hostname
            "type": m.fstype,
            "options": m.options,
        })),
        "device": device,
        "rustc": output("rustc", &["-V"]),
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
    })
}

/// The commit of the working tree and whether it has uncommitted changes to tracked files.
pub fn commit() -> (Option<String>, Option<bool>) {
    let repo = env!("CARGO_MANIFEST_DIR");
    let sha = output("git", &["-C", repo, "rev-parse", "HEAD"]);
    let dirty = output_raw(
        "git",
        &["-C", repo, "status", "--porcelain", "--untracked-files=no"],
    )
    .map(|s| !s.trim().is_empty());
    (sha, dirty)
}

/// Current UTC time as RFC 3339, e.g. `2026-11-28T03:00:00Z`.
pub fn timestamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let (days, rem) = (secs / 86400, secs % 86400);
    let (y, m, d) = civil_from_days(days as i64);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Days since 1970-01-01 to (year, month, day). Howard Hinnant's `civil_from_days`.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

fn cpu_model() -> Option<String> {
    let info = fs::read_to_string("/proc/cpuinfo").ok()?;
    info.lines()
        .find_map(|l| l.strip_prefix("model name"))
        .and_then(|l| l.split_once(':'))
        .map(|(_, v)| v.trim().to_string())
}

/// Whether turbo / boost is enabled.
fn boost() -> Option<bool> {
    if let Some(no_turbo) = read("/sys/devices/system/cpu/intel_pstate/no_turbo") {
        return Some(no_turbo == "0");
    }
    read("/sys/devices/system/cpu/cpufreq/boost").map(|b| b == "1")
}

struct Mount {
    fstype: String,
    source: String,
    options: String,
}

/// The mount `dir` is on: the entry of `/proc/self/mountinfo` with the longest matching mount point.
fn mount_of(dir: &Path) -> Option<Mount> {
    let dir = fs::canonicalize(dir).ok()?;
    let info = fs::read_to_string("/proc/self/mountinfo").ok()?;
    let mut best: Option<(usize, Mount)> = None;
    for line in info.lines() {
        // id parent major:minor root mount-point options [optional...] - fstype source super-options
        let Some((pre, post)) = line.split_once(" - ") else {
            continue;
        };
        let pre: Vec<&str> = pre.split(' ').collect();
        let post: Vec<&str> = post.split(' ').collect();
        if pre.len() < 6 || post.len() < 2 {
            continue;
        }
        let point = PathBuf::from(unescape(pre[4]));
        if !dir.starts_with(&point) {
            continue;
        }
        let depth = point.components().count();
        // later entries are mounted on top of earlier ones at the same point
        if best.as_ref().is_none_or(|(d, _)| depth >= *d) {
            let mount = Mount {
                fstype: post[0].to_string(),
                source: unescape(post[1]),
                options: pre[5].to_string(),
            };
            best = Some((depth, mount));
        }
    }
    best.map(|(_, m)| m)
}

/// mountinfo writes space, tab, newline and backslash as `\ooo`.
fn unescape(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let oct = b
            .get(i + 1..i + 4)
            .filter(|o| o.iter().all(|c| (b'0'..=b'7').contains(c)));
        match oct {
            Some(o) if b[i] == b'\\' => {
                out.push(
                    o.iter()
                        .fold(0u8, |acc, c| acc.wrapping_mul(8) + (c - b'0')),
                );
                i += 4;
            }
            _ => {
                out.push(b[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Model and queue settings of the disk holding block device `name` (a disk or a partition).
fn block_device(name: &str) -> Option<Value> {
    let mut dev = fs::canonicalize(Path::new("/sys/class/block").join(name)).ok()?;
    if dev.join("partition").exists() {
        dev.pop();
    }
    let attr = |p: &str| read(dev.join(p));
    Some(json!({
        "name": dev.file_name().map(|n| n.to_string_lossy().into_owned()),
        "model": attr("device/model"),
        "rotational": attr("queue/rotational").map(|r| r == "1"),
        "write_cache": attr("queue/write_cache"),
    }))
}

fn read(path: impl AsRef<Path>) -> Option<String> {
    let s = fs::read_to_string(path).ok()?;
    let s = s.trim();
    (!s.is_empty()).then(|| s.to_string())
}

fn output(cmd: &str, args: &[&str]) -> Option<String> {
    output_raw(cmd, args)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn output_raw(cmd: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(cmd).args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}
