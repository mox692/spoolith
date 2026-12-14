//! Shared harness for the benchmarks (Linux only).
//!
//! Every run of a case happens in a fresh child process (the bench binary re-executes itself
//! with `--child <case>`), so per-process state such as peak RSS and the page cache of the ring
//! file does not leak from one case into the next. The parent runs the cases round-robin
//! `--repeat` times, so slow drift of the machine is spread over all cases instead of
//! penalizing whichever case ran last.
//!
//! ```text
//! cargo bench --bench <name> -- [SECONDS] [DIR] [--seconds S] [--dir D] [--repeat N]
//!     [--filter GLOB] [--format table|json] [--out PATH]
//! ```

pub mod cpu;
pub mod env;
pub mod flush;
pub mod hist;
pub mod mem;
pub mod probe;
mod procfs;
pub mod ring;

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::{Map, Value, json};

/// Version of the JSON written by `--format json` / `--out`.
const SCHEMA: u32 = 1;

/// One benchmark case. The name is the stable key used to compare results across runs.
pub trait Case {
    /// Unique `scenario/param/param/...` name.
    fn name(&self) -> String;
    /// The parameters, as table columns and JSON `params`.
    fn params(&self) -> Vec<(&'static str, String)>;
    /// Runs the case once in this process. `dir` is empty and private to this run.
    fn run(&self, dir: &Path, duration: Duration) -> io::Result<Vec<Metric>>;
}

/// Lets one bench binary mix cases of different scenarios.
impl<C: Case + ?Sized> Case for Box<C> {
    fn name(&self) -> String {
        (**self).name()
    }

    fn params(&self) -> Vec<(&'static str, String)> {
        (**self).params()
    }

    fn run(&self, dir: &Path, duration: Duration) -> io::Result<Vec<Metric>> {
        (**self).run(dir, duration)
    }
}

/// One measured value of a run.
#[derive(Clone, Debug)]
pub struct Metric {
    pub key: String,
    /// Table header.
    pub label: String,
    pub unit: String,
    /// Decimals in the table.
    pub precision: usize,
    pub value: f64,
    /// Shown in the table; otherwise only in the JSON.
    pub table: bool,
}

impl Metric {
    /// Creates a metric.
    pub fn new(key: &str, label: &str, unit: &str, precision: usize, value: f64) -> Metric {
        Metric {
            key: key.into(),
            label: label.into(),
            unit: unit.into(),
            precision,
            value,
            table: true,
        }
    }

    /// Leaves the metric out of the table, to keep it readable.
    pub fn json_only(mut self) -> Metric {
        self.table = false;
        self
    }

    fn to_json(&self) -> Value {
        json!({
            "key": self.key,
            "label": self.label,
            "unit": self.unit,
            "precision": self.precision,
            "value": self.value,
            "table": self.table,
        })
    }

    fn from_json(v: &Value) -> Option<Metric> {
        Some(Metric {
            key: v["key"].as_str()?.into(),
            label: v["label"].as_str()?.into(),
            unit: v["unit"].as_str()?.into(),
            precision: v["precision"].as_u64()? as usize,
            value: v["value"].as_f64()?,
            table: v["table"].as_bool()?,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Format {
    Table,
    Json,
}

struct Options {
    seconds: f64,
    dir: Option<PathBuf>,
    repeat: usize,
    filter: Option<String>,
    format: Format,
    out: Option<PathBuf>,
    child: Option<String>,
}

impl Options {
    fn parse() -> io::Result<Options> {
        let mut opts = Options {
            seconds: 2.0,
            dir: None,
            repeat: 5,
            filter: None,
            format: Format::Table,
            out: None,
            child: None,
        };
        let mut positional = Vec::new();
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            let mut value = || {
                args.next()
                    .ok_or_else(|| invalid(format!("{arg} needs a value")))
            };
            match arg.as_str() {
                // `cargo bench` appends `--bench`
                "--bench" => {}
                "--seconds" => opts.seconds = parse_num(&value()?)?,
                "--dir" => opts.dir = Some(value()?.into()),
                "--repeat" => opts.repeat = parse_num(&value()?)?,
                "--filter" => opts.filter = Some(value()?),
                "--format" => {
                    opts.format = match value()?.as_str() {
                        "table" => Format::Table,
                        "json" => Format::Json,
                        f => return Err(invalid(format!("unknown format {f}"))),
                    }
                }
                "--out" => opts.out = Some(value()?.into()),
                "--child" => opts.child = Some(value()?),
                a if a.starts_with('-') => return Err(invalid(format!("unknown option {a}"))),
                _ => positional.push(arg),
            }
        }
        // `[SECONDS] [DIR]`, kept from the first version of the throughput bench
        let mut positional = positional.into_iter();
        if let Some(s) = positional.next() {
            opts.seconds = parse_num(&s)?;
        }
        if let Some(d) = positional.next() {
            opts.dir = Some(d.into());
        }
        if let Some(extra) = positional.next() {
            return Err(invalid(format!("unexpected argument {extra}")));
        }
        if opts.repeat == 0 {
            return Err(invalid("--repeat must be at least 1".into()));
        }
        Ok(opts)
    }
}

fn parse_num<T: std::str::FromStr>(s: &str) -> io::Result<T> {
    s.parse().map_err(|_| invalid(format!("not a number: {s}")))
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

/// Entry point of a bench binary: runs `cases` as described in the module docs.
pub fn main<C: Case>(scenario: &str, cases: Vec<C>) {
    if let Err(e) = run(scenario, cases) {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

fn run<C: Case>(scenario: &str, cases: Vec<C>) -> io::Result<()> {
    let opts = Options::parse()?;
    let duration = Duration::from_secs_f64(opts.seconds);
    if let Some(name) = &opts.child {
        let dir = opts
            .dir
            .as_deref()
            .ok_or_else(|| invalid("--child needs --dir".into()))?;
        let case = cases
            .iter()
            .find(|c| c.name() == *name)
            .ok_or_else(|| invalid(format!("unknown case {name}")))?;
        return child(case, dir, duration);
    }

    let cases: Vec<C> = cases
        .into_iter()
        .filter(|c| opts.filter.as_ref().is_none_or(|f| glob(f, &c.name())))
        .collect();
    if cases.is_empty() {
        return Err(invalid("no case matches --filter".into()));
    }
    let root = match &opts.dir {
        Some(d) => tempfile::tempdir_in(d)?,
        None => tempfile::tempdir()?,
    };
    eprintln!(
        "{scenario}: {} cases x {} rounds, {}s per run, dir = {}",
        cases.len(),
        opts.repeat,
        opts.seconds,
        root.path().display()
    );

    let mut runs: Vec<Vec<Vec<Metric>>> = vec![Vec::new(); cases.len()];
    for round in 1..=opts.repeat {
        for (case, out) in cases.iter().zip(&mut runs) {
            let name = case.name();
            eprintln!("[{round}/{}] {name}", opts.repeat);
            let dir = tempfile::tempdir_in(root.path())?;
            out.push(spawn_child(&name, dir.path(), &opts)?);
        }
    }

    let results: Vec<CaseResult> = cases
        .iter()
        .zip(runs)
        .map(|(case, runs)| CaseResult::new(case, runs))
        .collect::<io::Result<_>>()?;
    let doc = document(&opts, &results);
    if let Some(path) = &opts.out {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, serde_json::to_string_pretty(&doc)? + "\n")?;
    }
    let mut stdout = io::stdout().lock();
    match opts.format {
        Format::Table => print_table(&mut stdout, &results)?,
        Format::Json => writeln!(stdout, "{}", serde_json::to_string_pretty(&doc)?)?,
    }
    Ok(())
}

/// Runs one case and reports its metrics as one JSON line on stdout.
fn child<C: Case>(case: &C, dir: &Path, duration: Duration) -> io::Result<()> {
    let metrics = case.run(dir, duration)?;
    let line = json!({ "metrics": metrics.iter().map(Metric::to_json).collect::<Vec<_>>() });
    println!("{line}");
    Ok(())
}

fn spawn_child(name: &str, dir: &Path, opts: &Options) -> io::Result<Vec<Metric>> {
    let out = Command::new(std::env::current_exe()?)
        .arg("--child")
        .arg(name)
        .arg("--seconds")
        .arg(opts.seconds.to_string())
        .arg("--dir")
        .arg(dir)
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()?;
    if !out.status.success() {
        return Err(io::Error::other(format!(
            "{name}: child failed: {}",
            out.status
        )));
    }
    let bad = || io::Error::other(format!("{name}: malformed child output"));
    let line: Value = serde_json::from_slice(&out.stdout).map_err(|_| bad())?;
    line["metrics"]
        .as_array()
        .ok_or_else(bad)?
        .iter()
        .map(|m| Metric::from_json(m).ok_or_else(bad))
        .collect()
}

/// `*` matches any run of characters; everything else matches itself.
fn glob(pattern: &str, s: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern == s,
        Some((head, rest)) => {
            let Some(s) = s.strip_prefix(head) else {
                return false;
            };
            (0..=s.len())
                .filter(|&i| s.is_char_boundary(i))
                .any(|i| glob(rest, &s[i..]))
        }
    }
}

struct Summary {
    median: f64,
    min: f64,
    max: f64,
    stddev: f64,
}

impl Summary {
    fn new(values: &[f64]) -> Summary {
        let mut v = values.to_vec();
        v.sort_by(f64::total_cmp);
        let n = v.len();
        let median = if n % 2 == 1 {
            v[n / 2]
        } else {
            (v[n / 2 - 1] + v[n / 2]) / 2.0
        };
        let mean = v.iter().sum::<f64>() / n as f64;
        // sample standard deviation; 0 for a single run
        let stddev = if n > 1 {
            (v.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1) as f64).sqrt()
        } else {
            0.0
        };
        Summary {
            median,
            min: v[0],
            max: v[n - 1],
            stddev,
        }
    }
}

struct MetricResult {
    def: Metric,
    summary: Summary,
}

struct CaseResult {
    name: String,
    params: Vec<(&'static str, String)>,
    repeat: usize,
    metrics: Vec<MetricResult>,
}

impl CaseResult {
    fn new<C: Case>(case: &C, runs: Vec<Vec<Metric>>) -> io::Result<CaseResult> {
        let name = case.name();
        let first = &runs[0];
        let metrics = first
            .iter()
            .enumerate()
            .map(|(i, def)| {
                let values = runs
                    .iter()
                    .map(|run| match run.get(i) {
                        Some(m) if m.key == def.key => Ok(m.value),
                        _ => Err(io::Error::other(format!(
                            "{name}: runs report different metrics"
                        ))),
                    })
                    .collect::<io::Result<Vec<f64>>>()?;
                Ok(MetricResult {
                    def: def.clone(),
                    summary: Summary::new(&values),
                })
            })
            .collect::<io::Result<_>>()?;
        Ok(CaseResult {
            name,
            params: case.params(),
            repeat: runs.len(),
            metrics,
        })
    }
}

fn document(opts: &Options, results: &[CaseResult]) -> Value {
    let cases: Vec<Value> = results
        .iter()
        .map(|r| {
            let params: Map<String, Value> = r
                .params
                .iter()
                .map(|(k, v)| (k.to_string(), Value::from(v.as_str())))
                .collect();
            let metrics: Map<String, Value> = r
                .metrics
                .iter()
                .map(|m| {
                    let s = &m.summary;
                    let v = json!({
                        "unit": m.def.unit,
                        "median": s.median,
                        "min": s.min,
                        "max": s.max,
                        "stddev": s.stddev,
                    });
                    (m.def.key.clone(), v)
                })
                .collect();
            json!({ "name": r.name, "params": params, "repeat": r.repeat, "metrics": metrics })
        })
        .collect();
    let (commit, dirty) = env::commit();
    json!({
        "schema": SCHEMA,
        "commit": commit,
        "dirty": dirty,
        "timestamp": env::timestamp(),
        "settings": {
            "seconds": opts.seconds,
            "repeat": opts.repeat,
            "filter": opts.filter,
        },
        "env": env::collect(opts.dir.as_deref().unwrap_or(&std::env::temp_dir())),
        "cases": cases,
    })
}

/// Parameters, then the median of each table metric. A case without some metric (e.g. the
/// producer CPU of a case without a producer) shows `-`.
fn print_table(w: &mut impl Write, results: &[CaseResult]) -> io::Result<()> {
    let first = &results[0];
    // a metric only some cases have goes right after the metric that precedes it in those cases
    let mut columns: Vec<(&str, &str)> = Vec::new();
    for r in results {
        let mut at = 0;
        for m in r.metrics.iter().filter(|m| m.def.table) {
            match columns.iter().position(|(k, _)| *k == m.def.key) {
                Some(i) => at = i + 1,
                None => {
                    columns.insert(at, (&m.def.key, &m.def.label));
                    at += 1;
                }
            }
        }
    }
    let header: Vec<String> = first
        .params
        .iter()
        .map(|(k, _)| k.to_string())
        .chain(columns.iter().map(|(_, label)| label.to_string()))
        .collect();
    let rows: Vec<Vec<String>> = results
        .iter()
        .map(|r| {
            let cell = |key: &str| match r.metrics.iter().find(|m| m.def.key == key) {
                Some(m) => format!("{:.*}", m.def.precision, m.summary.median),
                None => "-".into(),
            };
            r.params
                .iter()
                .map(|(_, v)| v.clone())
                .chain(columns.iter().map(|(k, _)| cell(k)))
                .collect()
        })
        .collect();
    let widths: Vec<usize> = (0..header.len())
        .map(|i| {
            rows.iter()
                .map(|r| r[i].len())
                .chain([header[i].len()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    let nparams = first.params.len();
    // parameters are left-aligned, metrics right-aligned
    let line = |cells: &[String]| {
        cells
            .iter()
            .zip(&widths)
            .enumerate()
            .map(|(i, (c, &w))| {
                if i < nparams {
                    format!("{c:<w$}")
                } else {
                    format!("{c:>w$}")
                }
            })
            .collect::<Vec<_>>()
            .join("  ")
    };
    writeln!(w, "{}", line(&header))?;
    for r in &rows {
        writeln!(w, "{}", line(r))?;
    }
    if results.iter().any(|r| r.repeat > 1) {
        writeln!(w, "\n(median of {} runs)", first.repeat)?;
    }
    Ok(())
}
