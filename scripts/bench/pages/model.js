// What the page computes from the published results, without touching the DOM.

export const RESULT_SCHEMA = 1;

// What can differ between two runs on the same hardware. Left out: `warnings`, which vary from
// run to run, and the device name, which can change on every boot.
const ENV = ["kernel", "rustc", "governor", "boost", "smt", "cores", "cpus", "cpu", "profile", "fs"];

const show = (value) =>
  value === null || value === undefined
    ? "unknown"
    : typeof value === "object"
      ? Object.values(value).map(show).join(" ")
      : String(value);

/** Describes how the conditions of `run` differ from those of `previous`. */
export function conditionChanges(previous, run) {
  const conditions = ({ env, settings }) => ({
    ...Object.fromEntries(ENV.map((key) => [key, env[key]])),
    "write cache": env.device?.write_cache,
    "seconds per run": settings.seconds,
    repeat: settings.repeat,
  });
  const [before, after] = [conditions(previous), conditions(run)];
  return Object.keys(after)
    .filter((key) => show(before[key]) !== show(after[key]))
    .map((key) => `${key}: ${show(before[key])} → ${show(after[key])}`);
}

/** Adds `changes` to every run: what differs from the run measured before it. */
export function annotate(runs) {
  const sorted = [...runs].sort((a, b) => a.timestamp.localeCompare(b.timestamp));
  return sorted.map((run, i) => ({
    ...run,
    changes: i ? conditionChanges(sorted[i - 1], run) : [],
  }));
}

/** The last `count` commits any machine measured, oldest first. 0 means all. */
export function commitsOf(machines, count) {
  const commits = new Map();
  for (const run of machines.flatMap((m) => m.runs)) {
    commits.set(run.commit, { sha: run.commit, time: Date.parse(run.commit_time) });
  }
  const sorted = [...commits.values()].sort((a, b) => a.time - b.time || a.sha.localeCompare(b.sha));
  return sorted.slice(-count);
}

/**
 * One series per machine, with its points in the order of `commits`.
 *
 * `results` maps a run to its loaded result. With `ratio`, values are relative to the commit
 * `baseline`, or to the first point of each machine if that is empty. `unavailable` is set for a
 * machine that has points but no usable baseline.
 */
export function seriesOf(machines, commits, results, { caseName, metric, ratio, baseline }) {
  return machines.map((machine) => {
    const runs = new Map(machine.runs.map((run) => [run.commit, run]));
    let points = commits.flatMap((commit) => {
      const run = runs.get(commit.sha);
      const value = results.get(run)?.get(caseName)?.[metric];
      if (!value) return [];
      const alert = run.alerts.find((a) => a.case === caseName && a.metric === metric);
      const { median, min, max, unit } = value;
      return [{ commit, run, alert, median, min, max, unit }];
    });
    let unavailable = false;
    if (ratio && points.length) {
      const base = (baseline ? points.find((p) => p.commit.sha === baseline) : points[0])?.median;
      unavailable = !base;
      points = unavailable
        ? []
        : points.map((p) => ({
            ...p,
            median: p.median / base,
            min: p.min / base,
            max: p.max / base,
            unit: "× baseline",
          }));
    }
    return { machine, points, unavailable };
  });
}

/** Round axis ticks that cover `min` to `max`. */
export function ticks(min, max, count = 5) {
  const rough = (max - min) / count;
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 5, 10].find((s) => s * power >= rough * 0.999) * power;
  const first = Math.floor(min / step + 1e-9);
  const last = Math.ceil(max / step - 1e-9);
  // multiplying, not adding up, keeps rounding errors from accumulating
  return Array.from({ length: last - first + 1 }, (_, i) => Number(((first + i) * step).toPrecision(12)));
}

/**
 * The range of the value axis. It does not have to include 0, but spans at least 10 % of the
 * values: otherwise the axis would zoom in until plain noise looks like a big change.
 */
export function valueRange(points) {
  const min = Math.min(...points.map((p) => p.min));
  const max = Math.max(...points.map((p) => p.max));
  const middle = (min + max) / 2;
  const half = Math.max((max - min) * 0.55, Math.abs(middle) * 0.05) || 0.5;
  const low = middle - half;
  return [min >= 0 ? Math.max(low, 0) : low, middle + half];
}

/** Formats a value, compactly from 10,000 on. */
export function format(value) {
  const size = Math.abs(value);
  if (size >= 1e4) {
    return new Intl.NumberFormat("en", { notation: "compact", maximumSignificantDigits: 4 }).format(value);
  }
  if (size > 0 && size < 1e-4) return value.toExponential(2);
  return new Intl.NumberFormat("en", { maximumSignificantDigits: 4 }).format(value);
}
