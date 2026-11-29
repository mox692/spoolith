// The benchmark page: reads the results that publish.sh puts next to it and draws them.
//
// Text from the results only ever goes through textContent, never innerHTML.

import { RESULT_SCHEMA, annotate, commitsOf, format, seriesOf, ticks, valueRange } from "./model.js";

const REPO = "https://github.com/mox692/spoolith";
const COLORS = 8;
const MAX_ALERTS = 100;
const RANGES = { 30: "Last 30 commits", 90: "Last 90 commits", 365: "Last 365 commits", 0: "All commits" };
const DEFAULTS = {
  range: "30",
  case: "fixed-rate/channel/21B/data/none/100k/10ms",
  // at a fixed rate this is the CPU usage, scaled; unlike the usage, it is checked for alerts
  metric: "ring_cpu_ns_per_append",
  mode: "absolute",
  baseline: "",
  commit: "",
  hidden: "",
};
// listed first; the other metrics follow alphabetically
const MAIN_METRICS = [
  "appends_per_sec",
  "ring_cpu_util",
  "ring_flush_cpu_util",
  "producer_cpu_util",
  "ring_cpu_ns_per_append",
  "total_cpu_ns_per_append",
  "allocs_per_append",
  "rss_mib",
  "rss_over_ring_mib",
  "write_amplification",
  "batch_p99_ns",
  "lat_p99_us",
  "flush_latency_p99_us",
  "open_ms",
];

const $ = (id) => document.getElementById(id);
const state = { ...DEFAULTS };
const results = new Map(); // run -> Map(case name -> metrics)
const failed = new Set(); // runs whose result could not be loaded
let machines = [];
let view = null; // what is drawn: { commits, series }
let cursor = -1; // index into view.commits
let updates = 0;

// --- DOM helpers ---------------------------------------------------------------------------

function fill(node, attributes, children) {
  for (const [key, value] of Object.entries(attributes)) {
    if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
    else node.setAttribute(key, value);
  }
  node.append(...children.flat());
  return node;
}

const el = (name, attributes = {}, ...children) =>
  fill(document.createElement(name), attributes, children);

const svg = (name, attributes = {}, ...children) =>
  fill(document.createElementNS("http://www.w3.org/2000/svg", name), attributes, children);

const day = (time) => new Date(time).toISOString().slice(0, 10);
const short = (sha) => sha.slice(0, 7);
const commitLink = (sha) => el("a", { href: `${REPO}/commit/${sha}` }, short(sha));
const withUnit = (value, unit) =>
  `${format(value)}${["count", "ratio"].includes(unit) ? "" : ` ${unit}`}`;
const spread = (p) => `${format(p.min)} to ${format(p.max)}`;

const color = (machine) => `var(--series-${machine.slot % COLORS})`;

/** The marker of a machine. Past the 8 colors, the shape tells machines apart. */
function marker(machine, x, y, r = 4) {
  const shapes = [
    () => svg("circle", { cx: x, cy: y, r }),
    () => svg("rect", { x: x - r, y: y - r, width: 2 * r, height: 2 * r }),
    () => svg("path", { d: `M${x} ${y - r - 1}L${x + r + 1} ${y + r}H${x - r - 1}Z` }),
  ];
  const shape = shapes[Math.floor(machine.slot / COLORS) % shapes.length]();
  return fill(shape, { fill: color(machine), stroke: "var(--surface)", "stroke-width": 2, "paint-order": "stroke" }, []);
}

const swatch = (machine) =>
  svg(
    "svg",
    { width: 20, height: 12, "aria-hidden": "true" },
    svg("path", { d: "M0 6H20", stroke: color(machine), "stroke-width": 2 }),
    marker(machine, 10, 6),
  );

function table(node, header, rows) {
  node.replaceChildren(
    el("thead", {}, el("tr", {}, header.map((h) => el("th", { scope: "col" }, h)))),
    el("tbody", {}, rows.map((cells) => el("tr", {}, cells.map((c) => (c.nodeName === "TD" ? c : el("td", {}, c)))))),
  );
}

// --- Loading -------------------------------------------------------------------------------

async function getJson(path, options, missing) {
  const response = await fetch(path, options);
  if (response.status === 404 && missing !== undefined) return missing;
  if (!response.ok) throw new Error(`${path}: HTTP ${response.status}`);
  return response.json();
}

async function loadMachines() {
  const fresh = { cache: "no-cache" };
  const index = await getJson("machines.json", fresh, []);
  // by registration, so that a new machine does not change the color of the others
  index.sort((a, b) => a.registered.localeCompare(b.registered) || a.id.localeCompare(b.id));
  return Promise.all(
    index.map(async (machine, slot) => {
      const dir = `machines/${encodeURIComponent(machine.id)}`;
      const [runs, status] = await Promise.all([
        getJson(`${dir}/runs.json`, fresh, []),
        getJson(`${dir}/status.json`, fresh, null),
      ]);
      return { ...machine, slot, status, runs: annotate(runs.map((r) => ({ ...r, url: `${dir}/${r.path}` }))) };
    }),
  );
}

async function loadResults(runs) {
  const queue = runs.filter((run) => !results.has(run));
  const worker = async () => {
    for (let run = queue.shift(); run; run = queue.shift()) {
      try {
        // results never change once published
        const result = await getJson(run.url, { cache: "force-cache" });
        if (result.schema !== RESULT_SCHEMA) throw new Error(`${run.url}: unknown schema`);
        results.set(run, new Map(result.cases.map((c) => [c.name, c.metrics])));
        failed.delete(run);
      } catch (error) {
        // one broken result should not hide the others
        console.error(error);
        failed.add(run);
      }
    }
  };
  await Promise.all(Array.from({ length: 6 }, worker));
}

// --- State ---------------------------------------------------------------------------------

function readHash() {
  const params = new URLSearchParams(location.hash.slice(1));
  for (const key of Object.keys(DEFAULTS)) state[key] = params.get(key) ?? DEFAULTS[key];
  if (!Object.hasOwn(RANGES, state.range)) state.range = DEFAULTS.range;
  if (state.mode !== "ratio") state.mode = DEFAULTS.mode;
}

function writeHash() {
  const changed = Object.entries(state).filter(([key, value]) => value !== DEFAULTS[key]);
  const hash = new URLSearchParams(changed).toString();
  history.replaceState(null, "", hash ? `#${hash}` : location.pathname + location.search);
}

const hiddenIds = () => new Set(state.hidden.split(",").filter(Boolean));

function set(changes) {
  Object.assign(state, changes);
  update();
}

function options(select, entries, value) {
  select.replaceChildren(
    ...entries.map(([key, label]) =>
      Array.isArray(label)
        ? el("optgroup", { label: key }, label.map((name) => el("option", { value: name }, name)))
        : el("option", { value: key }, label),
    ),
  );
  select.value = value;
}

/** Loads what the state asks for, and draws it. */
async function update() {
  const id = ++updates;
  hideCursor();
  const commits = commitsOf(machines, Number(state.range));
  const shas = new Set(commits.map((c) => c.sha));
  const runs = machines.flatMap((m) => m.runs.filter((r) => shas.has(r.commit)));
  const charts = document.querySelectorAll(".chart");
  charts.forEach((c) => c.classList.add("loading"));
  await loadResults(runs);
  // a newer update took over while this one was loading
  if (id !== updates) return;
  charts.forEach((c) => c.classList.remove("loading"));

  // choices that do not exist in this range fall back to ones that do
  const cases = new Map();
  for (const run of runs) {
    for (const [name, metrics] of results.get(run) ?? []) {
      if (!cases.has(name)) cases.set(name, new Set());
      Object.keys(metrics).forEach((m) => cases.get(name).add(m));
    }
  }
  if (!cases.has(state.case)) state.case = cases.has(DEFAULTS.case) ? DEFAULTS.case : ([...cases.keys()][0] ?? "");
  const available = cases.get(state.case) ?? new Set();
  const main = MAIN_METRICS.filter((m) => available.has(m));
  const other = [...available].filter((m) => !main.includes(m)).sort();
  if (!available.has(state.metric)) {
    state.metric = available.has(DEFAULTS.metric) ? DEFAULTS.metric : (main[0] ?? other[0] ?? "");
  }
  if (!shas.has(state.baseline)) state.baseline = "";
  if (!shas.has(state.commit)) state.commit = "";
  writeHash();

  const groups = Map.groupBy([...cases.keys()], (name) => name.split("/")[0]);
  options($("range"), Object.entries(RANGES).sort(([a], [b]) => (Number(a) || Infinity) - (Number(b) || Infinity)), state.range);
  options($("case"), [...groups], state.case);
  options($("metric"), [["Main", main], ["Other", other]].filter(([, names]) => names.length), state.metric);
  const newestFirst = [...commits].reverse().map((c) => [c.sha, `${short(c.sha)} (${day(c.time)})`]);
  options($("baseline"), [["", "First result of each machine"], ...newestFirst], state.baseline);
  options($("commit"), [["", "Latest with a result"], ...newestFirst], state.commit);
  $("mode").value = state.mode;
  $("baseline").disabled = state.mode !== "ratio";

  const hidden = hiddenIds();
  const all = seriesOf(machines, commits, results, {
    caseName: state.case,
    metric: state.metric,
    ratio: state.mode === "ratio",
    baseline: state.baseline,
  });
  view = { commits, series: all.filter((s) => !hidden.has(s.machine.id)) };

  const missing = runs.filter((run) => failed.has(run)).length;
  $("message").textContent = missing ? `Results that could not be loaded: ${missing}. Reload to try again.` : "";
  $("message").hidden = !missing;
  drawLegend(all, hidden);
  drawTrend();
  drawValues();
  drawBars();
  drawAlerts(runs);
}

// --- Machines, legend and tables -----------------------------------------------------------

function statusText({ status }) {
  if (!status) return ["No results yet"];
  const when = `${day(status.timestamp)}`;
  if (status.ok) return [el("b", { class: "better" }, "✓"), ` OK, ${when}`];
  const commit = /^[0-9a-f]{40}$/.test(status.commit) ? [" for ", commitLink(status.commit)] : [];
  return [el("b", { class: "worse" }, "▲"), ` Failed (${status.stage})`, ...commit, `, ${when}`];
}

function drawMachines() {
  table(
    $("machines"),
    ["Machine", "Hardware", "Last run", "Warnings of the last result"],
    machines.map((m) => [
      el("td", { class: "number" }, swatch(m), m.id),
      m.label,
      el("td", {}, ...statusText(m)),
      m.runs.at(-1)?.env.warnings?.join("; ") || "–",
    ]),
  );
}

function drawLegend(series, hidden) {
  const focused = document.activeElement?.dataset?.machine;
  $("legend").replaceChildren(
    ...series
      .filter((s) => s.points.length || s.unavailable)
      .map(({ machine }) =>
        el(
          "button",
          {
            type: "button",
            title: machine.label,
            "data-machine": machine.id,
            "aria-pressed": String(!hidden.has(machine.id)),
            onclick: () => {
              const ids = hiddenIds();
              if (!ids.delete(machine.id)) ids.add(machine.id);
              set({ hidden: [...ids].join(",") });
            },
          },
          swatch(machine),
          machine.id,
        ),
      ),
  );
  // redrawing must not take the keyboard focus away
  if (focused) $("legend").querySelector(`[data-machine="${CSS.escape(focused)}"]`)?.focus();
}

function drawValues() {
  const { commits, series } = view;
  const shown = series.filter((s) => s.points.length);
  const rows = [...commits].reverse().map((commit) => {
    const notes = [];
    const cells = shown.map(({ machine, points }) => {
      const point = points.find((p) => p.commit === commit);
      if (!point) return "–";
      if (point.alert) notes.push(`${machine.id}: ${alertText(point.alert)}`);
      if (point.run.changes.length) notes.push(`${machine.id}: ${point.run.changes.join(", ")}`);
      return el("td", { class: "number" }, `${format(point.median)} (${spread(point)})`);
    });
    return [commitLink(commit.sha), el("td", { class: "number" }, day(commit.time)), ...cells, notes.join("; ")];
  });
  table($("values"), ["Commit", "Committed", ...shown.map((s) => `${s.machine.id}: median (min to max)`), "Notes"], rows);
}

const alertText = (alert) =>
  `${alert.worse ? "▲ worse" : "✓ better"} than usual (${format(alert.median)} → ${format(alert.value)})`;

function drawAlerts(runs) {
  const hidden = hiddenIds();
  const alerts = machines
    .filter((m) => !hidden.has(m.id))
    .flatMap((machine) =>
      machine.runs
        .filter((run) => runs.includes(run))
        .flatMap((run) => run.alerts.map((alert) => ({ machine, run, alert }))),
    )
    .sort((a, b) => b.run.timestamp.localeCompare(a.run.timestamp) || b.alert.worse - a.alert.worse);
  const more = alerts.length > MAX_ALERTS ? `, latest ${MAX_ALERTS} shown` : "";
  $("alerts-title").textContent = `Unusual results in this range (${alerts.length}${more})`;
  $("alerts").hidden = !alerts.length;
  table(
    $("alerts"),
    ["Commit", "Measured", "Machine", "Case and metric", "Usual", "Measured value", ""],
    alerts.slice(0, MAX_ALERTS).map(({ machine, run, alert }) => [
      commitLink(run.commit),
      el("td", { class: "number" }, day(run.timestamp)),
      el("td", { class: "number" }, swatch(machine), machine.id),
      el(
        "button",
        {
          type: "button",
          class: "link",
          onclick: () => {
            set({ case: alert.case, metric: alert.metric, commit: run.commit });
            $("filters").scrollIntoView();
          },
        },
        `${alert.case} ${alert.metric}`,
      ),
      format(alert.median),
      format(alert.value),
      el(
        "td",
        { class: "number" },
        el("b", { class: alert.worse ? "worse" : "better" }, alert.worse ? "▲" : "✓"),
        alert.worse ? " worse" : " better",
      ),
    ]),
  );
}

// --- Trend chart ---------------------------------------------------------------------------

/** Places labels at the line ends, or returns nothing if they would overlap. */
function endLabels(series, x, y) {
  if (series.length < 2 || series.length > 4) return [];
  const ends = series.map(({ machine, points }) => ({ machine, y: y(points.at(-1).median) }));
  const sorted = ends.map((e) => e.y).sort((a, b) => a - b);
  if (sorted.some((v, i) => i && v - sorted[i - 1] < 14)) return [];
  return ends.map((e) => svg("text", { x, y: e.y + 4 }, e.machine.id));
}

function drawTrend() {
  const { commits, series } = view;
  const shown = series.filter((s) => s.points.length);
  const points = shown.flatMap((s) => s.points);
  const box = $("trend");
  const unit = points[0]?.unit;
  $("trend-title").textContent = `${state.metric}${unit ? ` (${unit})` : ""}`;
  const unavailable = series.filter((s) => s.unavailable).map((s) => s.machine.id);
  $("trend-note").textContent =
    state.case + (unavailable.length ? `. No usable baseline (missing or 0): ${unavailable.join(", ")}` : "");
  view.plot = null;
  if (!points.length) {
    box.replaceChildren(el("p", {}, "No values to show."));
    return;
  }

  const width = Math.max(box.clientWidth, 280);
  const height = 340;
  const longest = Math.max(...shown.map((s) => s.machine.id.length));
  const wide = width > 600;
  const margin = { top: 24, right: wide ? Math.min(longest * 7 + 20, 220) : 16, bottom: 28, left: 64 };
  const right = width - margin.right;
  const bottom = height - margin.bottom;

  const yTicks = ticks(...valueRange(points));
  const [low, high] = [yTicks[0], yTicks.at(-1)];
  const y = (v) => bottom - ((v - low) / (high - low)) * (bottom - margin.top);
  const [start, end] = [commits[0].time, commits.at(-1).time];
  const x = (t) =>
    end === start ? (margin.left + right) / 2 : margin.left + 8 + ((t - start) / (end - start)) * (right - margin.left - 16);

  const root = svg("svg", {
    width,
    height,
    tabindex: 0,
    role: "application",
    "aria-label": `${state.metric} of ${state.case} by commit. Arrow keys move between commits, Enter selects one. The table below has the same values.`,
  });
  for (const tick of yTicks) {
    root.append(
      svg("path", { class: tick === low ? "axis" : "grid", d: `M${margin.left} ${y(tick)}H${right}` }),
      svg("text", { x: margin.left - 8, y: y(tick) + 4, "text-anchor": "end" }, format(tick)),
    );
  }
  const dates = Math.max(2, Math.min(6, Math.floor((right - margin.left) / 110)));
  const labels = new Set(
    end === start ? [start] : Array.from({ length: dates }, (_, i) => start + ((end - start) * i) / (dates - 1)),
  );
  let lastDay = "";
  for (const time of labels) {
    // in a short range, several ticks can fall on the same day
    if (day(time) === lastDay) continue;
    lastDay = day(time);
    const anchor = end === start ? "middle" : time === start ? "start" : time === end ? "end" : "middle";
    root.append(svg("text", { x: x(time), y: height - 8, "text-anchor": anchor }, lastDay));
  }

  for (const commit of commits) {
    const changed = points.some((p) => p.commit === commit && p.run.changes.length);
    if (!changed) continue;
    root.append(
      svg("path", { class: "change", d: `M${x(commit.time)} ${margin.top}V${bottom}` }),
      svg("text", { x: x(commit.time), y: margin.top - 8, "text-anchor": "middle" }, "◆"),
    );
  }
  const selected = commits.find((c) => c.sha === state.commit);
  if (selected) root.append(svg("path", { class: "selected", d: `M${x(selected.time)} ${margin.top}V${bottom}` }));

  const dense = commits.length * 14 > right - margin.left;
  for (const { machine, points } of shown) {
    const whiskers = points.map((p) => `M${x(p.commit.time)} ${y(p.min)}V${y(p.max)}`).join("");
    const line = points.map((p, i) => `${i ? "L" : "M"}${x(p.commit.time)} ${y(p.median)}`).join("");
    root.append(
      svg("path", { d: whiskers, stroke: color(machine), opacity: 0.5 }),
      svg("path", {
        d: line,
        fill: "none",
        stroke: color(machine),
        "stroke-width": 2,
        "stroke-linejoin": "round",
        "stroke-linecap": "round",
      }),
    );
  }
  // on top of all lines
  for (const { machine, points } of shown) {
    for (const p of points) {
      const [px, py] = [x(p.commit.time), y(p.median)];
      if (!dense || p.alert || p === points.at(-1)) root.append(marker(machine, px, py));
      if (!p.alert) continue;
      const below = py < margin.top + 24;
      const attributes = { class: p.alert.worse ? "worse" : "better", x: px, y: below ? py + 20 : py - 10 };
      root.append(svg("text", { ...attributes, "text-anchor": "middle" }, p.alert.worse ? "▲" : "✓"));
    }
  }
  if (wide) root.append(...endLabels(shown, right + 4, y));

  const crosshair = svg("path", { class: "crosshair", visibility: "hidden" });
  root.append(crosshair);
  view.plot = { root, crosshair, x, top: margin.top, bottom };

  const nearest = (event) => {
    const px = event.clientX - root.getBoundingClientRect().left;
    const distance = (c) => Math.abs(x(c.time) - px);
    return commits.reduce((best, c, i) => (distance(c) < distance(commits[best]) ? i : best), 0);
  };
  root.addEventListener("pointermove", (event) => showCursor(nearest(event)));
  root.addEventListener("pointerleave", hideCursor);
  root.addEventListener("click", (event) => set({ commit: commits[nearest(event)].sha }));
  root.addEventListener("blur", hideCursor);
  root.addEventListener("keydown", (event) => {
    const last = commits.length - 1;
    const from = cursor < 0 ? last + 1 : cursor;
    const moves = { ArrowLeft: from - 1, ArrowRight: cursor < 0 ? last : cursor + 1, Home: 0, End: last };
    if (event.key in moves) showCursor(Math.max(0, Math.min(last, moves[event.key])));
    else if (event.key === "Enter" && cursor >= 0) set({ commit: commits[cursor].sha });
    else if (event.key === "Escape") hideCursor();
    else return;
    event.preventDefault();
  });
  const focused = box.contains(document.activeElement);
  box.replaceChildren(root);
  if (focused) root.focus({ preventScroll: true });
}

function showCursor(index) {
  if (!view?.plot) return;
  cursor = index;
  const { commits, series, plot } = view;
  const commit = commits[index];
  const x = plot.x(commit.time);
  plot.crosshair.setAttribute("d", `M${x} ${plot.top}V${plot.bottom}`);
  plot.crosshair.setAttribute("visibility", "visible");

  const lines = [el("p", {}, el("strong", {}, short(commit.sha)), ` ${day(commit.time)}`)];
  for (const { machine, points } of series.filter((s) => s.points.length)) {
    const p = points.find((point) => point.commit === commit);
    const value = p ? withUnit(p.median, p.unit) : "no result";
    lines.push(el("p", {}, swatch(machine), el("strong", {}, value), ` ${machine.id}${p ? ` (${spread(p)})` : ""}`));
    if (p?.alert) lines.push(el("p", {}, alertText(p.alert)));
    if (p?.run.changes.length) lines.push(el("p", {}, `◆ ${p.run.changes.join(", ")}`));
    if (p?.run.env.warnings?.length) lines.push(el("p", {}, `Warnings: ${p.run.env.warnings.join("; ")}`));
  }
  const rect = plot.root.getBoundingClientRect();
  showTooltip(lines, rect.left + x, rect.top + plot.top);
}

function showTooltip(lines, x, y) {
  const tooltip = $("tooltip");
  tooltip.replaceChildren(...lines);
  tooltip.hidden = false;
  const { width, height } = tooltip.getBoundingClientRect();
  const left = x + 16 + width > innerWidth ? x - 16 - width : x + 16;
  tooltip.style.left = `${Math.max(8, Math.min(left, innerWidth - width - 8))}px`;
  tooltip.style.top = `${Math.max(8, Math.min(y, innerHeight - height - 8))}px`;
}

function hideCursor() {
  cursor = -1;
  $("tooltip").hidden = true;
  view?.plot?.crosshair.setAttribute("visibility", "hidden");
}

// --- Machines at one commit ----------------------------------------------------------------

function drawBars() {
  const { commits, series } = view;
  const box = $("bars");
  const at = (sha) =>
    series.flatMap(({ machine, points }) => {
      const point = points.find((p) => p.commit.sha === sha);
      return point ? [{ machine, point }] : [];
    });
  const sha = state.commit || commits.findLast((c) => at(c.sha).length)?.sha;
  const rows = sha ? at(sha) : [];
  if (!rows.length) {
    box.replaceChildren(el("p", {}, "No values to show."));
    return;
  }
  const title = el("p", {}, commitLink(sha), ` ${state.case} ${state.metric}`);
  if (rows.length === 1) {
    // a single bar has nothing to be compared with
    const [{ machine, point }] = rows;
    const value = el("strong", {}, withUnit(point.median, point.unit));
    box.replaceChildren(title, el("p", {}, swatch(machine), value, ` ${machine.id} (${spread(point)})`));
    return;
  }

  const width = Math.max(box.clientWidth, 280);
  const rowHeight = 52;
  const height = rows.length * rowHeight;
  const max = Math.max(...rows.map((r) => r.point.median), 0);
  const min = Math.min(...rows.map((r) => r.point.median), 0);
  const x = (v) => (max === min ? 0 : ((v - min) / (max - min)) * (width - 130));
  const root = svg("svg", { width, height, role: "group", "aria-label": `${state.metric} by machine at ${short(sha)}` });
  rows.forEach(({ machine, point }, i) => {
    const top = i * rowHeight + 22;
    const [from, to] = [x(0), x(point.median)];
    const length = Math.abs(to - from);
    const r = Math.min(4, length);
    const s = to < from ? -1 : 1;
    // rounded at the value, square at the baseline
    const bar = `M${from} ${top}H${to - s * r}q${s * r} 0 ${s * r} ${r}V${top + 20 - r}q0 ${r} ${-s * r} ${r}H${from}Z`;
    const value = withUnit(point.median, point.unit);
    const lines = () => [
      el("p", {}, swatch(machine), el("strong", {}, value), ` ${machine.id}`),
      el("p", {}, machine.label),
      el("p", {}, `min to max: ${spread(point)}`),
    ];
    const show = () => {
      const rect = root.getBoundingClientRect();
      showTooltip(lines(), rect.left + Math.max(from, to), rect.top + top);
    };
    root.append(
      svg(
        "g",
        {
          tabindex: 0,
          role: "img",
          "aria-label": `${machine.id}: ${value}, min to max ${spread(point)}`,
          onpointerenter: show,
          onfocus: show,
          onpointerleave: hideCursor,
          onblur: hideCursor,
        },
        svg("rect", { x: 0, y: i * rowHeight, width, height: rowHeight, fill: "transparent" }),
        svg("text", { x: 0, y: top - 6 }, machine.id),
        svg("path", { d: bar, fill: color(machine) }),
        svg("text", { class: "value", x: Math.max(from, to) + 8, y: top + 14 }, value),
      ),
    );
  });
  root.append(svg("path", { class: "axis", d: `M${x(0)} 16V${height - 4}` }));
  box.replaceChildren(title, root);
}

// --- Start ---------------------------------------------------------------------------------

async function main() {
  machines = await loadMachines();
  if (!machines.length) {
    $("message").textContent = "No machine has been registered yet.";
    return;
  }
  $("content").hidden = false;
  drawMachines();
  if (!machines.some((m) => m.runs.length)) {
    $("message").textContent = "No results have been published yet.";
    document.querySelectorAll("#filters, .card").forEach((node) => (node.hidden = true));
    return;
  }
  for (const key of ["range", "case", "metric", "mode", "baseline", "commit"]) {
    $(key).addEventListener("change", (event) => set({ [key]: event.target.value }));
  }
  $("filters").addEventListener("submit", (event) => event.preventDefault());
  addEventListener("hashchange", () => {
    readHash();
    update();
  });
  // the tooltip does not move with the page
  addEventListener("scroll", hideCursor, { passive: true });
  readHash();
  await update();

  let width = $("trend").clientWidth;
  new ResizeObserver(() => {
    if ($("trend").clientWidth === width) return;
    width = $("trend").clientWidth;
    hideCursor();
    drawTrend();
    drawBars();
  }).observe($("trend"));
}

main().catch((error) => {
  console.error(error);
  $("message").hidden = false;
  $("message").textContent = `Could not load the results: ${error.message}`;
});
