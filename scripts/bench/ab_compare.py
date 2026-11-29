#!/usr/bin/env python3
"""Compares the A/B runs written by scripts/bench/ab.sh and prints a Markdown report.

    scripts/bench/ab_compare.py DIR

DIR has base-<round>.json and head-<round>.json, each the JSON of one run of the bench. For each
case, the report shows the median over the rounds for base and head and their ratio. A ratio
within RANGE of 1 is reported as no change: shared CI runners are too noisy to tell smaller
differences apart.
"""

import glob
import json
import os
import statistics
import sys

# (key, label, True if larger is better)
HEADLINE = [
    ("appends_per_sec", "appends/s", True),
    ("ring_cpu_ns_per_append", "ring cpu ns/append", False),
]
DETAILS = [
    ("allocs_per_append", "allocs/append", False),
    ("rss_mib", "rss MiB", False),
]
RANGE = 0.05
MARKER = "<!-- spoolith-ab -->"


def load(dir, side):
    runs = []
    for path in sorted(glob.glob(os.path.join(dir, f"{side}-*.json"))):
        with open(path) as f:
            doc = json.load(f)
        runs.append({c["name"]: c["metrics"] for c in doc["cases"]})
    return runs


def values(runs, case, key):
    return [r[case][key]["median"] for r in runs if case in r and key in r[case]]


def fmt(v):
    if abs(v) >= 100:
        return f"{v:,.0f}"
    return f"{v:.3g}"


def verdict(ratio, larger_is_better):
    if ratio is None:
        return ""
    if abs(ratio - 1) <= RANGE:
        return "no change"
    better = (ratio > 1) == larger_is_better
    return "**better**" if better else "**worse**"


def rows(base, head, cases, metrics):
    out = []
    for case in cases:
        for key, label, larger in metrics:
            b, h = values(base, case, key), values(head, case, key)
            if not b or not h:
                continue
            mb, mh = statistics.median(b), statistics.median(h)
            ratio = mh / mb if mb else None
            out.append((case, label, b, h, mb, mh, ratio, verdict(ratio, larger)))
    return out


def table(rows, per_round):
    head = "| case | metric | base | head | head / base | |\n|---|---|---:|---:|---:|---|\n"
    if per_round:
        head = "| case | metric | base (each round) | head (each round) |\n|---|---|---|---|\n"
    lines = [head]
    for case, label, b, h, mb, mh, ratio, v in rows:
        if per_round:
            lines.append(f"| `{case}` | {label} | {' '.join(map(fmt, b))} | {' '.join(map(fmt, h))} |\n")
        else:
            r = f"{ratio:.3f}" if ratio is not None else "-"
            lines.append(f"| `{case}` | {label} | {fmt(mb)} | {fmt(mh)} | {r} | {v} |\n")
    return "".join(lines)


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    base, head = load(sys.argv[1], "base"), load(sys.argv[1], "head")
    if not base or not head:
        sys.exit(f"no base-*.json / head-*.json in {sys.argv[1]}")
    cases = list(dict.fromkeys(c for r in base + head for c in r))
    headline = rows(base, head, cases, HEADLINE)
    details = rows(base, head, cases, DETAILS)
    worse = sum(1 for r in headline if r[7] == "**worse**")
    print(MARKER)
    print("### Throughput A/B (L2)\n")
    print(
        f"Median of {len(base)} base and {len(head)} head runs, alternated on the same runner "
        f"(`sync = none`, tmpfs). Within ±{RANGE:.0%} counts as no change. "
        "Informational only: shared runners are noisy.\n"
    )
    print(f"{worse} of {len(headline)} headline numbers are worse.\n" if worse else "Nothing is worse.\n")
    print(table(headline, False))
    print("<details><summary>Allocations and memory</summary>\n")
    print(table(details, False))
    print("</details>\n")
    print("<details><summary>Every round</summary>\n")
    print(table(headline + details, True))
    print("</details>")


if __name__ == "__main__":
    main()
