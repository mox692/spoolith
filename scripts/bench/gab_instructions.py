#!/usr/bin/env python3
"""Converts the gungraun JSON output of `benches/instructions` to github-action-benchmark input.

    cargo bench --bench instructions -- --output-format=json \\
        | scripts/bench/gab_instructions.py gab.json [summary.md]

stdin has one JSON object per benchmark. gab.json gets one `customSmallerIsBetter` entry per
benchmark: the instruction count over all threads, with the estimated cycles as extra
information. summary.md, if given, gets the same numbers as a Markdown table (for
$GITHUB_STEP_SUMMARY).
"""

import json
import sys


def main():
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__)
    entries = []
    for line in sys.stdin:
        if not line.strip():
            continue
        bench = json.loads(line)
        # a library benchmark has a single Callgrind profile; `total` sums all threads
        total = bench["profiles"][0]["data"]["total"]["metrics"]
        instructions = total["Ir"]["values"]["new"]
        cycles = total["EstimatedCycles"]["values"]["new"]
        entries.append({
            "name": f'{bench["group"]}/{bench["function_name"]}/{bench["id"]}',
            "unit": "instructions",
            "value": instructions,
            "extra": f"estimated cycles: {cycles}",
        })
    if not entries:
        sys.exit("no benchmark results on stdin")
    with open(sys.argv[1], "w") as f:
        json.dump(entries, f, indent=1)
    if len(sys.argv) == 3:
        with open(sys.argv[2], "a") as f:
            f.write("### Instruction counts\n\n| benchmark | instructions | |\n|---|---:|---|\n")
            for e in entries:
                f.write(f'| `{e["name"]}` | {e["value"]:,} | {e["extra"]} |\n')
    print(f"{len(entries)} benchmarks")


if __name__ == "__main__":
    main()
