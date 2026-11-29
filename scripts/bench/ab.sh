#!/usr/bin/env bash
# A/B comparison of the throughput bench between two versions on the same machine (L2).
#
#   scripts/bench/ab.sh BASE [HEAD] [--rounds N] [--seconds S] [--dir DIR] [--filter GLOB] [--out DIR]
#
# BASE and HEAD are git revisions; HEAD defaults to `.`, the working tree as it is (including
# uncommitted changes). Both are built, then run alternately for N rounds in ABBA order (A B,
# B A, ...), so that a machine getting slower or faster over time affects both equally. Each run
# writes the bench's JSON to OUT/{base,head}-<round>.json; compare them with
# scripts/bench/ab_compare.py OUT.
#
# The defaults keep I/O out of the comparison: only the `sync = none` cases, on tmpfs. Linux only,
# like the benches.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() { sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }

rounds=5 seconds=1 dir=/dev/shm filter='throughput/*/*/none/*' out=target/bench/ab
positional=()
while (($#)); do
  case $1 in
    --rounds) rounds=$2; shift 2 ;;
    --seconds) seconds=$2; shift 2 ;;
    --dir) dir=$2; shift 2 ;;
    --filter) filter=$2; shift 2 ;;
    --out) out=$2; shift 2 ;;
    -h | --help) usage ;;
    -*) echo "unknown option $1" >&2; usage ;;
    *) positional+=("$1"); shift ;;
  esac
done
((${#positional[@]} >= 1 && ${#positional[@]} <= 2)) || usage
base=${positional[0]} head=${positional[1]:-.}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Copies revision $1 to directory $2, or uses the working tree for `.`.
checkout() {
  if [[ $1 == . ]]; then
    echo "$repo"
  else
    extract_rev "$1" "$2"
    echo "$2"
  fi
}

echo "base: $base, head: $head; $rounds rounds of ${seconds}s per case, filter $filter, dir $dir" >&2
base_src=$(checkout "$base" "$work/base")
head_src=$(checkout "$head" "$work/head")
# separate target directories, so building one does not invalidate the other
base_bin=$(build_bench "$base_src" "$work/target-base" throughput)
head_bin=$(build_bench "$head_src" "${CARGO_TARGET_DIR:-$repo/target}" throughput)
[[ -n $base_bin && -n $head_bin ]] || { echo "could not build both versions" >&2; exit 1; }

mkdir -p "$out"
rm -f "$out"/base-*.json "$out"/head-*.json
for ((r = 1; r <= rounds; r++)); do
  if ((r % 2)); then order=(base head); else order=(head base); fi
  for side in "${order[@]}"; do
    bin=$base_bin
    [[ $side == head ]] && bin=$head_bin
    echo "[round $r/$rounds] $side" >&2
    "$bin" --seconds "$seconds" --repeat 1 --dir "$dir" --filter "$filter" \
      --format json --out "$out/$side-$r.json" >/dev/null
    # a version older than the shared harness takes the options but writes no JSON
    [[ -s $out/$side-$r.json ]] || {
      echo "$side wrote no results: is it older than the bench harness (--out)?" >&2
      exit 1
    }
  done
done
echo "results in $out" >&2
