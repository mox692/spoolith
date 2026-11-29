#!/usr/bin/env bash
# Runs the benches on a dedicated machine and writes one result file (L3).
#
#   scripts/bench/run.sh --out FILE [--ref REV] [--dir DIR] [--seconds S] [--repeat N]
#                        [--bench NAME [--filter GLOB]] [--force]
#
#   --ref REV      measure this revision instead of the working tree
#   --dir DIR      where the ring files go (default: $BENCH_DIR); must be on the disk to measure
#   --bench NAME   run only `throughput` or `scenarios`, and with --filter only some cases
#   --force        run even if the machine is not fit for it
#
# The machine's settings come from /etc/spoolith-bench/machine.env (or $BENCH_CONFIG). With
# BENCH_CPUS set (e.g. 2-5), the benches run only on those CPUs.
#
# Results of partial or forced runs, or with uncommitted changes, are for local use
# (scripts/bench/l3.py compare); publish.sh rejects them.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() { sed -n '2,16p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 2; }

load_config
ref='' dir=${BENCH_DIR:-} out='' seconds=5 repeat=5 filter='' force=''
benches=(throughput scenarios)
merge_args=()
while (($#)); do
  case $1 in
    --force) force=1; shift; continue ;;
    --ref | --dir | --out | --seconds | --repeat | --bench | --filter) (($# >= 2)) || usage ;;
    *) usage ;;
  esac
  case $1 in
    --ref) ref=$2 ;;
    --dir) dir=$2 ;;
    --out) out=$2 ;;
    --seconds) seconds=$2 ;;
    --repeat) repeat=$2 ;;
    --bench) benches=("$2"); merge_args+=(--unpublishable "only some benches") ;;
    --filter) filter=$2; merge_args+=(--unpublishable "only some cases") ;;
  esac
  shift 2
done
[[ -n $out && -n $dir ]] || usage
[[ -z $filter || ${#benches[@]} == 1 ]] || { echo "--filter needs --bench" >&2; exit 2; }

warn() {
  echo "warning: $1" >&2
  merge_args+=(--warning "$1")
}

unfit() {
  if [[ -n $force ]]; then
    warn "$1"
    merge_args+=(--unpublishable "$1")
  else
    echo "error: $1 (--force runs anyway)" >&2
    exit 1
  fi
}

check_machine() {
  local fs options free governors load
  fs=$(findmnt -no FSTYPE -T "$dir")
  options=$(findmnt -no OPTIONS -T "$dir")
  case $fs in
    ext4 | xfs) ;;
    tmpfs | ramfs | overlay) unfit "the bench directory is on $fs, not on a disk" ;;
    *) warn "the file system is $fs, not ext4 or xfs" ;;
  esac
  [[ ,$options, == *,noatime,* ]] || warn "the file system is not mounted with noatime"
  # the largest ring file is 16 GiB
  free=$(df -Pk "$dir" | awk 'NR == 2 { print $4 }')
  ((free >= 20 * 1024 * 1024)) || unfit "less than 20 GiB free in the bench directory"

  governors=$(cat /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor 2>/dev/null | sort -u | xargs) || true
  [[ $governors == performance ]] || warn "the CPU governor is ${governors:-unknown}, not performance"
  if [[ $(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null) == 0 ||
    $(cat /sys/devices/system/cpu/cpufreq/boost 2>/dev/null) == 1 ]]; then
    warn "turbo boost is on"
  fi
  [[ $(cat /sys/devices/system/cpu/smt/active 2>/dev/null) != 1 ]] || warn "SMT is on"
  read -r load _ </proc/loadavg
  awk -v l="$load" 'BEGIN { exit !(l < 1) }' || warn "the machine is busy (load average at least 1)"
}

drop_caches() {
  sync
  if [[ -w /proc/sys/vm/drop_caches ]]; then
    echo 3 >/proc/sys/vm/drop_caches
  else
    echo 3 | sudo -n /usr/bin/tee /proc/sys/vm/drop_caches >/dev/null
  fi
}

[[ $(uname) == Linux ]] || { echo "error: Linux only" >&2; exit 1; }
[[ -d $dir && -w $dir ]] || { echo "error: $dir is not a writable directory" >&2; exit 1; }
# two runs at the same time would disturb each other
exec 8<"$dir"
flock -n 8 || { echo "error: another run is using $dir" >&2; exit 1; }
check_machine

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
src=$repo
if [[ -n $ref ]]; then
  src=$work/src
  extract_rev "$ref" "$src"
elif [[ -n $(git -C "$repo" status --porcelain) ]]; then
  merge_args+=(--unpublishable "uncommitted changes")
fi
commit=$(git -C "$repo" rev-parse --verify "${ref:-HEAD}^{commit}")
commit_time=$(TZ=UTC git -C "$repo" show -s --date=format-local:%Y-%m-%dT%H:%M:%SZ --format=%cd "$commit")

target=${CARGO_TARGET_DIR:-$repo/target}
bins=()
for bench in "${benches[@]}"; do
  echo "building $bench at ${commit:0:7}" >&2
  bins+=("$(build_bench "$src" "$target" "$bench" --features metrics)")
done

pin=()
[[ -z ${BENCH_CPUS:-} ]] || pin=(taskset -c "$BENCH_CPUS")
args=(--seconds "$seconds" --repeat "$repeat" --dir "$dir" --format json)
[[ -z $filter ]] || args+=(--filter "$filter")
results=()
if ! drop_caches 2>/dev/null; then
  warn "could not drop the page cache"
fi
for i in "${!benches[@]}"; do
  drop_caches 2>/dev/null || true
  # let the CPU cool down after the build or the previous bench
  sleep 5
  results+=("$work/${benches[i]}.json")
  "${pin[@]}" "${bins[i]}" "${args[@]}" --out "${results[i]}" >/dev/null
done

python3 "$bench_scripts/l3.py" merge --out "$out" --commit "$commit" --commit-time "$commit_time" \
  --dir "$dir" "${merge_args[@]}" "${results[@]}"
echo "wrote $out" >&2
