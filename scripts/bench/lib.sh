# Helpers shared by the bench scripts. Source it; it is not a command.
# shellcheck shell=bash

# without this, `set -e` does not apply inside $(...)
shopt -s inherit_errexit

bench_scripts=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$bench_scripts/../.." && pwd)

# Exports the settings of this machine, if it has any.
load_config() {
  local config=${BENCH_CONFIG:-/etc/spoolith-bench/machine.env}
  if [[ -r $config ]]; then
    set -a
    # shellcheck disable=SC1090
    . "$config"
    set +a
  fi
}

# Copies revision $1 to the new directory $2.
extract_rev() {
  local commit
  commit=$(git -C "$repo" rev-parse --verify "$1^{commit}")
  mkdir -p "$2"
  # -m: git archive dates the files at the commit. In a target directory that was last used for
  # a newer build, cargo would take them for unchanged and reuse the binary of another commit.
  git -C "$repo" archive "$commit" | tar -x -m -C "$2"
  # older versions of the benches take no options and write no JSON
  [[ -f $2/benches/common/mod.rs ]] || {
    echo "$1 has no shared bench harness (benches/common); pick a newer revision" >&2
    return 1
  }
}

# Builds bench $3 of the sources in $1 with the target directory $2, and prints the path of the
# binary. Further arguments go to cargo.
build_bench() {
  local src=$1 target=$2 bench=$3
  shift 3
  (cd "$src" && CARGO_TARGET_DIR=$target cargo bench --locked --bench "$bench" --no-run \
    --message-format=json-render-diagnostics "$@") |
    python3 -c '
import json, sys
found = None
for line in sys.stdin:
    m = json.loads(line)
    if m.get("reason") == "compiler-artifact" and m["target"]["name"] == sys.argv[1]:
        found = m.get("executable") or found
print(found) if found else sys.exit("cargo built no " + sys.argv[1])
' "$bench"
}
