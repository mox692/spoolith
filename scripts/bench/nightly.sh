#!/usr/bin/env bash
# Measures the latest master, unless that was done before, and publishes the result (L3).
# Started by the systemd timer (scripts/bench/systemd); takes no arguments.
#
# Results wait in STATE/outbox until they are published, so one measured without network is
# published by a later run. Results that can never be published end up in STATE/rejected. STATE
# is $BENCH_STATE_DIR, systemd's state directory, or ~/.local/state/spoolith-bench.
#
# This runs the scripts of the checkout it is in, which it does not update.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# systemd does not read the shell profile
export PATH="$HOME/.cargo/bin:$PATH"
load_config
: "${BENCH_MACHINE_ID:?}" "${BENCH_PUSH_URL:?}" "${BENCH_DIR:?}"
state=${BENCH_STATE_DIR:-${STATE_DIRECTORY:-$HOME/.local/state/spoolith-bench}}
mkdir -p "$state/outbox" "$state/rejected"
exec 9>"$state/lock"
flock -n 9 || { echo "already running" >&2; exit 0; }

sha=unknown
fail() {
  echo "error: $1 failed" >&2
  "$bench_scripts/publish.sh" --failed "$1" "$sha" || true
  exit 1
}

# Publishes the waiting results, oldest first. Sets `publish_error` to 1 if some have to wait,
# and to 3 if some were rejected.
publish_error=0
publish_outbox() {
  publish_error=0
  local result status
  for result in "$state"/outbox/*.json; do
    [[ -e $result ]] || continue
    status=0
    "$bench_scripts/publish.sh" "$result" || status=$?
    case $status in
      0) rm "$result" ;;
      3) mv "$result" "$state/rejected/"; publish_error=3 ;;
      *) publish_error=1; return ;;
    esac
  done
}

git -C "$repo" fetch --quiet origin master || fail fetch
sha=$(git -C "$repo" rev-parse FETCH_HEAD)

# per machine id, so that a newly registered id measures the current commit again
measured=$state/measured-$BENCH_MACHINE_ID
if [[ $(cat "$measured" 2>/dev/null) == "$sha" ]]; then
  echo "${sha:0:7} was already measured" >&2
else
  # shorter than the timeout of the systemd service, so that a hang is reported
  rm -f "$state/result.tmp"
  timeout --kill-after=1m 150m "$bench_scripts/run.sh" --ref "$sha" --out "$state/result.tmp" || fail run
  mv "$state/result.tmp" "$state/outbox/$(date -u +%Y%m%dT%H%M%SZ)-${sha:0:7}.json"
  echo "$sha" >"$measured"
fi

publish_outbox
case $publish_error in
  0) ;;
  3) fail publish ;;
  *) echo "error: some results could not be published yet" >&2; exit 1 ;;
esac
