#!/usr/bin/env bash
# Publishes to the gh-pages branch, for this machine (L3).
#
#   scripts/bench/publish.sh --register             add this machine, or update its label
#   scripts/bench/publish.sh RESULT                 add a result written by run.sh
#   scripts/bench/publish.sh --failed STAGE COMMIT  note that a run failed
#
# Needs BENCH_MACHINE_ID and BENCH_PUSH_URL, and BENCH_DIR to register, normally from
# /etc/spoolith-bench/machine.env (or $BENCH_CONFIG).
#
# Exits with 3 if the result can never be published (see l3.py), and with another error if it
# may work later, for example when there is no network.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() { sed -n '2,12p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 2; }

load_config
: "${BENCH_MACHINE_ID:?}" "${BENCH_PUSH_URL:?}"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
pages=$work/pages

case "${1:-}:$#" in
  --register:1) edit=(register "$pages" "${BENCH_DIR:?}") message="register" ;;
  --failed:3) edit=(fail "$pages" "$2" "$3") message="failed at ${3:0:7}" ;;
  -*) usage ;;
  *:1) edit=(record "$pages" "$1") message="results" ;;
  *) usage ;;
esac

# never wait for a password or a host key confirmation
export GIT_TERMINAL_PROMPT=0
export GIT_SSH_COMMAND="${GIT_SSH_COMMAND:-ssh} -o BatchMode=yes"

# Other machines and the CI push to the branch too. If one of them was faster, start over from
# the new state instead of rebasing: machines.json is shared, so a rebase could conflict.
for attempt in 1 2 3; do
  ((attempt == 1)) || sleep $((attempt * 5))
  rm -rf "$pages"
  git clone --quiet --depth 1 --single-branch --branch gh-pages "$BENCH_PUSH_URL" "$pages" || continue
  python3 "$bench_scripts/l3.py" "${edit[@]}" || exit $?
  git -C "$pages" add machines machines.json
  if git -C "$pages" diff --cached --quiet; then
    echo "nothing to publish" >&2
    exit 0
  fi
  # git's default author would publish the user and host name
  git -C "$pages" -c user.name=spoolith-bench -c user.email=bench@spoolith.invalid \
    -c commit.gpgsign=false commit --quiet -m "bench($BENCH_MACHINE_ID): $message"
  if git -C "$pages" push --quiet origin HEAD:gh-pages; then
    echo "published: $message" >&2
    exit 0
  fi
done
echo "error: could not publish" >&2
exit 1
