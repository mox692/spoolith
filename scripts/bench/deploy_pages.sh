#!/usr/bin/env bash
# Copies the benchmark page (scripts/bench/pages) to the gh-pages branch of `origin`, next to the
# results. Used by the CI; takes no arguments.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

work=$(mktemp -d)
pages=$work/pages
cleanup() {
  git -C "$repo" worktree remove --force "$pages" 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

# the bench machines push to the branch too; if one was faster, start over from the new state
for attempt in 1 2 3; do
  ((attempt == 1)) || sleep $((attempt * 5))
  git -C "$repo" worktree remove --force "$pages" 2>/dev/null || true
  git -C "$repo" fetch --quiet --depth 1 origin gh-pages || continue
  git -C "$repo" worktree add --quiet --detach "$pages" FETCH_HEAD
  cp "$bench_scripts"/pages/* "$pages/"
  git -C "$pages" add --all
  if git -C "$pages" diff --cached --quiet; then
    echo "the page is up to date" >&2
    exit 0
  fi
  git -C "$pages" -c user.name=spoolith-bench -c user.email=bench@spoolith.invalid \
    commit --quiet -m "chore(pages): update the benchmark page"
  if git -C "$pages" push --quiet origin HEAD:gh-pages; then
    echo "updated the page" >&2
    exit 0
  fi
done
echo "error: could not update the page" >&2
exit 1
