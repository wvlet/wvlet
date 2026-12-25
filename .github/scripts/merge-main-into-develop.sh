#!/usr/bin/env bash
# Merges main into develop when main has commits that develop lacks, so that main can fast-forward
# to develop again. The merge commit gets develop's required check on a temporary branch first, and
# then the same commit is pushed. See "develop and main" in design/testing.md.
#
# Needs git push access as `origin`, with a token whose pushes start workflows (GITHUB_TOKEN's
# don't), and GH_TOKEN with checks: read.
set -euo pipefail

BRANCH="merge-main/${GITHUB_RUN_ID:?}"
CHECK_INTERVAL="${CHECK_INTERVAL:-10}"
# Ends before the job's timeout and the app token's one hour, so that fail can still report
DEADLINE_SECONDS="${DEADLINE_SECONDS:-3000}"
trap 'git push -q origin --delete "$BRANCH" 2>/dev/null || true' EXIT

fail() {
  echo "::error::$1 Merge main into develop by hand: see design/testing.md#develop-and-main"
  exit 1
}

# Prints the conclusion of the "Develop check" run of a commit, or nothing while it isn't done
conclusion() {
  gh api "repos/${GITHUB_REPOSITORY:?}/commits/$1/check-runs?check_name=Develop%20check" \
    --jq '[.check_runs[] | select(.status == "completed")][0].conclusion // ""'
}

while true; do
  git fetch -q origin main develop
  if git merge-base --is-ancestor origin/main origin/develop; then
    echo "develop has every commit of main"
    exit 0
  fi

  git checkout -q --detach origin/develop
  git merge -q --no-ff origin/main \
    -m "internal: Merge main into develop, so that main can fast-forward again" ||
    fail "main and develop conflict."
  sha=$(git rev-parse HEAD)

  # Start the branch at develop, so that the push of the merge adds only main's changes: GitHub
  # refuses an app's push that changes workflow files
  git push -q --force origin "origin/develop:refs/heads/$BRANCH" ||
    fail "GitHub refused the push of $BRANCH."
  # This push starts develop.yml
  git push -q origin "HEAD:refs/heads/$BRANCH" || fail "GitHub refused the push of the merge."

  result=""
  while [ -z "$result" ] && [ "$SECONDS" -lt "$DEADLINE_SECONDS" ]; do
    sleep "$CHECK_INTERVAL"
    result=$(conclusion "$sha" || true)
  done
  [ "$result" = "success" ] || fail "Develop check of $sha: ${result:-timed out}."

  if git push origin "$sha:refs/heads/develop"; then
    exit 0
  fi
  git fetch -q origin develop
  [ "$(git rev-parse origin/develop)" != "$(git rev-parse "$sha^1")" ] ||
    fail "GitHub refused the push to develop."
  echo "develop moved during the check, so merge again"
done
