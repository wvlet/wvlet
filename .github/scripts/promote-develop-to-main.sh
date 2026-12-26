#!/usr/bin/env bash
# Fast-forwards main to the newest develop commit that passed full CI, through a pull request whose
# head is that commit. See "develop and main" in design/testing.md.
#
# GH_TOKEN is GITHUB_TOKEN with contents: write, pull-requests: write, and actions: read. It owns
# the pull request, so that opening it starts no second CI run. MAIN_TOKEN pushes main, and must be
# a token whose pushes start workflows (GITHUB_TOKEN's don't). DRY_RUN=true changes nothing and
# needs no MAIN_TOKEN.
set -euo pipefail

BRANCH="promote-main"
REPO="${GITHUB_REPOSITORY:?}"
DRY_RUN="${DRY_RUN:-false}"
MERGED_ATTEMPTS="${MERGED_ATTEMPTS:-24}"
CHECK_INTERVAL="${CHECK_INTERVAL:-5}"

# Without a review rule, reviewDecision can be empty although someone requested changes
REVIEW='if any(.latestReviews[]; .state == "CHANGES_REQUESTED") then "CHANGES_REQUESTED" else .reviewDecision // "" end'

summary() {
  echo "$1"
  echo "$1" >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
}

# Ends a run that has nothing to promote now, and needs nobody
skip() {
  summary "Not promoted: $1"
  exit 0
}

fail() {
  echo "::error::$1 See design/testing.md#develop-and-main"
  summary "Failed: $1"
  exit 1
}

# push_with <token> <git push arguments>
push_with() {
  # shellcheck disable=SC2016 # git's shell expands PUSH_TOKEN, so the token is in no argument
  PUSH_TOKEN="$1" git -c credential.helper= \
    -c credential.helper='!f() { echo username=x-access-token; echo "password=$PUSH_TOKEN"; }; f' \
    push -q "${@:2}"
}

git fetch -q origin main develop
main=$(git rev-parse origin/main)

if ! git merge-base --is-ancestor "$main" origin/develop; then
  active=$(gh run list --repo "$REPO" --workflow merge-main.yml --limit 20 --json status \
    --jq 'map(select(.status != "completed")) | length')
  [ "$active" = 0 ] || skip "main has commits that develop lacks, and merge-main.yml is merging them."
  fail "main has commits that develop lacks, and no merge-main.yml run is merging them. Merge main into develop by hand."
fi

# Only push runs of test.yml on develop: a dispatched run or another workflow doesn't count
run=$(gh run list --repo "$REPO" --workflow test.yml --branch develop --event push \
  --status success --limit 1 --json headSha,url --jq '.[0] // empty | "\(.headSha) \(.url)"')
[ -n "$run" ] || skip "no CI run on develop has passed."
read -r sha run_url <<< "$run"

git merge-base --is-ancestor "$sha" origin/develop ||
  fail "$sha passed CI on develop but isn't in its history."
if git merge-base --is-ancestor "$sha" "$main"; then
  skip "main ($main) already has $sha, the newest develop commit that passed CI."
fi
git merge-base --is-ancestor "$main" "$sha" ||
  skip "no develop commit that includes main ($main) has passed CI yet. The newest that passed is $sha."

count=$(git rev-list --count "$main..$sha")
summary "Promoting $sha ($count commits), which passed $run_url"

pr=$(gh pr list --repo "$REPO" --head "$BRANCH" --base main --state open \
  --json number,isDraft,reviewDecision,latestReviews,isCrossRepository \
  --jq "map(select(.isCrossRepository | not))[0] // empty | \"\(.number) \(.isDraft) \($REVIEW)\"")
read -r number draft review <<< "$pr"

if [ "$DRY_RUN" = "true" ]; then
  summary "Dry run: ${number:+pull request #$number is open (draft: $draft, review: ${review:-none}). }nothing was changed."
  exit 0
fi

# A review rule or a person can hold the pull request
held() {
  [ "$draft" = "true" ] || { [ -n "$review" ] && [ "$review" != "APPROVED" ]; }
}
if [ -n "$number" ] && held; then
  skip "pull request #$number is held (draft: $draft, review: ${review:-none})."
fi

# Without an open pull request, a leftover branch goes first: GitHub is known to let a token without
# the Workflows permission create a branch with changed workflow files, but not to let it update one
if [ -z "$number" ]; then
  push_with "${GH_TOKEN:?}" origin --delete "$BRANCH" 2> /dev/null || true
fi
push_with "${GH_TOKEN:?}" --force origin "$sha:refs/heads/$BRANCH" ||
  fail "GitHub refused the push of $BRANCH. Close its pull request and delete the branch, so that the next run creates both again."

title="internal: Promote develop to main"
body="Moves \`main\` to ${sha}, the newest \`develop\` commit that passed full CI: ${run_url}

\`promote-main.yml\` opened this and merges it by fast-forwarding \`main\` to that same commit. **Don't merge it with the button**: a squash or a rebase gives \`main\` commits that \`develop\` lacks. If it stays open, the next run reuses it; see [develop and main](https://github.com/${REPO}/blob/develop/design/testing.md#develop-and-main)."
if [ -n "$number" ]; then
  gh api --method PATCH "repos/$REPO/pulls/$number" -f body="$body" --silent
else
  url=$(gh pr create --repo "$REPO" --head "$BRANCH" --base main --title "$title" --body "$body")
  number="${url##*/}"
fi
review=$(gh pr view "$number" --repo "$REPO" --json reviewDecision --jq '.reviewDecision // ""')
if held; then
  skip "pull request #$number waits for a review ($review)."
fi

# Not forced, so git refuses it if main got other commits meanwhile, and GitHub refuses it unless
# main's required checks passed on this commit
if ! push_with "${MAIN_TOKEN:?}" origin "$sha:refs/heads/main"; then
  git fetch -q origin main
  [ "$(git rev-parse origin/main)" = "$main" ] ||
    skip "main moved during the run. The next run reuses pull request #$number."
  hint=""
  if ! git diff --quiet "$main" "$sha" -- .github/workflows; then
    hint=" It changes workflow files, for which the app may need the Workflows permission."
  fi
  fail "GitHub refused to move main to $sha.$hint Push it by hand; pull request #$number then closes as merged."
fi
summary "main is now at $sha"

# GitHub marks the pull request as merged after the push. Deleting its branch before would close it
# as unmerged
state=""
for ((i = 0; i < MERGED_ATTEMPTS; i++)); do
  state=$(gh pr view "$number" --repo "$REPO" --json state --jq .state || true)
  [ "$state" != "MERGED" ] || break
  sleep "$CHECK_INTERVAL"
done
[ "$state" = "MERGED" ] ||
  fail "main moved to $sha, but pull request #$number is ${state:-unknown}, not merged."
summary "Merged pull request #$number"
# The repository may have deleted it already
push_with "$GH_TOKEN" origin --delete "$BRANCH" 2> /dev/null || true
