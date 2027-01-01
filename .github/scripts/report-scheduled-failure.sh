#!/usr/bin/env bash
# Reports a scheduled workflow run in which a job didn't succeed: comments on the open issue that an
# earlier failure of the workflow created, or opens one. Close the issue once it is fixed, and the
# next failure opens a new one. See design/testing.md.
#
# Needs a GH_TOKEN with issues: write, and RESULTS (toJSON(needs)). The runner's GITHUB_ variables
# describe the run.
set -euo pipefail

repo="$GITHUB_REPOSITORY"
title="${GITHUB_WORKFLOW} failed on main"
jobs=$(jq -r 'to_entries[] | select(.value.result != "success") | "- \(.key): \(.value.result)"' <<< "$RESULTS")
if [ -z "$jobs" ]; then
  echo "Every job succeeded"
  exit 0
fi
body="The scheduled run of ${GITHUB_SHA} failed: ${GITHUB_SERVER_URL}/${repo}/actions/runs/${GITHUB_RUN_ID}

${jobs}"

# Only issues of the workflow's own token. Not `gh issue list --app github-actions`, which doesn't
# find them, nor a search, whose index lags
issue=$(gh api --method GET --paginate "repos/${repo}/issues" \
  -f creator='github-actions[bot]' -f state=open -F per_page=100 |
  jq -rs --arg title "$title" \
    'add | map(select(.title == $title and (has("pull_request") | not)) | .number) | min // empty')
if [ -n "$issue" ]; then
  gh issue comment "$issue" --repo "$repo" --body "$body"
else
  gh issue create --repo "$repo" --title "$title" --label bug --body "$body"
fi
