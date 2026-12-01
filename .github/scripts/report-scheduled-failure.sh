#!/usr/bin/env bash
# Reports a scheduled workflow run in which a job didn't succeed: comments on the open issue that an
# earlier failure of the workflow created, or opens one. Close the issue once it is fixed, and the
# next failure opens a new one. See design/testing.md.
#
# Needs a GH_TOKEN with issues: write. WORKFLOW, RESULTS (toJSON(needs)), REPO, SHA, and RUN_URL
# describe the run.
set -euo pipefail

title="${WORKFLOW} failed on main"
jobs=$(jq -r 'to_entries[] | select(.value.result != "success") | "- \(.key): \(.value.result)"' <<< "$RESULTS")
if [ -z "$jobs" ]; then
  echo "Every job succeeded"
  exit 0
fi
body="The scheduled run of ${SHA} failed: ${RUN_URL}

${jobs}"

# Listed rather than searched, since the search index lags. Only issues of the workflow's own token
issue=$(gh issue list --repo "$REPO" --app github-actions --state open --limit 200 --json number,title |
  jq -r --arg title "$title" 'map(select(.title == $title)) | map(.number) | min // empty')
if [ -n "$issue" ]; then
  gh issue comment "$issue" --repo "$REPO" --body "$body"
else
  gh issue create --repo "$REPO" --title "$title" --label bug --body "$body"
fi
