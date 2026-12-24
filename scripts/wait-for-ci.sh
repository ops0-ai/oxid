#!/usr/bin/env bash
# The release gate: waits for a green run of ci.yml on the tagged commit, or on a commit with the
# same tree (the pull request that was squash-merged as it), with every required job
# successful. Fails when there is none, or when the matching runs finish without one.
#
# Usage: scripts/wait-for-ci.sh <commit sha> "<job name>" ...
# Env: GH_TOKEN (actions: read), GITHUB_REPOSITORY, WAIT_MINUTES (default 120),
#      APPEAR_MINUTES (how long to wait for a matching run to exist, default 15).
set -euo pipefail

sha=$1
shift
required=("$@")
repo=${GITHUB_REPOSITORY:?}
tree=$(git rev-parse "${sha}^{tree}")
start=$(date +%s)
deadline=$((start + ${WAIT_MINUTES:-120} * 60))
appear_by=$((start + ${APPEAR_MINUTES:-15} * 60))
echo "Looking for a green CI run of ${sha} (tree ${tree}) with jobs: ${required[*]}"

# jobs_ok RUN_ID: every required job of the run's latest attempt succeeded.
jobs_ok() {
  local jobs name missing=0
  jobs=$(gh api "repos/${repo}/actions/runs/$1/jobs?per_page=100" --jq '.jobs[] | "\(.conclusion)\t\(.name)"') || {
    echo "  run $1: could not list its jobs (will retry)"
    return 1
  }
  for name in "${required[@]}"; do
    if ! printf '%s\n' "$jobs" | grep -qxF "success	${name}"; then
      echo "  run $1: job '${name}' did not succeed"
      missing=1
    fi
  done
  return "$missing"
}

while :; do
  # Runs on this commit, plus recent runs whose head commit has the same tree. A failed API
  # call is retried on the next round, not fatal.
  if ! runs=$( {
    gh api "repos/${repo}/actions/workflows/ci.yml/runs?head_sha=${sha}&per_page=100" --jq '.workflow_runs[]'
    gh api "repos/${repo}/actions/workflows/ci.yml/runs?per_page=100" \
      --jq ".workflow_runs[] | select(.head_commit.tree_id == \"${tree}\")"
  } | jq -s -c 'unique_by(.id) | map({id, status, conclusion, event, head_sha})'); then
    echo "GitHub API call failed; retrying"
    runs='[]'
  fi
  echo "$(date -u +%H:%M:%S) matching runs: $(jq -c 'map("\(.id) \(.event) \(.status)/\(.conclusion // "-")")' <<< "$runs")"

  for id in $(jq -r '.[] | select(.status == "completed" and .conclusion == "success") | .id' <<< "$runs"); do
    if jobs_ok "$id"; then
      echo "CI run ${id} passed every required job: https://github.com/${repo}/actions/runs/${id}"
      exit 0
    fi
  done

  pending=$(jq '[.[] | select(.status != "completed")] | length' <<< "$runs")
  total=$(jq 'length' <<< "$runs")
  now=$(date +%s)
  if [ "$total" = 0 ] && [ "$now" -ge "$appear_by" ]; then
    echo "::error::No CI run exists for ${sha} or its tree: push the commit through a pull request or main first"
    exit 1
  fi
  # Only after the push run of the tag commit has had time to appear: an older failed run on
  # the same tree must not end the wait early.
  if [ "$total" != 0 ] && [ "$pending" = 0 ] && [ "$now" -ge "$appear_by" ]; then
    echo "::error::CI finished for ${sha} without a green run of every required job"
    exit 1
  fi
  if [ "$now" -ge "$deadline" ]; then
    echo "::error::Timed out waiting for CI on ${sha}"
    exit 1
  fi
  sleep 60
done
