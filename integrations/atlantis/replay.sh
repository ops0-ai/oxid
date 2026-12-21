#!/usr/bin/env bash
# Replays what Atlantis does with repos.yaml's oxid workflow, against a real PostgreSQL, without
# Atlantis (design 0007, section 9.3: this replay is the release check; no Atlantis deployment
# is tested). Each "pod" is a fresh checkout of the pull request; the plan file is the only thing
# carried from the plan pod to the apply pod, and every checkout is deleted after its step, as
# after a merge. The steps are read from repos.yaml and run with `sh -c` in Atlantis's
# environment (WORKSPACE, DIR, PLANFILE, SHOWFILE, PULL_NUM, ...).
#
# It checks: plan and apply in different checkouts share state through PostgreSQL; SHOWFILE is
# plan JSON; state survives the checkout; a saved plan made stale by another pull request's
# apply is refused, and a re-plan applies; the final plan has no changes.
#
# Usage: OXID_TEST_PG_URL=postgres://oxid:oxid@127.0.0.1:5433/oxid integrations/atlantis/replay.sh
# Env: OXID_BIN (default <repo>/target/release/oxid). The schema it creates is dropped when psql
#      is on PATH, and named otherwise.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
OXID_BIN=${OXID_BIN:-$REPO/target/release/oxid}
[ -x "$OXID_BIN" ] || { echo "oxid binary not found: $OXID_BIN" >&2; exit 2; }
[ -n "${OXID_TEST_PG_URL:-}" ] || { echo "OXID_TEST_PG_URL is required (a PostgreSQL to replay against)" >&2; exit 2; }

ROOT=$(mktemp -d "${TMPDIR:-/tmp}/oxid-atlantis.XXXXXX")
mkdir -p "$ROOT/bin" "$ROOT/plans"
ln -s "$OXID_BIN" "$ROOT/bin/oxid"
export PATH="$ROOT/bin:$PATH" NO_COLOR=1 TF_IN_AUTOMATION=1
unset OXID_WORKSPACE TF_WORKSPACE
export OXID_DATABASE_URL=$OXID_TEST_PG_URL
OXID_DATABASE_SCHEMA="atlantis_replay_$(date +%s)_$$"
export OXID_DATABASE_SCHEMA
cleanup() {
  if command -v psql > /dev/null; then
    psql -q "$OXID_TEST_PG_URL" -c "DROP SCHEMA IF EXISTS $OXID_DATABASE_SCHEMA CASCADE" || true
  else
    echo "schema left in place (no psql): $OXID_DATABASE_SCHEMA" >&2
  fi
}
trap cleanup EXIT

# The workflow's steps, as "stage<TAB>run<TAB>command" or "stage<TAB>env<TAB>name<TAB>command".
STEPS=$(python3 -I - "$HERE/repos.yaml" <<'EOF'
import re, sys
stage, steps = None, {"plan": [], "apply": []}
for line in open(sys.argv[1]):
    line = line.rstrip("\n")
    m = re.match(r"^ {4}(plan|apply):\s*$", line)
    if m:
        stage = m.group(1); continue
    if stage is None or re.match(r"^\s*(#|$)", line):
        continue
    m = re.match(r"^\s*- run:\s*(.+)$", line)
    if m:
        steps[stage].append(["run", m.group(1)]); continue
    if re.match(r"^\s*- env:\s*$", line):
        steps[stage].append(["env", "", ""]); continue
    m = re.match(r"^\s*(name|command):\s*(.+)$", line)
    if m and steps[stage] and steps[stage][-1][0] == "env":
        v = m.group(2)
        if len(v) > 1 and v[0] == v[-1] and v[0] in "'\"":
            v = v[1:-1]
        steps[stage][-1][1 if m.group(1) == "name" else 2] = v
assert steps["plan"] and steps["apply"], "repos.yaml: no plan or apply steps found"
for st, items in steps.items():
    for s in items:
        print("\t".join([st] + s))
EOF
)

# checkout <pull> <greeting>: a fresh checkout of the pull request's head, as each pod clones.
checkout() {
  local d="$ROOT/pr$1-$RANDOM"
  mkdir -p "$d"
  cat > "$d/main.tf" <<HCL
variable "greeting" {
  default = "$2"
}

resource "terraform_data" "app" {
  input = var.greeting
}

output "greeting" {
  value = terraform_data.app.output
}
HCL
  echo "$d"
}

# stage <plan|apply> <checkout> <pull>: the workflow's steps for one stage; its exit status.
stage() {
  local st=$1 dir=$2 pull=$3 kind a b v
  (
    cd "$dir"
    export WORKSPACE=default DIR=. REPO_REL_DIR=. PROJECT_NAME="" PULL_NUM=$pull
    export PLANFILE="$ROOT/plans/pr$pull-default.tfplan" SHOWFILE="$ROOT/plans/pr$pull-default.json"
    export HEAD_REPO_OWNER=ops0-ai HEAD_REPO_NAME=infra BASE_REPO_OWNER=ops0-ai BASE_REPO_NAME=infra
    export HEAD_BRANCH_NAME="pr-$pull" BASE_BRANCH_NAME=main USER_NAME=replay
    while IFS=$'\t' read -r s kind a b; do
      [ "$s" = "$st" ] || continue
      if [ "$kind" = env ]; then
        v=$(sh -c "$b" < /dev/null) || exit $?  # a failing env step fails the stage, as in Atlantis
        export "$a=$v"
      else
        echo "  \$ $a" >&2
        sh -c "$a" < /dev/null || exit $?
      fi
    done <<< "$STEPS"
  )
}

pass=0
check() { echo "ok   $1"; pass=$((pass + 1)); }
fail() { echo "FAIL $1" >&2; exit 1; }

# atlantis plan, then atlantis apply from another pod: only the plan file moves between them.
plan_pod() { local d; d=$(checkout "$1" "$2"); stage plan "$d" "$1" > "$ROOT/pr$1.plan.log" 2>&1; local s=$?; rm -rf "$d"; return $s; }
apply_pod() { local d; d=$(checkout "$1" "$2"); stage apply "$d" "$1" > "$ROOT/pr$1.apply.log" 2>&1; local s=$?; rm -rf "$d"; return $s; }

plan_pod 1 hello || fail "pull 1: plan (log: $ROOT/pr1.plan.log)"
python3 -I -c 'import json,sys; v=json.load(open(sys.argv[1])); a=[c["change"]["actions"] for c in v["resource_changes"]]; assert a==[["create"]], a' \
  "$ROOT/plans/pr1-default.json" || fail "pull 1: SHOWFILE is not a plan JSON creating terraform_data.app"
check "pull 1: plan in one checkout, SHOWFILE is the plan JSON"
apply_pod 1 hello || fail "pull 1: apply in a fresh checkout (log: $ROOT/pr1.apply.log)"
check "pull 1: apply of the saved plan in another checkout"

# Two pull requests plan against the same state; the first to apply makes the other's plan stale.
plan_pod 2 hi || fail "pull 2: plan"
plan_pod 3 hey || fail "pull 3: plan"
grep -q '"update"' "$ROOT/plans/pr2-default.json" || fail "pull 2: no update planned (state lost after the checkout?)"
check "pull 2: state survived pull 1's deleted checkout (an update, not a create)"
apply_pod 2 hi || fail "pull 2: apply"
check "pull 2: apply"
if apply_pod 3 hey; then fail "pull 3: a plan made stale by pull 2's apply was applied"; fi
grep -q 'changed in state after this plan was made' "$ROOT/pr3.apply.log" ||
  fail "pull 3: apply failed, but not as a stale plan (log: $ROOT/pr3.apply.log)"
check "pull 3: the plan made stale by pull 2's apply is refused"
plan_pod 3 hey || fail "pull 3: re-plan"
apply_pod 3 hey || fail "pull 3: apply after re-plan"
check "pull 3: re-plan and apply"

d=$(checkout 4 hey)
(cd "$d" && oxid plan -input=false -detailed-exitcode > "$ROOT/final.log" 2>&1) ||
  fail "final plan has changes or failed (exit $?; log: $ROOT/final.log)"
rm -rf "$d"
check "main after all merges: no changes"
echo "atlantis replay: $pass checks passed (logs: $ROOT)"
