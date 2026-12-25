#!/usr/bin/env bash
# Replays what Atlantis does with repos.yaml's oxid workflow, against a real PostgreSQL, without
# Atlantis (design 0007, section 9.3: this replay is the release check; no Atlantis deployment
# is tested). As in Atlantis, each pull request has its own checkout, kept from plan to apply
# with PLANFILE inside it, and deleted after merge. The steps are read from repos.yaml and run
# with `sh -c` in Atlantis's environment (WORKSPACE, DIR, PLANFILE, SHOWFILE, PULL_NUM, ...).
#
# It checks: SHOWFILE is plan JSON; state survives a merged pull request's deleted checkout; a
# saved plan made stale by another pull request's apply is refused, and a re-plan applies; a pull
# request needing a provider the repository's lock file lacks fails at init; the final plan has no
# changes. Not covered: plan and apply in different pods (different checkouts).
#
# Usage: OXID_TEST_PG_URL=postgres://user:pass@127.0.0.1:5432/db integrations/atlantis/replay.sh
# Env: OXID_BIN (default <repo>/target/release/oxid). The schema it creates is dropped when psql
#      is on PATH, and named otherwise.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
OXID_BIN=${OXID_BIN:-$REPO/target/release/oxid}
[ -x "$OXID_BIN" ] || { echo "oxid binary not found: $OXID_BIN" >&2; exit 2; }
OXID_BIN=$(cd "$(dirname "$OXID_BIN")" && pwd)/$(basename "$OXID_BIN")  # linked from another directory below
[ -n "${OXID_TEST_PG_URL:-}" ] || { echo "OXID_TEST_PG_URL is required (a PostgreSQL to replay against)" >&2; exit 2; }

ROOT=$(mktemp -d "${TMPDIR:-/tmp}/oxid-atlantis.XXXXXX")
mkdir -p "$ROOT/bin"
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

# checkout <dir> <greeting>: the pull request's head, cloned into its own checkout, with the
# repository's lock file (made once below): the workflow's init is -lockfile=readonly. The null
# provider makes init install a provider, and saved plans check the lock file.
checkout() {
  mkdir -p "$1"
  if [ -f "$ROOT/lock.hcl" ]; then cp "$ROOT/lock.hcl" "$1/.terraform.lock.hcl"; fi
  cat > "$1/main.tf" <<HCL
variable "greeting" {
  default = "$2"
}

resource "terraform_data" "app" {
  input = var.greeting
}

resource "null_resource" "app" {
  triggers = {
    greeting = var.greeting
  }
}

output "greeting" {
  value = terraform_data.app.output
}
HCL
}

# stage <plan|apply> <pull>: the workflow's steps for one stage, in the pull request's checkout
# (Atlantis keeps it, with PLANFILE inside, from plan to apply); its exit status.
stage() {
  local st=$1 pull=$2 kind a b v
  (
    cd "$ROOT/pr$pull"
    export WORKSPACE=default DIR=. REPO_REL_DIR=. PROJECT_NAME="" PULL_NUM=$pull
    export PLANFILE="$PWD/default.tfplan" SHOWFILE="$PWD/default.json"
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
  ) >> "$ROOT/pr$pull.log" 2>&1
}

pass=0
check() { echo "ok   $1"; pass=$((pass + 1)); }
# On failure, print the step's log (CI keeps nothing else).
fail() {
  echo "FAIL $1" >&2
  log=$(printf '%s' "$1" | sed -n 's/.*(log: \(.*\))$/\1/p')
  [ -n "$log" ] && [ -f "$log" ] && sed 's/^/  | /' "$log" >&2
  exit 1
}

# The lock file the repository carries, from one init that may write it.
checkout "$ROOT/seed" hello
(cd "$ROOT/seed" && oxid init -input=false) > "$ROOT/seed.log" 2>&1 || fail "seed init (log: $ROOT/seed.log)"
cp "$ROOT/seed/.terraform.lock.hcl" "$ROOT/lock.hcl"
rm -rf "$ROOT/seed"
open_pr() { checkout "$ROOT/pr$1" "$2"; }
merge() { rm -rf "$ROOT/pr$1"; }  # Atlantis deletes the checkout after merge
actions() {
  python3 -I -c 'import json,sys; print(sorted({a for c in json.load(open(sys.argv[1]))["resource_changes"] for a in c["change"]["actions"]}))' \
    "$ROOT/pr$1/default.json"
}

open_pr 1 hello
stage plan 1 || fail "pull 1: plan (log: $ROOT/pr1.log)"
[ "$(actions 1)" = "['create']" ] || fail "pull 1: SHOWFILE is not a plan JSON creating both resources"
check "pull 1: plan, SHOWFILE is the plan JSON"
stage apply 1 || fail "pull 1: apply (log: $ROOT/pr1.log)"
merge 1
check "pull 1: apply of the saved plan, then merge (checkout deleted)"

# Two pull requests plan against the same state; the first to apply makes the other's plan stale.
open_pr 2 hi; open_pr 3 hey
stage plan 2 || fail "pull 2: plan (log: $ROOT/pr2.log)"
stage plan 3 || fail "pull 3: plan (log: $ROOT/pr3.log)"
grep -q '"update"' "$ROOT/pr2/default.json" || fail "pull 2: no update planned: state was lost with pull 1's checkout"
check "pull 2: state survived pull 1's deleted checkout"
stage apply 2 || fail "pull 2: apply (log: $ROOT/pr2.log)"
merge 2
check "pull 2: apply"
if stage apply 3; then fail "pull 3: a plan made stale by pull 2's apply was applied"; fi
grep -q 'changed in state after this plan was made' "$ROOT/pr3.log" ||
  fail "pull 3: apply failed, but not as a stale plan (log: $ROOT/pr3.log)"
check "pull 3: the plan made stale by pull 2's apply is refused"
stage plan 3 || fail "pull 3: re-plan"
stage apply 3 || fail "pull 3: apply after re-plan"
merge 3
check "pull 3: re-plan and apply"

# A pull request that adds a provider without its lock file entry fails at init, before plan.
open_pr 4 hey
cat >> "$ROOT/pr4/main.tf" <<'HCL'

resource "random_id" "app" {
  byte_length = 4
}
HCL
if stage plan 4; then fail "pull 4: a provider missing from the lock file was installed"; fi
grep '^  \$ ' "$ROOT/pr4.log" | tail -n 1 | grep -q 'oxid init' ||
  fail "pull 4: plan failed, but not at init (log: $ROOT/pr4.log)"
cmp -s "$ROOT/lock.hcl" "$ROOT/pr4/.terraform.lock.hcl" || fail "pull 4: init changed the lock file"
merge 4
check "pull 4: a provider the lock file lacks fails at init (-lockfile=readonly)"

checkout "$ROOT/main" hey
(cd "$ROOT/main" && oxid init -input=false && oxid plan -input=false -detailed-exitcode) > "$ROOT/final.log" 2>&1 ||
  fail "final plan has changes or failed (exit $?; log: $ROOT/final.log)"
check "main after all merges: no changes"
echo "atlantis replay: $pass checks passed (logs: $ROOT)"
