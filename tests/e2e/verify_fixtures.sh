#!/usr/bin/env bash
# Accepted parity fixtures (design 0010, 8.4): each tests/fixtures/verify/workspaces/<name> is
# applied with OpenTofu, imported into oxid, then `oxid migration verify` (with refresh) runs
# against each reference; every one must be equal or accepted (its accepted.json), with zero
# destructive differences. Nothing reaches a cloud: the fixtures use built-in resources.
#
# Usage: tests/e2e/verify_fixtures.sh [fixture...]
# Env:
#   OXID_BIN     oxid binary (default: <repo>/target/debug/oxid)
#   TOFU_BIN     OpenTofu that applies the fixtures (default: tofu)
#   REFERENCES   reference binaries, space-separated (default: TOFU_BIN); CI passes 1.11.5 and
#                1.12.16, e.g. "tofu /opt/tofu-1.12.16/tofu"
set -euo pipefail

REPO=$(cd "$(dirname "$0")/../.." && pwd)
OXID_BIN=${OXID_BIN:-$REPO/target/debug/oxid}
TOFU_BIN=${TOFU_BIN:-tofu}
REFERENCES=${REFERENCES:-$TOFU_BIN}
FIXTURES=$REPO/tests/fixtures/verify/workspaces
[ -x "$OXID_BIN" ] || { echo "oxid binary not found: $OXID_BIN" >&2; exit 2; }
command -v jq > /dev/null || { echo "verify_fixtures.sh needs jq" >&2; exit 2; }

if [ $# -gt 0 ]; then NAMES="$*"; else NAMES=$(cd "$FIXTURES" && ls); fi
WORK=$(mktemp -d "${TMPDIR:-/tmp}/oxid-verify-fixtures.XXXXXX")
trap 'rm -rf "$WORK"' EXIT
export CHECKPOINT_DISABLE=1 NO_COLOR=1 OXID_AGENT_DETECT=0 TF_IN_AUTOMATION=1
unset OXID_DATABASE_URL TF_WORKSPACE OXID_WORKSPACE

fail=0
for name in $NAMES; do
  d=$WORK/$name
  cp -R "$FIXTURES/$name" "$d"
  (cd "$d" && "$TOFU_BIN" init -input=false -no-color > tofu.log 2>&1 &&
    "$TOFU_BIN" apply -auto-approve -input=false -no-color >> tofu.log 2>&1) ||
    { echo "FAIL $name: tofu apply (see below)"; cat "$d/tofu.log"; fail=1; continue; }
  (cd "$d" && "$OXID_BIN" init > oxid.log 2>&1) ||
    { echo "FAIL $name: oxid init"; cat "$d/oxid.log"; fail=1; continue; }
  accepted=()
  [ -f "$d/accepted.json" ] && accepted=(-accepted "$d/accepted.json")
  for ref in $REFERENCES; do
    version=$("$ref" version | head -1)
    set +e
    (cd "$d" && "$OXID_BIN" migration verify -json -reference "$ref" ${accepted[@]+"${accepted[@]}"}) \
      > "$d/report.json" 2> "$d/verify.log"
    code=$?
    set -e
    result=$(jq -r '.result // .error.message' "$d/report.json")
    destructive=$(jq -r '.summary.destructive_differences // 0' "$d/report.json")
    if [ "$code" = 0 ] && [ "$destructive" = 0 ]; then
      echo "ok   $name against $version: $result ($(jq -c .summary "$d/report.json"))"
    else
      echo "FAIL $name against $version: exit $code, $result, $destructive destructive"
      jq . "$d/report.json" 2> /dev/null || cat "$d/report.json"; cat "$d/verify.log"; fail=1
    fi
  done
done
exit $fail
