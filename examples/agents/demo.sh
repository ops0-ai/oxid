#!/usr/bin/env bash
# Two AI agents change one oxid workspace (SQLite state) at the same time.
# Local providers only (hashicorp/random, hashicorp/time, terraform_data): no cloud.
# Exits non-zero if any expectation fails. KEEP=1 keeps the work directory.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd) || exit 1
OXID=${OXID:-oxid}
command -v "$OXID" >/dev/null || { echo "oxid not found: install it or set OXID=/path/to/oxid" >&2; exit 1; }
OXID=$(command -v "$OXID")
case $OXID in /*) ;; *) OXID=$PWD/$OXID ;; esac # the script changes directory
case $("$OXID" --version | head -n 1) in
  "oxid v0."[0-8].* | "oxid 0."[0-8].*) echo "this demo needs oxid 0.9.0-rc.1 or later (run provenance): $("$OXID" --version | head -n 1)" >&2; exit 1 ;;
esac
CACHE=${OXID_DEMO_CACHE:-$HERE/.cache} # providers, kept between runs
WORK=$(mktemp -d "${TMPDIR:-/tmp}/oxid-agents.XXXXXX") || exit 1
cleanup() {
  # shellcheck disable=SC2046 # one pid per word
  kill $(jobs -p) 2>/dev/null || true
  if [ "${KEEP:-0}" = 1 ]; then echo "work dir: $WORK"; else rm -rf "$WORK"; fi
}
trap cleanup EXIT
cp "$HERE/main.tf" "$WORK/"
[ -f "$HERE/.terraform.lock.hcl" ] && cp "$HERE/.terraform.lock.hcl" "$WORK/"
cd "$WORK" || exit 1
unset OXID_DATABASE_URL OXID_WORKSPACE TF_WORKSPACE OXID_REASON OXID_AGENT_ID TF_VAR_token_version TF_VAR_cache_size
export NO_COLOR=1 TF_INPUT=false
T0=$SECONDS

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { printf '\n=== %s\n' "$*"; }
# as AGENT ARGS...: run oxid as that agent
as() { OXID_AGENT_ID=$1 "$OXID" "${@:2}"; }
# value SQL: the single value a query returns
value() {
  "$OXID" query -f csv "$1" 2>query.err | awk 'NF { v = $0 } END { print v }' || { cat query.err >&2; return 1; }
}
show() { "$OXID" query "$1" 2>&1 | grep -v 'Using SQLite backend'; }
# expect_ok LOG CMD...: run, keep the output in LOG, fail with it shown if the command fails
expect_ok() { local log=$1; shift; "$@" >"$log" 2>&1 || { cat "$log"; fail "$log: command failed"; }; }
expect_refused() { local log=$1; shift; if "$@" >"$log" 2>&1; then cat "$log"; fail "$log: expected a refusal"; fi; }
must_contain() { grep -qF -- "$2" "$1" || { cat "$1"; fail "$1 does not say: $2"; }; }
# The lines a reader cares about (the full logs are in the work dir with KEEP=1).
brief() { grep -E 'Creating|Destroying|complete|Apply complete|Error|refus|stale|Saved|Plan:' "$1" | sed "s/^/  [$2] /" || true; }

step "0. init (providers are cached in .cache/) and a first token"
if [ -d "$CACHE/providers" ]; then mkdir -p .oxid && cp -R "$CACHE/providers" .oxid/; fi
expect_ok init.log "$OXID" init
[ -d "$CACHE/providers" ] || { mkdir -p "$CACHE" && cp -R .oxid/providers "$CACHE/"; }
[ -f "$HERE/.terraform.lock.hcl" ] || cp .terraform.lock.hcl "$HERE/"
expect_ok setup.log as setup apply -auto-approve -target=random_password.api_token --reason "first token"
brief setup.log setup

step "1. agent-a rotates the token while agent-b adds a cache, at the same time"
# Started without `as`, so the background job is oxid itself and the exit trap can kill it.
OXID_AGENT_ID=agent-a "$OXID" apply -auto-approve -target=random_password.api_token -var token_version=2 \
  --reason "rotate the api token" >a1.log 2>&1 &
pa=$!
OXID_AGENT_ID=agent-b "$OXID" apply -auto-approve -target=terraform_data.cache --reason "add a cache" >b1.log 2>&1 &
pb=$!
wait "$pa" || { cat a1.log; fail "agent-a's apply failed"; }
wait "$pb" || { cat b1.log; fail "agent-b's apply failed"; }
brief a1.log agent-a
brief b1.log agent-b
echo "Both succeeded. Their runs, from the state database:"
show "SELECT agent_id, status, started_at, completed_at FROM runs
      WHERE reason IN ('rotate the api token', 'add a cache') ORDER BY started_at"
overlap=$(value "SELECT ROUND((MIN(julianday(a.completed_at), julianday(b.completed_at))
                 - MAX(julianday(a.started_at), julianday(b.started_at))) * 86400, 1)
  FROM runs a, runs b
  WHERE a.reason = 'rotate the api token' AND a.status = 'succeeded'
    AND b.reason = 'add a cache' AND b.status = 'succeeded'")
echo "The two runs overlapped for ${overlap}s."
awk -v o="$overlap" 'BEGIN { exit !(o + 0 > 1) }' || fail "the runs did not overlap (overlap: '$overlap')"

step "2. both agents rotate the token: the second is refused"
OXID_AGENT_ID=agent-a "$OXID" apply -auto-approve -target=random_password.api_token -var token_version=3 \
  --reason "rotate the api token again" >a2.log 2>&1 &
pa=$!
# Start agent-b once agent-a holds its locks.
for _ in $(seq 100); do
  [ "$(value "SELECT COUNT(*) FROM resource_locks")" -gt 0 ] && break
  sleep 0.2
done
[ "$(value "SELECT COUNT(*) FROM resource_locks")" -gt 0 ] || fail "agent-a never took its locks"
expect_refused b2.log as agent-b apply -auto-approve -target=random_password.api_token \
  -var token_version=3 --reason "rotate the api token after an alert"
wait "$pa" || { cat a2.log; fail "agent-a's apply failed"; }
must_contain b2.log "Error acquiring the state lock"
must_contain b2.log "agent=agent-a"
brief a2.log agent-a
brief b2.log agent-b

step "3. agent-a saves a plan; agent-b changes what it reads; the saved plan is refused"
expect_ok a3.log as agent-a plan -target=terraform_data.app_config -var token_version=3 \
  -out=app.plan --reason "publish the app config"
brief a3.log agent-a
expect_ok b3.log as agent-b apply -auto-approve -target=terraform_data.cache \
  -var cache_size=large --reason "grow the cache"
brief b3.log agent-b
expect_refused a3b.log as agent-a apply -var token_version=3 app.plan --reason "publish the app config"
must_contain a3b.log "terraform_data.cache (read by terraform_data.app_config) changed in state after this plan was made"
brief a3b.log agent-a
[ "$(value "SELECT COUNT(*) FROM resources WHERE address = 'terraform_data.app_config'")" = 0 ] ||
  fail "the refused apply created terraform_data.app_config"
echo "agent-a plans again, from the state as it is now, and applies:"
expect_ok a3c.log as agent-a plan -target=terraform_data.app_config -var token_version=3 \
  -var cache_size=large -out=app.plan --reason "publish the app config"
expect_ok a3d.log as agent-a apply -var token_version=3 -var cache_size=large app.plan \
  --reason "publish the app config"
brief a3d.log agent-a

step "4. who did what: oxid query"
show "SELECT agent_id, operation, status, error_code, reason, hostname FROM runs ORDER BY started_at"
show "SELECT h.address, h.action, r.agent_id, r.reason
      FROM resource_history h JOIN runs r ON r.id = h.run_id ORDER BY h.captured_at"
refused=$(value "SELECT group_concat(agent_id || ':' || error_code, ' ') FROM
  (SELECT agent_id, error_code FROM runs WHERE status = 'refused' ORDER BY started_at)")
[ "$refused" = "agent-b:lock_held agent-a:plan_stale" ] || fail "refused runs: '$refused'"
[ "$(value "SELECT COUNT(*) FROM runs WHERE hostname IS NULL OR hostname = ''")" = 0 ] ||
  fail "a run has no hostname"

printf '\nPASS: every expectation held (%ss).\n' "$((SECONDS - T0))"
