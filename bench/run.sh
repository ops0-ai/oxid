#!/usr/bin/env bash
# Benchmark oxid vs terraform vs tofu on a generated credential-free config.
#
# Usage: bench/run.sh <size> [engine...]      engines: oxid terraform tofu
# Env:   OXID_BIN       oxid binary (default: <repo>/target/release/oxid)
#        BENCH_WORK     scratch dir (default: mktemp -d)
#        TF_PLUGIN_CACHE_DIR  shared tf/tofu plugin cache
#        BENCH_GEN_FLAGS extra bench/gen.py flags (e.g. --no-indexed-refs)
#        BENCH_SRC      use this config dir instead of bench/gen.py; <size> is passed as
#                       TF_VAR_n (e.g. bench/aws: real SSM parameters in eu-central-1)
#        BENCH_TAG      suffix for the results file name
#        BENCH_SKIP_DESTROY=1  leave out the destroy step (e.g. where policy forbids running it)
#        BENCH_TARGET   also time a no-op `plan -target=<address>` (e.g. with --dense:
#                       null_resource.b[0])
#
# Each engine gets its own fresh copy of the config. Providers are downloaded
# once in an untimed warm-up dir per engine (tf/tofu via TF_PLUGIN_CACHE_DIR +
# copied lock file, oxid via a copied .oxid/providers + lock file), so the timed init and
# all plan/apply timings exclude provider download time.
# Steps are run once each (they are stateful); results go to
# bench/results/<date>-<size>.md.
set -u
set -f # commands are built as words: a -target like x[0] must not glob

[ $# -ge 1 ] || { echo "usage: $0 <size> [oxid] [terraform] [tofu]" >&2; exit 2; }
SIZE=$1; shift
ENGINES=${*:-oxid terraform tofu}

REPO=$(cd "$(dirname "$0")/.." && pwd)
OXID_BIN=${OXID_BIN:-$REPO/target/release/oxid}
WORK=${BENCH_WORK:-$(mktemp -d -t oxid-bench)}
export TF_PLUGIN_CACHE_DIR=${TF_PLUGIN_CACHE_DIR:-$HOME/.cache/oxid-bench/plugin-cache}
export TF_IN_AUTOMATION=1 CHECKPOINT_DISABLE=1 NO_COLOR=1
# Agent mode stays off here, even when an agent runs this script (design 0008, 12.2).
export OXID_AGENT_DETECT=0
unset OXID_AGENT_ID
mkdir -p "$TF_PLUGIN_CACHE_DIR" "$WORK/res" "$REPO/bench/results"

STEPS="init apply plan plan_norefresh destroy"
[ "${BENCH_SKIP_DESTROY:-}" = 1 ] && STEPS="init apply plan plan_norefresh"
[ -n "${BENCH_TARGET:-}" ] && STEPS=$(echo "$STEPS" | sed 's/plan_norefresh/plan_norefresh plan_target/')
step_label() {
  case $1 in
    init) echo "init (providers cached)" ;;
    apply) echo "first apply" ;;
    plan) echo "no-op plan (refresh on)" ;;
    plan_norefresh) echo "no-op plan (refresh off)" ;;
    plan_target) echo "no-op plan -target=$BENCH_TARGET" ;;
    destroy) echo "destroy" ;;
  esac
}

now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }

bin_for() { if [ "$1" = oxid ]; then echo "$OXID_BIN"; else echo "$1"; fi; }

# Command line for engine $1, step $2.
cmd_for() {
  local b; b=$(bin_for "$1")
  if [ "$1" = oxid ]; then
    case $2 in
      init) echo "$b init" ;;
      apply) echo "$b apply --auto-approve" ;;
      plan) echo "$b plan" ;;
      plan_norefresh) echo "$b plan --refresh=false" ;;
      plan_target) echo "$b plan --target=$BENCH_TARGET" ;;
      destroy) echo "$b destroy --auto-approve" ;;
    esac
  else
    case $2 in
      init) echo "$b init -input=false" ;;
      apply) echo "$b apply -auto-approve -input=false" ;;
      plan) echo "$b plan -input=false" ;;
      plan_norefresh) echo "$b plan -input=false -refresh=false" ;;
      plan_target) echo "$b plan -input=false -target=$BENCH_TARGET" ;;
      destroy) echo "$b destroy -auto-approve -input=false" ;;
    esac
  fi
}

version_of() {
  case $1 in
    oxid) "$OXID_BIN" --version 2>&1 | head -1 ;;
    *) "$1" version 2>&1 | head -1 ;;
  esac
}

if [ -n "${BENCH_SRC:-}" ]; then
  mkdir -p "$WORK/src" && cp -R "$BENCH_SRC"/. "$WORK/src/" || exit 1
  export TF_VAR_n=$SIZE
else
  python3 "$REPO/bench/gen.py" ${BENCH_GEN_FLAGS:-} "$SIZE" "$WORK/src" >/dev/null || exit 1
fi

for e in $ENGINES; do
  b=$(bin_for "$e")
  if ! command -v "$b" >/dev/null 2>&1; then
    echo "skip $e: $b not found" >&2
    for s in $STEPS; do echo "n/a" > "$WORK/res/$e.$s"; done
    continue
  fi

  # Untimed warm-up: download providers once.
  warm="$WORK/warm-$e"; rm -rf "$warm"; cp -R "$WORK/src" "$warm"
  (cd "$warm" && $(cmd_for "$e" init)) > "$WORK/$e.warm.log" 2>&1 \
    || echo "warning: $e warm-up init failed, see $WORK/$e.warm.log" >&2

  dir="$WORK/$e"; rm -rf "$dir"; cp -R "$WORK/src" "$dir"
  # oxid serves cached providers only when the lock file vouches for them
  cp "$warm/.terraform.lock.hcl" "$dir/" 2>/dev/null
  if [ "$e" = oxid ]; then
    mkdir -p "$dir/.oxid" && cp -R "$warm/.oxid/providers" "$dir/.oxid/" 2>/dev/null
  fi

  failed=0
  for s in $STEPS; do
    log="$WORK/$e.$s.log"
    if [ $failed = 1 ]; then echo "skipped" > "$WORK/res/$e.$s"; continue; fi
    echo "[$e] $s ..." >&2
    t0=$(now)
    (cd "$dir" && $(cmd_for "$e" "$s")) > "$log" 2>&1
    rc=$?
    t1=$(now)
    secs=$(perl -e "printf '%.2f', $t1 - $t0")
    if [ $rc -ne 0 ]; then
      echo "FAIL (rc=$rc, ${secs}s)" > "$WORK/res/$e.$s"
      { echo "### $e $s (exit $rc)"; echo '```'; grep -iE 'error|panic|failed' "$log" | head -8; echo '```'; } >> "$WORK/res/failures"
      # Plans can fail independently; a failed init/apply poisons the rest.
      case $s in init|apply) failed=1 ;; esac
    else
      note=""
      case $s in plan*) grep -q "No changes" "$log" || note=" (changes!)" ;; esac
      echo "${secs}s$note" > "$WORK/res/$e.$s"
    fi
  done
done

DATE=$(date +%Y-%m-%d)
OUT="$REPO/bench/results/$DATE-$SIZE${BENCH_TAG:+-$BENCH_TAG}.md"
{
  echo "# Benchmark: $SIZE resources ($DATE)"
  echo
  echo "- Machine: $(sysctl -n hw.model 2>/dev/null || uname -m), $(sysctl -n hw.ncpu 2>/dev/null || nproc) CPUs, $(( $(sysctl -n hw.memsize 2>/dev/null || echo 0) / 1073741824 )) GB RAM, $(uname -sr)"
  for e in $ENGINES; do echo "- $e: $(version_of "$e")"; done
  echo "- Parallelism: defaults (terraform/tofu 10, oxid \`--parallelism\` 10)"
  if [ -n "${BENCH_SRC:-}" ]; then echo "- Config: \`$BENCH_SRC\` with n=$SIZE"
  else echo "- Config: \`bench/gen.py ${BENCH_GEN_FLAGS:+$BENCH_GEN_FLAGS }$SIZE\` (null/random/time only; chains of depth 10, fan-out, count, for_each)"; fi
  echo "- Provider downloads happen in an untimed warm-up; each step is a single wall-clock run."
  echo
  printf "| step |"; for e in $ENGINES; do printf " %s |" "$e"; done; echo
  printf "| --- |"; for e in $ENGINES; do printf " ---: |"; done; echo
  for s in $STEPS; do
    printf "| %s |" "$(step_label "$s")"
    for e in $ENGINES; do printf " %s |" "$(cat "$WORK/res/$e.$s")"; done
    echo
  done
  if [ -f "$WORK/res/failures" ]; then echo; echo "## Failures"; echo; cat "$WORK/res/failures"; fi
} > "$OUT"
cat "$OUT"
echo "logs: $WORK" >&2
