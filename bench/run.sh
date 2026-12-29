#!/usr/bin/env bash
# Benchmark oxid vs terraform vs tofu on a generated credential-free config.
#
# Usage: bench/run.sh <size> [engine...]      engines: oxid terraform tofu
# Env:   OXID_BIN       oxid binary (default: <repo>/target/release/oxid)
#        BENCH_WORK     scratch dir (default: mktemp -d)
#        BENCH_REPEAT   runs of the whole step sequence per engine, each in a fresh
#                       directory (default 3); times are the median of the runs that passed
#        TF_PLUGIN_CACHE_DIR  shared tf/tofu plugin cache
#        BENCH_GEN_FLAGS extra bench/gen.py flags (e.g. --no-indexed-refs)
#        BENCH_SRC      use this config dir instead of bench/gen.py; <size> is passed as
#                       TF_VAR_n (e.g. bench/aws: real SSM parameters in eu-central-1)
#        BENCH_TAG      suffix for the results file name
#        BENCH_SKIP_DESTROY=1  leave out the destroy step (e.g. where policy forbids running it)
#        BENCH_TARGET   also time a no-op `plan -target=<address>` (e.g. with --dense:
#                       null_resource.b[0])
#        OXID_DATABASE_URL  oxid steps use this PostgreSQL database (the import step stays on
#                       SQLite); its writes are read from pg_stat_database with psql
#
# Each engine gets its own fresh copy of the config. Providers are downloaded
# once in an untimed warm-up dir per engine (tf/tofu via TF_PLUGIN_CACHE_DIR +
# copied lock file, oxid via a copied .oxid/providers + lock file), so the timed init and
# all plan/apply timings exclude provider download time.
#
# Per step it records wall time, peak memory (`/usr/bin/time -l` on macOS, `-v` on Linux:
# the largest single process, engine or provider, not a sum), database writes (oxid only:
# SQLite WAL bytes written, PostgreSQL commits and rows changed), lock wait (oxid only: the
# `wait_ms` of its `lock.acquired` debug events, summed) and failures over BENCH_REPEAT runs.
# The `import` step (oxid only) exports the applied state and times `oxid import tfstate`
# of it in a fresh directory. Results go to bench/results/<date>-<size>[-tag].md.
# Commands are words joined into strings and split again on purpose (set -f stops globbing).
# shellcheck disable=SC2086,SC2091
set -u
set -f # commands are built as words: a -target like x[0] must not glob

[ $# -ge 1 ] || { echo "usage: $0 <size> [oxid] [terraform] [tofu]" >&2; exit 2; }
SIZE=$1; shift
ENGINES=${*:-oxid terraform tofu}
REPEAT=${BENCH_REPEAT:-3}
case $REPEAT in '' | *[!0-9]* | 0) echo "BENCH_REPEAT must be a positive number" >&2; exit 2 ;; esac

REPO=$(cd "$(dirname "$0")/.." && pwd)
OXID_BIN=${OXID_BIN:-$REPO/target/release/oxid}
WORK=${BENCH_WORK:-$(mktemp -d -t oxid-bench)}
export TF_PLUGIN_CACHE_DIR=${TF_PLUGIN_CACHE_DIR:-$HOME/.cache/oxid-bench/plugin-cache}
export TF_IN_AUTOMATION=1 CHECKPOINT_DISABLE=1 NO_COLOR=1
# Agent mode stays off here, even when an agent runs this script (design 0008, 12.2).
export OXID_AGENT_DETECT=0
unset OXID_AGENT_ID
mkdir -p "$TF_PLUGIN_CACHE_DIR" "$WORK/res" "$REPO/bench/results"

STEPS="init apply plan plan_norefresh import destroy"
[ "${BENCH_SKIP_DESTROY:-}" = 1 ] && STEPS="init apply plan plan_norefresh import"
[ -n "${BENCH_TARGET:-}" ] && STEPS=${STEPS/plan_norefresh/plan_norefresh plan_target}
step_label() {
  case $1 in
    init) echo "init (providers cached)" ;;
    apply) echo "first apply" ;;
    plan) echo "no-op plan (refresh on)" ;;
    plan_norefresh) echo "no-op plan (refresh off)" ;;
    plan_target) echo "no-op plan -target=$BENCH_TARGET" ;;
    import) echo "import tfstate (SQLite)" ;;
    destroy) echo "destroy" ;;
  esac
}

now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }

bin_for() { if [ "$1" = oxid ]; then echo "$OXID_BIN"; else echo "$1"; fi; }

# Command line for engine $1, step $2 (empty: the engine has no such step).
cmd_for() {
  local b; b=$(bin_for "$1")
  if [ "$1" = oxid ]; then
    case $2 in
      init) echo "$b init" ;;
      apply) echo "$b apply --auto-approve" ;;
      plan) echo "$b plan" ;;
      plan_norefresh) echo "$b plan --refresh=false" ;;
      plan_target) echo "$b plan --target=$BENCH_TARGET" ;;
      import) echo "$b import tfstate $WORK/$1.tfstate" ;;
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

# Peak memory: BSD time prints bytes, GNU time kilobytes.
case $(uname -s) in
  Darwin) TIME_FLAG=-l ;;
  *) TIME_FLAG=-v ;;
esac
TIMER=
/usr/bin/time $TIME_FLAG true >/dev/null 2>&1 && TIMER="/usr/bin/time $TIME_FLAG"
peak_mb() {
  awk '/maximum resident set size/ { v = $1 / 1048576 }
       /Maximum resident set size/ { v = $NF / 1024 }
       END { if (v == "") print "n/a"; else printf "%.0f\n", v }' "$1"
}

pg_writes() { # "<commits> <rows changed>" of the oxid database
  psql "$OXID_DATABASE_URL" -Atqc "SELECT xact_commit, tup_inserted + tup_updated + tup_deleted
    FROM pg_stat_database WHERE datname = current_database()" 2>/dev/null | tr '|' ' '
}

# SQLite: a reader holds a snapshot open during the step, so oxid's checkpoints cannot reuse
# the WAL and its last connection does not delete it; the WAL's size is then what the step
# wrote (WAL header plus frames).
WAL_HOLD='import sqlite3, sys
c = sqlite3.connect(sys.argv[1], isolation_level=None)
c.execute("BEGIN"); c.execute("SELECT count(*) FROM sqlite_master").fetchall()
open(sys.argv[2], "w").close()
sys.stdin.read()
c.execute("ROLLBACK"); c.close()'
HOLD_PID=
hold_wal() { # $1 database, $2 tag
  local fifo="$WORK/hold.$2" ready="$WORK/hold.$2.ready"
  rm -f "$fifo" "$ready"; mkfifo "$fifo"
  python3 -c "$WAL_HOLD" "$1" "$ready" < "$fifo" &
  HOLD_PID=$!
  exec 3>"$fifo"
  while [ ! -e "$ready" ] && kill -0 "$HOLD_PID" 2>/dev/null; do sleep 0.05; done
}
release_wal() {
  exec 3>&-
  wait "$HOLD_PID" 2>/dev/null
  HOLD_PID=
}

# Runs step $3 of engine $1, run $2, in directory $4; leaves its results under $WORK/res.
run_step() {
  local e=$1 r=$2 s=$3 dir=$4 cmd log res db before after t0 t1 rc secs note
  cmd=$(cmd_for "$e" "$s")
  res="$WORK/res/$e.$s.$r"
  if [ -z "$cmd" ]; then echo "n/a" > "$res.time"; return 0; fi
  log="$WORK/$e.$s.$r.log"
  echo "[$e run $r/$REPEAT] $s ..." >&2
  db="$dir/.oxid/oxid.db" before=
  if [ "$e" = oxid ]; then
    # The import step runs with OXID_DATABASE_URL unset.
    if [ -n "${OXID_DATABASE_URL:-}" ]; then
      command -v psql >/dev/null && before=$(pg_writes)
    elif [ -f "$db" ]; then
      hold_wal "$db" "$e.$s.$r"
    fi
  fi
  t0=$(now)
  if [ "$e" = oxid ]; then
    # TF_LOG_PATH keeps stderr as it is; the file holds the lock.acquired events.
    (cd "$dir" && TF_LOG=DEBUG TF_LOG_PATH="$WORK/$e.$s.$r.debug.log" $TIMER $cmd) > "$log" 2>&1 3>&-
  else
    (cd "$dir" && $TIMER $cmd) > "$log" 2>&1 3>&-
  fi
  rc=$?
  t1=$(now)
  if [ -n "$HOLD_PID" ]; then
    if [ -f "$db-wal" ]; then wc -c < "$db-wal" | tr -d ' '; else echo 0; fi > "$res.writes"
    release_wal
  elif [ -n "$before" ]; then
    after=$(pg_writes)
    # shellcheck disable=SC2086 # two numbers each
    set -- $before $after
    [ $# = 4 ] && echo "$(($3 - $1)) commits, $(($4 - $2)) rows" > "$res.writes"
  fi
  [ -n "$TIMER" ] && peak_mb "$log" > "$res.rss"
  if [ -f "$WORK/$e.$s.$r.debug.log" ] && grep -q 'lock\.acquired' "$WORK/$e.$s.$r.debug.log"; then
    grep 'lock\.acquired' "$WORK/$e.$s.$r.debug.log" | sed -n 's/.*wait_ms=\([0-9]*\).*/\1/p' \
      | awk '{ s += $1 } END { print s + 0 }' > "$res.lock"
  fi
  secs=$(perl -e "printf '%.2f', $t1 - $t0")
  if [ $rc -ne 0 ]; then
    echo "FAIL" > "$res.time"
    { echo "### $e $s run $r (exit $rc, ${secs}s)"; echo '```'; grep -iE 'error|panic|failed' "$log" | head -8; echo '```'; } >> "$WORK/res/failures"
    return 1
  fi
  note=
  case $s in plan*) grep -q "No changes" "$log" || note=" (changes!)" ;; esac
  echo "$secs$note" > "$res.time"
}

if [ -n "${BENCH_SRC:-}" ]; then
  mkdir -p "$WORK/src" && cp -R "$BENCH_SRC"/. "$WORK/src/" || exit 1
  export TF_VAR_n=$SIZE
else
  python3 "$REPO/bench/gen.py" ${BENCH_GEN_FLAGS:-} "$SIZE" "$WORK/src" >/dev/null || exit 1
fi

# A fresh copy of the config with the warm-up's providers and lock file.
fresh_dir() { # $1 engine, $2 directory
  rm -rf "$2"; cp -R "$WORK/src" "$2"
  # oxid serves cached providers only when the lock file vouches for them
  cp "$WORK/warm-$1/.terraform.lock.hcl" "$2/" 2>/dev/null
  if [ "$1" = oxid ]; then
    mkdir -p "$2/.oxid" && cp -R "$WORK/warm-$1/.oxid/providers" "$2/.oxid/" 2>/dev/null
  fi
}

for e in $ENGINES; do
  b=$(bin_for "$e")
  if ! command -v "$b" >/dev/null 2>&1; then
    echo "skip $e: $b not found" >&2
    for r in $(seq "$REPEAT"); do for s in $STEPS; do echo "n/a" > "$WORK/res/$e.$s.$r.time"; done; done
    continue
  fi

  # Untimed warm-up: download providers once.
  warm="$WORK/warm-$e"; rm -rf "$warm"; cp -R "$WORK/src" "$warm"
  (cd "$warm" && $(cmd_for "$e" init)) > "$WORK/$e.warm.log" 2>&1 \
    || echo "warning: $e warm-up init failed, see $WORK/$e.warm.log" >&2

  for r in $(seq "$REPEAT"); do
    dir="$WORK/$e.$r"; fresh_dir "$e" "$dir"
    failed=0
    for s in $STEPS; do
      if [ $failed = 1 ]; then echo "skipped" > "$WORK/res/$e.$s.$r.time"; continue; fi
      step_dir=$dir
      if [ "$s" = import ] && [ -n "$(cmd_for "$e" import)" ]; then
        # Untimed: the applied state, exported, and a fresh initialised directory to import it.
        step_dir="$WORK/$e.$r.import"; fresh_dir "$e" "$step_dir"
        rm -f "$WORK/$e.tfstate"
        if ! (cd "$dir" && "$b" state export --out "$WORK/$e.tfstate") > "$WORK/$e.export.$r.log" 2>&1 \
          || ! (cd "$step_dir" && env -u OXID_DATABASE_URL "$b" init) > "$WORK/$e.import-init.$r.log" 2>&1; then
          echo "FAIL" > "$WORK/res/$e.$s.$r.time"
          { echo "### $e $s run $r (export or init failed)"; echo '```'
            grep -ihE 'error|failed' "$WORK/$e.export.$r.log" "$WORK/$e.import-init.$r.log" | head -8
            echo '```'; } >> "$WORK/res/failures"
          continue
        fi
        (unset OXID_DATABASE_URL; run_step "$e" "$r" "$s" "$step_dir")
        continue
      fi
      run_step "$e" "$r" "$s" "$step_dir" && continue
      # Plans can fail independently; a failed init/apply poisons the rest.
      case $s in init|apply) failed=1 ;; esac
    done
  done
done

set +f # the results are read back through globs

median() { # of the numbers on stdin; "-" when there are none
  sort -n | awk '{ a[NR] = $1 } END {
    if (NR == 0) print "-"; else if (NR % 2) print a[(NR + 1) / 2];
    else printf "%.2f\n", (a[NR / 2] + a[NR / 2 + 1]) / 2 }'
}
# Metric $3 of engine $1, step $2 over the runs: the median, or for "rss" the maximum.
metric() {
  local f vals
  vals=$(for f in "$WORK/res/$1.$2".*."$3"; do [ -f "$f" ] && sed 's/ .*//' "$f"; done)
  case $3 in
    rss) echo "$vals" | sort -n | tail -1 | sed 's/^$/-/' ;;
    *) echo "$vals" | grep -E '^[0-9.]+$' | median ;;
  esac
}
# PostgreSQL writes keep their two numbers: the first run's.
writes_of() {
  local f="$WORK/res/$1.$2.1.writes"
  if [ ! -f "$f" ]; then echo "-"; elif grep -q commits "$f"; then cat "$f"
  else echo "$(metric "$1" "$2" writes) B"; fi
}
time_of() { # median seconds of the passed runs, a "(changes!)" from any run, failures
  local t ok note fails n
  t=$(for f in "$WORK/res/$1.$2".*.time; do cat "$f"; done)
  n=$(echo "$t" | grep -c .)
  if echo "$t" | grep -qx 'n/a'; then echo "n/a"; return; fi
  ok=$(echo "$t" | grep -E '^[0-9.]+' | sed 's/ .*//' | median)
  echo "$t" | grep -q 'changes!' && note=" (changes!)" || note=
  fails=$(echo "$t" | grep -c FAIL)
  if [ "$ok" != - ]; then echo "${ok}s$note"; elif [ "$fails" = 0 ]; then echo "skipped"
  else echo "FAIL $fails/$n"; fi
}
fail_of() {
  local t; t=$(for f in "$WORK/res/$1.$2".*.time; do cat "$f"; done)
  echo "$(echo "$t" | grep -c FAIL)/$(echo "$t" | grep -cvE '^(n/a|skipped)$')"
}

DATE=$(date +%Y-%m-%d)
OUT="$REPO/bench/results/$DATE-$SIZE${BENCH_TAG:+-$BENCH_TAG}.md"
{
  echo "# Benchmark: $SIZE resources ($DATE)"
  echo
  echo "- Machine: $(sysctl -n hw.model 2>/dev/null || uname -m), $(sysctl -n hw.ncpu 2>/dev/null || nproc) CPUs, $(( $(sysctl -n hw.memsize 2>/dev/null || awk '/MemTotal/ { print $2 * 1024 }' /proc/meminfo) / 1073741824 )) GB RAM, $(uname -sr)"
  echo "- Repository: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown)$(git -C "$REPO" diff --quiet HEAD 2>/dev/null || echo ' (uncommitted changes)'); oxid binary: \`$OXID_BIN\`"
  for e in $ENGINES; do echo "- $e: $(version_of "$e")"; done
  case " $ENGINES " in *" tofu "*) ;; *) command -v tofu >/dev/null && echo "- OpenTofu on this machine (not run): $(tofu version 2>&1 | head -1)" ;; esac
  echo "- State: $([ -n "${OXID_DATABASE_URL:-}" ] && echo "PostgreSQL (OXID_DATABASE_URL); the import step on SQLite" || echo SQLite)"
  echo "- Parallelism: defaults (terraform/tofu 10, oxid \`--parallelism\` 10); default refresh, locking and verification settings"
  if [ -n "${BENCH_SRC:-}" ]; then echo "- Config: \`$BENCH_SRC\` with n=$SIZE"
  else echo "- Config: \`bench/gen.py ${BENCH_GEN_FLAGS:+$BENCH_GEN_FLAGS }$SIZE\` (null/random/time only; chains of depth 10, fan-out, count, for_each)"; fi
  echo "- Provider downloads happen in an untimed warm-up. Each engine ran the step sequence $REPEAT times, each in a fresh directory; times are the median of the runs that passed."
  echo "- oxid steps run with \`TF_LOG=DEBUG\` to a file (\`TF_LOG_PATH\`) for the lock wait; with SQLite a reader holds the WAL open during each oxid step to measure its writes."
  echo
  printf "| step |"; for e in $ENGINES; do printf " %s |" "$e"; done; echo
  printf "| --- |"; for e in $ENGINES; do printf " ---: |"; done; echo
  for s in $STEPS; do
    printf "| %s |" "$(step_label "$s")"
    for e in $ENGINES; do printf " %s |" "$(time_of "$e" "$s")"; done
    echo
  done
  for e in $ENGINES; do
    echo
    echo "## $e"
    echo
    echo "| step | wall (median) | peak memory (MB, max) | database writes (median) | lock wait (ms, median) | failed / runs |"
    echo "| --- | ---: | ---: | ---: | ---: | ---: |"
    for s in $STEPS; do
      echo "| $(step_label "$s") | $(time_of "$e" "$s") | $(metric "$e" "$s" rss) | $(writes_of "$e" "$s") | $(metric "$e" "$s" lock) | $(fail_of "$e" "$s") |"
    done
  done
  echo
  echo "Database writes: SQLite, the bytes the step wrote to the WAL; PostgreSQL, the change of"
  echo "\`pg_stat_database\` \`xact_commit\` and \`tup_inserted + tup_updated + tup_deleted\` (the"
  echo "first run, including psql's own two reads). Peak memory is the largest single process of"
  echo "the step. \`-\`: not measured (no database before \`init\`, no \`lock.acquired\` event, which"
  echo "steps that take no locks and binaries before 0.11.4 do not log)."
  if [ -f "$WORK/res/failures" ]; then echo; echo "## Failures"; echo; cat "$WORK/res/failures"; fi
} > "$OUT"
cat "$OUT"
echo "logs: $WORK" >&2
