#!/usr/bin/env bash
# Benchmark oxid vs terraform vs tofu on a generated credential-free config.
#
# Usage: bench/run.sh <size> [engine...]      engines: oxid terraform tofu
# Env:   OXID_BIN       oxid binary (default: <repo>/target/release/oxid)
#        BENCH_WORK     scratch dir (default: a new one under $TMPDIR)
#        BENCH_REPEAT   runs of the whole step sequence per engine, each in a fresh
#                       directory (default 3, at least 2): run 1 measures, runs 2.. are timed
#        TF_PLUGIN_CACHE_DIR  shared tf/tofu plugin cache
#        BENCH_GEN_FLAGS extra bench/gen.py flags (e.g. --no-indexed-refs)
#        BENCH_SRC      use this config dir instead of bench/gen.py; <size> is passed as
#                       TF_VAR_n (e.g. bench/aws: real SSM parameters in eu-central-1)
#        BENCH_TAG      suffix for the results file name
#        BENCH_SKIP_DESTROY=1  leave out the destroy step (e.g. where policy forbids running it)
#        BENCH_TARGET   also time a no-op `plan -target=<address>` (e.g. with --dense:
#                       null_resource.b[0])
#        OXID_DATABASE_URL  oxid's state in this PostgreSQL database, a schema per run
#                       (bench_<engine>_<run>, dropped after it; needs psql)
#
# Each engine gets its own fresh copy of the config. Providers are downloaded
# once in an untimed warm-up dir per engine (tf/tofu via TF_PLUGIN_CACHE_DIR +
# copied lock file, oxid via a copied .oxid/providers + lock file), so the timed init and
# all plan/apply timings exclude provider download time.
#
# Run 1 of each engine measures and is not timed: peak memory (the sampled total RSS of the
# step's process tree, engine and providers, and the largest single process from
# `/usr/bin/time`), database writes (oxid: SQLite WAL bytes and whether `data_version`
# changed; PostgreSQL commits and rows changed), lock wait (oxid: the `wait_ms` of its
# `lock.acquired` debug events, summed). Runs 2.. run every engine plain, as a user would,
# and are timed. The `import` step (oxid only) exports the applied state and runs
# `oxid import tfstate` of it in a fresh directory. Results go to
# bench/results/<date>-<size>[-tag].md; run directories are deleted, logs kept.
# Commands are words joined into strings and split again on purpose (set -f stops globbing).
# shellcheck disable=SC2086,SC2091
set -euo pipefail
set -f # commands are built as words: a -target like x[0] must not glob

[ $# -ge 1 ] || { echo "usage: $0 <size> [oxid] [terraform] [tofu]" >&2; exit 2; }
SIZE=$1; shift
ENGINES=${*:-oxid terraform tofu}
REPEAT=${BENCH_REPEAT:-3}
case $REPEAT in '' | *[!0-9]* | 0 | 1) echo "BENCH_REPEAT must be 2 or more (run 1 measures, the rest are timed)" >&2; exit 2 ;; esac

REPO=$(cd "$(dirname "$0")/.." && pwd)
OXID_BIN=${OXID_BIN:-$REPO/target/release/oxid}
WORK=${BENCH_WORK:-$(mktemp -d "${TMPDIR:-/tmp}/oxid-bench.XXXXXX")}
export TF_PLUGIN_CACHE_DIR=${TF_PLUGIN_CACHE_DIR:-$HOME/.cache/oxid-bench/plugin-cache}
export TF_IN_AUTOMATION=1 CHECKPOINT_DISABLE=1 NO_COLOR=1
# Agent mode stays off here, even when an agent runs this script (design 0008, 12.2).
export OXID_AGENT_DETECT=0
unset OXID_AGENT_ID
mkdir -p "$TF_PLUGIN_CACHE_DIR" "$WORK/res" "$REPO/bench/results"
PG=${OXID_DATABASE_URL:-}
if [ -n "$PG" ] && ! command -v psql >/dev/null; then
  echo "OXID_DATABASE_URL needs psql (a schema per run is made and dropped)" >&2; exit 2
fi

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
    import) echo "import tfstate" ;;
    destroy) echo "destroy" ;;
  esac
}

now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
sha256() { if command -v shasum >/dev/null; then shasum -a 256 "$1"; else sha256sum "$1"; fi | cut -c1-64; }
rel() { echo "${1#"$REPO"/}"; } # a path as the repository names it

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
      import) ;;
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

# Largest single process: BSD time prints bytes, GNU time kilobytes.
case $(uname -s) in
  Darwin) TIME_FLAG=-l ;;
  *) TIME_FLAG=-v ;;
esac
TIMER=
/usr/bin/time $TIME_FLAG true >/dev/null 2>&1 && TIMER="/usr/bin/time $TIME_FLAG"
single_mb() {
  awk '/maximum resident set size/ { v = $1 / 1048576 }
       /Maximum resident set size/ { v = $NF / 1024 }
       END { if (v == "") print "-"; else printf "%.0f\n", v }' "$1"
}
# The largest total RSS (KB) of process $1 and its descendants, sampled every 50 ms until it
# exits.
sample_rss() {
  local max=0 cur
  while kill -0 "$1" 2>/dev/null; do
    cur=$(ps -A -o pid=,ppid=,rss= | awk -v root="$1" '
      { parent[$1] = $2; rss[$1] = $3 }
      END { for (p in parent) { q = p; n = 0
              while (q != root && (q in parent) && n++ < 64) q = parent[q]
              if (q == root) total += rss[p] }
            print total + 0 }') || cur=0
    [ "$cur" -gt "$max" ] && max=$cur
    sleep 0.05
  done
  echo $((max / 1024)) > "$2"
}

pg() { psql "$PG" -Atqc "$1" 2>/dev/null; }
pg_writes() { # "<commits> <rows changed>" of the oxid database
  pg "SELECT xact_commit, tup_inserted + tup_updated + tup_deleted
    FROM pg_stat_database WHERE datname = current_database()" | tr '|' ' '
}
drop_schema() { pg "DROP SCHEMA IF EXISTS $1 CASCADE; DROP SCHEMA IF EXISTS ${1}_redacted CASCADE" >/dev/null || true; }

# SQLite: a reader holds a snapshot open during the step, so oxid's checkpoints cannot reuse
# the WAL and its last connection does not delete it; the WAL's size is then what the step
# wrote (WAL header plus frames). After the step it notes whether `data_version` changed.
WAL_HOLD='import sqlite3, sys
c = sqlite3.connect(sys.argv[1], isolation_level=None)
c.execute("BEGIN"); c.execute("SELECT count(*) FROM sqlite_master").fetchall()
before = c.execute("PRAGMA data_version").fetchone()[0]
open(sys.argv[2], "w").close()
sys.stdin.read()
c.execute("ROLLBACK")
after = c.execute("PRAGMA data_version").fetchone()[0]
open(sys.argv[3], "w").write("changed" if after != before else "unchanged")
c.close()'
HOLD_PID=
hold_wal() { # $1 database, $2 tag; HOLD_PID stays empty when the hold failed
  local fifo="$WORK/hold.$2" ready="$WORK/hold.$2.ready"
  rm -f "$fifo" "$ready"; mkfifo "$fifo"
  python3 -c "$WAL_HOLD" "$1" "$ready" "$WORK/hold.$2.dv" < "$fifo" &
  HOLD_PID=$!
  exec 3>"$fifo"
  while [ ! -e "$ready" ] && kill -0 "$HOLD_PID" 2>/dev/null; do sleep 0.05; done
  if [ ! -e "$ready" ]; then
    echo "warning: no WAL hold on $1: its writes are n/a" >&2
    exec 3>&-; wait "$HOLD_PID" 2>/dev/null || true; HOLD_PID=
  fi
}
release_wal() {
  exec 3>&-
  wait "$HOLD_PID" 2>/dev/null || true
  HOLD_PID=
}

# Runs step $3 of engine $1, run $2, in directory $4: run 1 measures, the others are timed.
# Writes $WORK/res/<engine>.<step>.<run>.{status,time,...}; fails when the step fails.
run_step() {
  local e=$1 r=$2 s=$3 dir=$4 cmd log res db before after t0 t1 rc=0 secs note pid spid
  cmd=$(cmd_for "$e" "$s")
  res="$WORK/res/$e.$s.$r"
  if [ -z "$cmd" ]; then echo "n/a" > "$res.status"; return 0; fi
  log="$WORK/$e.$s.$r.log"
  echo "[$e run $r/$REPEAT] $s ..." >&2
  if [ "$r" = 1 ]; then
    db="$dir/.oxid/oxid.db" before=
    if [ "$e" = oxid ]; then
      if [ -n "$PG" ]; then before=$(pg_writes || true)
      elif [ -f "$db" ]; then hold_wal "$db" "$e.$s.$r"; [ -n "$HOLD_PID" ] || echo n/a > "$res.writes"
      fi
    fi
    # TF_LOG_PATH keeps stderr as it is; the file holds the lock.acquired events.
    (cd "$dir" && if [ "$e" = oxid ]; then export TF_LOG=DEBUG TF_LOG_PATH="$WORK/$e.$s.$r.debug.log"; fi \
      && exec $TIMER $cmd) > "$log" 2>&1 3>&- &
    pid=$!
    sample_rss "$pid" "$res.rss_total" 3>&- &
    spid=$!
    wait "$pid" || rc=$?
    wait "$spid" || true
    if [ -n "$HOLD_PID" ]; then
      if [ -f "$db-wal" ]; then wc -c < "$db-wal" | tr -d ' '; else echo 0; fi > "$res.writes"
      release_wal
      cp "$WORK/hold.$e.$s.$r.dv" "$res.dv" 2>/dev/null || true
    elif [ -n "$before" ]; then
      after=$(pg_writes || true)
      # shellcheck disable=SC2086 # two numbers each
      set -- $before $after
      [ $# = 4 ] && echo "$(($3 - $1)) commits, $(($4 - $2)) rows" > "$res.writes"
    fi
    [ -n "$TIMER" ] && single_mb "$log" > "$res.rss_single"
    if [ -f "$WORK/$e.$s.$r.debug.log" ] && grep -q 'lock\.acquired' "$WORK/$e.$s.$r.debug.log"; then
      grep 'lock\.acquired' "$WORK/$e.$s.$r.debug.log" | sed -n 's/.*wait_ms=\([0-9]*\).*/\1/p' \
        | awk '{ s += $1 } END { print s + 0 }' > "$res.lock"
    fi
  else
    t0=$(now)
    (cd "$dir" && exec $cmd) > "$log" 2>&1 || rc=$?
    t1=$(now)
    secs=$(perl -e "printf '%.2f', $t1 - $t0")
  fi
  if [ $rc -ne 0 ]; then
    echo "FAIL" > "$res.status"
    { echo "### $e $s run $r (exit $rc)"; echo '```'; grep -iE 'error|panic|failed' "$log" | head -8 || true; echo '```'; } >> "$WORK/res/failures"
    return 1
  fi
  echo ok > "$res.status"
  note=
  case $s in plan*) grep -q "No changes" "$log" || note=" (changes!)" ;; esac
  [ -n "$note" ] && echo yes > "$res.changes"
  [ "$r" = 1 ] || echo "$secs" > "$res.time"
}

if [ -n "${BENCH_SRC:-}" ]; then
  mkdir -p "$WORK/src" && cp -R "$BENCH_SRC"/. "$WORK/src/"
  export TF_VAR_n=$SIZE
else
  python3 "$REPO/bench/gen.py" ${BENCH_GEN_FLAGS:-} "$SIZE" "$WORK/src" >/dev/null
fi

# A fresh copy of the config with the warm-up's providers and lock file.
fresh_dir() { # $1 engine, $2 directory
  rm -rf "$2"; cp -R "$WORK/src" "$2"
  # oxid serves cached providers only when the lock file vouches for them
  cp "$WORK/warm-$1/.terraform.lock.hcl" "$2/" 2>/dev/null || true
  if [ "$1" = oxid ]; then
    mkdir -p "$2/.oxid" && { cp -R "$WORK/warm-$1/.oxid/providers" "$2/.oxid/" 2>/dev/null || true; }
  fi
}

for e in $ENGINES; do
  b=$(bin_for "$e")
  if ! command -v "$b" >/dev/null 2>&1; then
    echo "skip $e: $b not found" >&2
    for r in $(seq "$REPEAT"); do for s in $STEPS; do echo "n/a" > "$WORK/res/$e.$s.$r.status"; done; done
    continue
  fi

  # Untimed warm-up: download providers once.
  warm="$WORK/warm-$e"; rm -rf "$warm"; cp -R "$WORK/src" "$warm"
  (cd "$warm" && $(cmd_for "$e" init)) > "$WORK/$e.warm.log" 2>&1 \
    || echo "warning: $e warm-up init failed, see $WORK/$e.warm.log" >&2

  for r in $(seq "$REPEAT"); do
    dir="$WORK/$e.$r"; fresh_dir "$e" "$dir"
    schema="bench_${e}_$r"
    if [ -n "$PG" ]; then drop_schema "$schema"; drop_schema "${schema}_import"; export OXID_DATABASE_SCHEMA=$schema; fi
    failed=0
    for s in $STEPS; do
      if [ $failed = 1 ]; then echo "skipped" > "$WORK/res/$e.$s.$r.status"; continue; fi
      if [ "$s" = import ] && [ -n "$(cmd_for "$e" import)" ]; then
        # Not timed: the applied state, exported, and a fresh initialised directory (and
        # schema) to import it into.
        step_dir="$WORK/$e.$r.import"; fresh_dir "$e" "$step_dir"
        rm -f "$WORK/$e.tfstate"
        if (cd "$dir" && "$b" state export --out "$WORK/$e.tfstate") > "$WORK/$e.export.$r.log" 2>&1 \
          && (cd "$step_dir" && env ${PG:+OXID_DATABASE_SCHEMA=${schema}_import} "$b" init) > "$WORK/$e.import-init.$r.log" 2>&1; then
          if [ -n "$PG" ]; then OXID_DATABASE_SCHEMA=${schema}_import run_step "$e" "$r" "$s" "$step_dir" || true
          else run_step "$e" "$r" "$s" "$step_dir" || true; fi
        else
          echo "FAIL" > "$WORK/res/$e.$s.$r.status"
          { echo "### $e $s run $r (export or init failed)"; echo '```'
            grep -ihE 'error|failed' "$WORK/$e.export.$r.log" "$WORK/$e.import-init.$r.log" | head -8 || true
            echo '```'; } >> "$WORK/res/failures"
        fi
        continue
      fi
      run_step "$e" "$r" "$s" "$dir" && continue
      # Plans can fail independently; a failed init/apply poisons the rest.
      case $s in init|apply) failed=1 ;; esac
    done
    rm -rf "$dir" "$WORK/$e.$r.import"
    if [ -n "$PG" ]; then drop_schema "$schema"; drop_schema "${schema}_import"; unset OXID_DATABASE_SCHEMA; fi
  done
done

set +f # the results are read back through globs

median() { # of the numbers on stdin; "-" when there are none
  sort -n | awk '{ a[NR] = $1 } END {
    if (NR == 0) print "-"; else if (NR % 2) print a[(NR + 1) / 2];
    else printf "%.2f\n", (a[NR / 2] + a[NR / 2 + 1]) / 2 }'
}
first() { cat "$WORK/res/$1.$2.1.$3" 2>/dev/null || echo -; } # run 1's measurement
writes_of() {
  local w; w=$(first "$1" "$2" writes)
  case $w in -|n/a|*commits*) echo "$w" ;; *) echo "$w B" ;; esac
}
passed() { cat "$WORK/res/$1.$2".*.status 2>/dev/null | grep -cx ok || true; }
passed_of() {
  if grep -qx 'n/a' "$WORK/res/$1.$2".*.status 2>/dev/null; then echo n/a
  else echo "$(passed "$1" "$2")/$REPEAT"; fi
}
# The sampled total, unless the step ended before a sample saw it (below its largest process).
total_of() {
  local t s; t=$(first "$1" "$2" rss_total) s=$(first "$1" "$2" rss_single)
  if [ "$t" = - ] || [ "$s" = - ] || [ "$t" -ge "$s" ]; then echo "$t"; else echo "n/a (too short to sample)"; fi
}
time_of() { # median seconds of the timed runs that passed; "(k/N passed)" when not all did
  local st ok k note=
  st=$(cat "$WORK/res/$1.$2".*.status 2>/dev/null || true)
  case $'\n'"$st"$'\n' in *$'\n'n/a$'\n'*) echo "n/a"; return ;; esac
  ok=$( (cat "$WORK/res/$1.$2".*.time 2>/dev/null || true) | median)
  k=$(passed "$1" "$2")
  ls "$WORK/res/$1.$2".*.changes >/dev/null 2>&1 && note=" (changes!)"
  [ "$ok" = - ] && ok=FAIL || ok="${ok}s"
  [ "$k" -lt "$REPEAT" ] && note="$note ($k/$REPEAT passed)"
  echo "$ok$note"
}

DATE=$(date +%Y-%m-%d)
OUT="$REPO/bench/results/$DATE-$SIZE${BENCH_TAG:+-$BENCH_TAG}.md"
TIMED=$((REPEAT - 1))
{
  echo "# Benchmark: $SIZE resources ($DATE)"
  echo
  echo "- Machine: $(sysctl -n hw.model 2>/dev/null || uname -m), $(sysctl -n hw.ncpu 2>/dev/null || nproc) CPUs, $(( $(sysctl -n hw.memsize 2>/dev/null || awk '/MemTotal/ { print $2 * 1024 }' /proc/meminfo) / 1073741824 )) GB RAM, $(uname -sr)"
  echo "- Repository: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown)$(git -C "$REPO" diff --quiet HEAD 2>/dev/null || echo ' (uncommitted changes)')"
  echo "- oxid binary: \`$(rel "$OXID_BIN")\`, sha256 \`$(sha256 "$OXID_BIN" 2>/dev/null || echo unknown)\`"
  for e in $ENGINES; do echo "- $e: $(version_of "$e")"; done
  case " $ENGINES " in *" tofu "*) ;; *) command -v tofu >/dev/null && echo "- OpenTofu on this machine (not run): $(tofu version 2>&1 | head -1)" ;; esac
  echo "- State: $([ -n "$PG" ] && echo "PostgreSQL (OXID_DATABASE_URL), a schema per run" || echo SQLite)"
  echo "- Parallelism: defaults (terraform/tofu 10, oxid \`--parallelism\` 10); default refresh, locking and verification settings"
  if [ -n "${BENCH_SRC:-}" ]; then echo "- Config: \`$BENCH_SRC\` with n=$SIZE"
  else echo "- Config: \`bench/gen.py ${BENCH_GEN_FLAGS:+$BENCH_GEN_FLAGS }$SIZE\` (null/random/time only; chains of depth 10, fan-out, count, for_each)"; fi
  echo "- Provider downloads happen in an untimed warm-up. Each engine ran the step sequence $REPEAT times, each in a fresh directory."
  echo "- Run 1 measures and is not timed: memory, database writes and lock wait (oxid with \`TF_LOG=DEBUG\` to a file, and on SQLite a reader holding the WAL open). Runs 2 to $REPEAT ($TIMED) run every engine plain and are timed: wall times are the median of those that passed."
  echo
  echo "Wall time (median of $TIMED timed runs):"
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
    echo "| step | wall (median, runs 2-$REPEAT) | peak total RSS, sampled (MB) | largest single process (MB) | database writes | data_version | lock wait (ms) | passed |"
    echo "| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |"
    for s in $STEPS; do
      echo "| $(step_label "$s") | $(time_of "$e" "$s") | $(total_of "$e" "$s") | $(first "$e" "$s" rss_single) | $(writes_of "$e" "$s") | $(first "$e" "$s" dv) | $(first "$e" "$s" lock) | $(passed_of "$e" "$s") |"
    done
  done
  echo
  echo "Measured in run 1. Peak total RSS: the step's process tree (engine, providers, and the"
  echo "shell and \`time\` wrapper around them), sampled every 50 ms (n/a when the step ended"
  echo "before a sample saw it). Largest single process: \`/usr/bin/time\`'s maximum"
  echo "resident set size, one process (the engine or one provider), not the total footprint."
  echo "Database writes: SQLite, the bytes the step wrote to the WAL, and whether"
  echo "\`PRAGMA data_version\` changed across it; PostgreSQL, the change of \`pg_stat_database\`"
  echo "\`xact_commit\` and \`tup_inserted + tup_updated + tup_deleted\` (database-wide, psql's own"
  echo "reads included). \`-\`: not measured (no database before \`init\`; no \`lock.acquired\` event,"
  echo "which steps that take no locks and binaries before 0.11.4 do not log)."
  if [ -f "$WORK/res/failures" ]; then echo; echo "## Failures"; echo; cat "$WORK/res/failures"; fi
} > "$OUT.tmp"
mv "$OUT.tmp" "$OUT"
cat "$OUT"
echo "logs: $WORK" >&2
