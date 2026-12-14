#!/usr/bin/env bash
# Fair real-AWS benchmark: oxid (warm schema cache), oxid (cold), terraform, tofu.
# Spec and rationale: bench/aws-fair/README.md. CREATES AND DESTROYS REAL AWS RESOURCES
# (free types only, eu-central-1) unless REAL_AWS=0.
#
# Usage: bench/aws-fair/run.sh <small|large|selftest>
# Env:   ROUNDS=4            rounds (every mode runs once per round)
#        MODES="oxid oxidcold terraform tofu"
#        COOL_STEP=30 COOL_ENGINE=120 COOL_ROUND=300   cool-downs in seconds
#        SEED=<random>       order seed (logged; reuse it to replay an order)
#        ORDER="m1 m2 ..."   fixed order for every round instead of the randomized square
#        DESTROY_VARIANT=auto|default|norefresh|alternate
#                            auto: alternate (odd rounds default destroy, even rounds
#                            terraform/tofu -refresh=false) unless `oxid destroy` has --refresh
#        OXID_BIN TF_BIN TOFU_BIN   engine binaries (default target/release/oxid, terraform, tofu)
#        BENCH_MIRROR        unpacked provider mirror (default ~/.cache/oxid-bench/plugin-cache);
#                            must already hold registry.terraform.io/hashicorp/aws/6.32.1/<os_arch>
#        BENCH_SRC           config dir with main.tf + expect.env instead of bench/gen_aws.py
#        BENCH_WORK          work dir (default mktemp; holds logs, which may contain
#                            request metadata: do not publish them raw)
#        REAL_AWS=0          no AWS preflight, RTT probe or cleanup sweep (selftest only)
#        SWEEP_WAIT=300      seconds to wait for the tagging API to drop deleted resources
#        ALLOW_CONFIG_COST=1 run even though AWS Config records (and bills) resource changes
#        ALLOW_SHORT_CREDS=1 run with session credentials that expire within ROUNDS hours
#        PARALLELISM=10      -parallelism for every engine and step (same value for all)
#        STEP_TIMEOUT=2400   seconds before an engine command is killed (step marked fail)
# Results: bench/results/<date>-aws-fair-<size>.md
set -u
set -o pipefail

[ $# -eq 1 ] || { echo "usage: $0 <small|large|selftest>" >&2; exit 2; }
SIZE=$1
REPO=$(cd "$(dirname "$0")/../.." && pwd)
HERE=$REPO/bench/aws-fair
ROUNDS=${ROUNDS:-4}
MODES=${MODES:-oxid oxidcold terraform tofu}
COOL_STEP=${COOL_STEP:-30} COOL_ENGINE=${COOL_ENGINE:-120} COOL_ROUND=${COOL_ROUND:-300}
SEED=${SEED:-$((RANDOM * 32768 + RANDOM))}
REAL_AWS=${REAL_AWS:-1}
SWEEP_WAIT=${SWEEP_WAIT:-300}
OXID_BIN=${OXID_BIN:-$REPO/target/release/oxid}
TF_BIN=${TF_BIN:-$(command -v terraform)}
TOFU_BIN=${TOFU_BIN:-$(command -v tofu)}
MIRROR=${BENCH_MIRROR:-$HOME/.cache/oxid-bench/plugin-cache}
WORK=${BENCH_WORK:-$(mktemp -d -t oxid-aws-fair)}
REGION=eu-central-1
STEPS="init apply plan plan_norefresh change destroy"
PARALLELISM=${PARALLELISM:-10}
MAX_RETRIES=${MAX_RETRIES:-5} # a step with more SDK retries is void (stats.py uses the same rule)

die() {
  printf '\n!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!\n!!! %s\n!!! work dir: %s\n!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!\n' "$*" "$WORK" >&2
  # Keep what was measured so far.
  if [ -s "$WORK/records.tsv" ] && [ -f "$WORK/meta.md" ]; then
    echo "- **Run aborted:** $*" >> "$WORK/meta.md"
    python3 "$HERE/stats.py" report "$WORK" "$WORK/partial-report.md" && echo "partial report: $WORK/partial-report.md" >&2
  fi
  exit 3
}
log() { echo "[$(date +%H:%M:%S)] $*" >&2; }
now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
STEP_TIMEOUT=${STEP_TIMEOUT:-2400}
# Run a command in its own process group with a deadline (macOS has no timeout(1)). On expiry
# the engine gets SIGINT so it can stop cleanly and save state; 300 s later the whole group
# (engine + providers) gets SIGKILL. Exit 142 on expiry. Ctrl-C is passed to the engine.
limit() {
  perl -e '
    my $t = shift; my $timed = 0;
    my $pid = fork // die "fork: $!";
    if (!$pid) { setpgrp(0, 0); exec @ARGV or die "exec: $!" }
    $SIG{INT} = $SIG{TERM} = sub { kill "INT", $pid };
    $SIG{ALRM} = sub { $timed = 1; kill "INT", $pid; $SIG{ALRM} = sub { kill "KILL", -$pid }; alarm 300 };
    alarm $t;
    while ((my $w = waitpid($pid, 0)) != $pid) { last if $w == -1 && !$!{EINTR} }
    my $rc = $?; kill "KILL", -$pid; # no stray provider keeps calling AWS
    exit 142 if $timed;
    exit($rc & 127 ? 128 + ($rc & 127) : $rc >> 8)' "$STEP_TIMEOUT" "$@"
}
cool() { [ "$1" -gt 0 ] && { log "cool-down $1s"; sleep "$1"; }; return 0; }

CURRENT=none INTERRUPTED=0
# First Ctrl-C: the engine stops cleanly (limit passes it on), then the current mode is
# destroyed and swept and the run ends. A second Ctrl-C aborts at once.
on_interrupt() {
  [ $INTERRUPTED = 1 ] && die "interrupted twice. Resources may exist for: $CURRENT. Destroy from that dir with TF_VAR_prefix set, then check by tag run=<prefix>"
  INTERRUPTED=1
  log "interrupt: cleaning up $CURRENT, then stopping (Ctrl-C again to abort the cleanup)"
}
trap on_interrupt INT TERM
mkdir -p "$WORK" "$REPO/bench/results" || exit 1
: > "$WORK/records.tsv"
for b in "$OXID_BIN" "$TF_BIN" "$TOFU_BIN"; do [ -x "$b" ] || die "engine binary not found: '$b'"; done

# ---- config + expectations -------------------------------------------------------------
if [ -n "${BENCH_SRC:-}" ]; then
  mkdir -p "$WORK/src" && cp -R "$BENCH_SRC"/. "$WORK/src/" || exit 1
else
  python3 "$REPO/bench/gen_aws.py" "$SIZE" "$WORK/src" >&2 || exit 1
fi
# shellcheck source=/dev/null
. "$WORK/src/expect.env" || die "no expect.env in the config dir"

# ---- one provider binary for every engine: a filesystem mirror --------------------------
PLATFORM=$(uname -s | tr '[:upper:]' '[:lower:]')_$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
cat > "$WORK/mirror.tfrc" <<EOF
provider_installation {
  filesystem_mirror {
    path    = "$MIRROR"
    include = ["registry.terraform.io/hashicorp/*"]
  }
  direct {
    exclude = ["registry.terraform.io/hashicorp/*"]
  }
}
EOF
export TF_CLI_CONFIG_FILE=$WORK/mirror.tfrc TF_IN_AUTOMATION=1 CHECKPOINT_DISABLE=1 NO_COLOR=1
unset TF_PLUGIN_CACHE_DIR TF_LOG TF_LOG_PATH TF_LOG_PROVIDER TF_LOG_CORE TF_VAR_rev TF_VAR_prefix
# One lock file (h1: hashes of the mirror's packages) shared by every engine.
mkdir -p "$WORK/lock" && cp "$WORK/src/main.tf" "$WORK/lock/" || exit 1
(cd "$WORK/lock" && "$TF_BIN" init -input=false -no-color -backend=false) > "$WORK/lock.log" 2>&1 \
  || die "terraform init from the mirror failed (is the provider in $MIRROR?), see $WORK/lock.log"
cp "$WORK/lock/.terraform.lock.hcl" "$WORK/src/" || exit 1
# Oxid has no mirror setting: hard-link the same package files into its cache layout.
PROVIDERS=$(awk -F'"' '/^provider "registry.terraform.io\/hashicorp\//{split($2,a,"/"); t=a[3]} /^  version /{print t "/" $2}' "$WORK/src/.terraform.lock.hcl")
link_oxid_providers() { # <dir>
  local p d f
  for p in $PROVIDERS; do
    d=$1/.oxid/providers/registry.terraform.io/hashicorp/$p
    mkdir -p "$d" || return 1
    for f in "$MIRROR/registry.terraform.io/hashicorp/$p/$PLATFORM"/*; do
      ln "$f" "$d/" 2>/dev/null || cp "$f" "$d/" || return 1
    done
  done
}

# ---- engine command lines ---------------------------------------------------------------
engine_of() { case $1 in oxid*) echo oxid ;; *) echo "$1" ;; esac; }
bin_of() { case $1 in oxid) echo "$OXID_BIN" ;; terraform) echo "$TF_BIN" ;; tofu) echo "$TOFU_BIN" ;; esac; }
# args <engine> <step> <norefresh-destroy 0|1> <verbose 0|1>
args_for() {
  local v=""
  if [ "$1" = oxid ]; then
    [ "$4" = 1 ] && v="-v "
    case $2 in
      init) echo "${v}init" ;;
      apply | change) echo "${v}apply --auto-approve --parallelism $PARALLELISM" ;;
      plan) echo "${v}plan --parallelism $PARALLELISM" ;;
      plan_norefresh) echo "${v}plan --refresh=false --parallelism $PARALLELISM" ;;
      destroy) if [ "$3" = 1 ]; then echo "${v}destroy --auto-approve --parallelism $PARALLELISM --refresh=false"
               else echo "${v}destroy --auto-approve --parallelism $PARALLELISM"; fi ;;
    esac
  else
    case $2 in
      init) echo "init -input=false -no-color" ;;
      apply | change) echo "apply -auto-approve -input=false -no-color -parallelism=$PARALLELISM" ;;
      plan) echo "plan -input=false -no-color -parallelism=$PARALLELISM" ;;
      plan_norefresh) echo "plan -input=false -no-color -parallelism=$PARALLELISM -refresh=false" ;;
      destroy) if [ "$3" = 1 ]; then echo "destroy -auto-approve -input=false -no-color -parallelism=$PARALLELISM -refresh=false"
               else echo "destroy -auto-approve -input=false -no-color -parallelism=$PARALLELISM"; fi ;;
    esac
  fi
}

# ---- destroy variant ----------------------------------------------------------------------
OXID_DESTROY_REFRESHES=0
"$OXID_BIN" destroy --help 2>/dev/null | grep -q -- '--refresh' && OXID_DESTROY_REFRESHES=1
DESTROY_VARIANT=${DESTROY_VARIANT:-auto}
if [ "$DESTROY_VARIANT" = auto ]; then
  if [ $OXID_DESTROY_REFRESHES = 1 ]; then DESTROY_VARIANT=default; else DESTROY_VARIANT=alternate; fi
fi
norefresh_round() { # <round>: 1 if terraform/tofu destroy with -refresh=false in this round
  case $DESTROY_VARIANT in
    norefresh) echo 1 ;; alternate) echo $((1 - $1 % 2)) ;; *) echo 0 ;;
  esac
}

# ---- AWS checks ---------------------------------------------------------------------------
awsq() { aws --region "$REGION" --output text "$@"; }
preflight() {
  local acct vpcs igws vq iq need rec exp left
  acct=$(awsq sts get-caller-identity --query Account) || die "no AWS credentials"
  # Session credentials that expire mid-run would strand resources (destroy fails, sweep dies).
  exp=$(aws configure export-credentials --format process 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin).get("Expiration",""))' 2>/dev/null)
  if [ -n "$exp" ] && [ "${ALLOW_SHORT_CREDS:-0}" != 1 ]; then
    left=$(python3 -c 'import sys,datetime as d; e=d.datetime.fromisoformat(sys.argv[1].replace("Z","+00:00")); print(int((e-d.datetime.now(d.timezone.utc)).total_seconds()))' "$exp")
    [ "${left:-0}" -ge $((ROUNDS * 3600)) ] || die "credentials expire in ${left}s ($exp), less than ROUNDS h; refresh them or set ALLOW_SHORT_CREDS=1"
  fi
  need=$(grep -c '^resource "aws_vpc"' "$WORK/src/main.tf")
  vpcs=$(awsq ec2 describe-vpcs --query 'length(Vpcs)') || die "describe-vpcs failed"
  igws=$(awsq ec2 describe-internet-gateways --query 'length(InternetGateways)') || die "describe-internet-gateways failed"
  vq=$(awsq service-quotas get-service-quota --service-code vpc --quota-code L-F678F1CE --query 'Quota.Value' 2>/dev/null) || vq=5
  iq=$(awsq service-quotas get-service-quota --service-code vpc --quota-code L-A4707A72 --query 'Quota.Value' 2>/dev/null) || iq=5
  [ $((vpcs + need)) -le "${vq%.*}" ] || die "VPC quota: $vpcs exist + $need needed > ${vq%.*}"
  [ $((igws + need)) -le "${iq%.*}" ] || die "internet gateway quota: $igws exist + $need needed > ${iq%.*}"
  # AWS Config bills every recorded create/update/delete ($0.003 per configuration item).
  if ! rec=$(awsq configservice describe-configuration-recorder-status --query 'ConfigurationRecordersStatus[?recording].name'); then
    rec="unknown: the check failed"
  fi
  rec=$(echo "$rec" | grep -v '^None$')
  if [ -n "$rec" ] && [ "${ALLOW_CONFIG_COST:-0}" != 1 ]; then
    die "AWS Config is recording in $REGION ($rec): each resource change is a billed configuration item (about \$7 for 4 small rounds, \$18 for 2 large). Set ALLOW_CONFIG_COST=1 to accept"
  fi
  echo "- AWS account: ****${acct: -4} (masked), region $REGION; before the run: $vpcs VPCs (quota ${vq%.*}), $igws internet gateways (quota ${iq%.*})"
}
rtt() { # median TCP connect time to SSM over 5 tries, ms
  local i
  for i in 1 2 3 4 5; do curl -so /dev/null -m 5 -w '%{time_connect}\n' "https://ssm.$REGION.amazonaws.com"; done \
    | sort -n | sed -n 3p | awk '{printf "%.0f ms", $1 * 1000}'
}
# Everything left with this run's prefix. Direct checks cover every type in the config: VPC
# deletion needs its subnets, route tables, routes, associations and SGs (and their rules)
# gone; bucket deletion takes its public access block; role deletion needs its attachments gone.
leftovers_direct() {
  local p=$1
  {
    chk ec2 describe-vpcs --filters "Name=tag:run,Values=$p" --query 'Vpcs[].VpcId'
    chk ec2 describe-internet-gateways --filters "Name=tag:run,Values=$p" --query 'InternetGateways[].InternetGatewayId'
    chk ec2 describe-security-groups --filters "Name=tag:run,Values=$p" --query 'SecurityGroups[].GroupId'
    chk s3api list-buckets --query "Buckets[?starts_with(Name, '$p')].Name"
    chk logs describe-log-groups --log-group-name-prefix "/$p/" --query 'logGroups[].logGroupName'
    chk ssm describe-parameters --parameter-filters "Key=Name,Option=BeginsWith,Values=/$p/" --query 'Parameters[].Name'
    chk iam list-roles --query "Roles[?starts_with(RoleName, '$p')].RoleName"
    chk iam list-policies --scope Local --query "Policies[?starts_with(PolicyName, '$p')].Arn"
  } | tr '\t' '\n' | grep -v '^None$' | grep -v '^$'
}
leftovers_tagged() {
  chk resourcegroupstaggingapi get-resources --tag-filters "Key=run,Values=$1" \
    --query 'ResourceTagMappingList[].ResourceARN' | tr '\t' '\n' | grep -v '^None$' | grep -v '^$'
}
# A failed check must not pass as "nothing left" (nor as a leftover): it stops the run.
chk() { awsq "$@" 2>> "$WORK/sweep.err" || echo "CHECK-FAILED: aws $1 $2"; }
sweep_ok() { case $1 in *CHECK-FAILED*) die "cleanup check failed, cannot tell what is left: $(echo "$1" | grep CHECK-FAILED | head -3) (see $WORK/sweep.err)" ;; esac; }
sweep() { # <prefix>; dies if anything is left
  local p=$1 direct tagged waited=0
  [ "$REAL_AWS" = 1 ] || return 0
  until direct=$(leftovers_direct "$p"); sweep_ok "$direct"; [ -z "$direct" ]; do
    [ $waited -ge "$SWEEP_WAIT" ] && die "LEFTOVER AWS RESOURCES for run=$p (destroy from $WORK/r*-*/ with TF_VAR_prefix=$p):
$direct"
    sleep 30; waited=$((waited + 30))
  done
  # The tagging API's index lags behind deletes: one more look a minute later, then warn.
  tagged=$(leftovers_tagged "$p"); sweep_ok "$tagged"
  [ -n "$tagged" ] && { sleep 60; tagged=$(leftovers_tagged "$p"); sweep_ok "$tagged"; }
  if [ -n "$tagged" ]; then
    echo "- sweep $p: direct checks clean, tagging API still listed (index lag; ARNs not published): $(echo "$tagged" | sed -E 's#^arn:aws:([a-z0-9-]+):[^:]*:[0-9]*:([a-z-]+).*#\1 \2#' | sort | uniq -c | tr -s ' \n' ' ')" >> "$WORK/meta.md"
    log "WARNING: tagging API still lists $(echo "$tagged" | wc -l | tr -d ' ') ARNs for $p; direct checks are clean"
  else
    log "sweep $p: clean"
  fi
}

# ---- one step -----------------------------------------------------------------------------
# run_step <round> <mode> <dir> <step> <label> <norefresh>; prints the status
run_step() {
  local r=$1 mode=$2 dir=$3 step=$4 label=$5 nr=$6 e b out tflog t0 t1 rc secs status=ok note="" counts expect
  e=$(engine_of "$mode"); b=$(bin_of "$e")
  out=$WORK/r$r-$mode.$step.out; tflog=$WORK/r$r-$mode.$step.log
  [ "$mode" = oxidcold ] && find "$dir/.oxid/providers" -name '.oxid-schema-*' -delete
  local rev=1; case $step in change | destroy) rev=2 ;; esac
  log "r$r $mode $label"
  t0=$(now)
  if [ "$e" = oxid ]; then
    # shellcheck disable=SC2046
    (cd "$dir" && TF_VAR_rev=$rev TF_LOG_PROVIDER=trace limit "$b" $(args_for "$e" "$step" "$nr" 1)) > "$out" 2> "$tflog"
  else
    # shellcheck disable=SC2046
    (cd "$dir" && TF_VAR_rev=$rev TF_LOG_PROVIDER=trace TF_LOG_PATH=$tflog limit "$b" $(args_for "$e" "$step" "$nr" 0)) > "$out" 2>&1
  fi
  rc=$?
  t1=$(now)
  secs=$(perl -e "printf '%.2f', $t1 - $t0")
  counts=$(python3 "$HERE/stats.py" count "$tflog" 2>/dev/null) || counts='{}'
  case $step in
    apply) expect="Resources: $EXPECT_TOTAL added, 0 changed, 0 destroyed" ;;
    plan | plan_norefresh) expect="No changes" ;;
    change) expect="Resources: $EXPECT_ADD added, $EXPECT_CHANGED changed, $EXPECT_DESTROYED destroyed" ;;
    destroy) expect="Resources: $EXPECT_TOTAL destroyed" ;;
    *) expect="" ;;
  esac
  if [ $rc -ne 0 ]; then
    status=fail; note="exit $rc$([ $rc = 142 ] && echo " (timeout ${STEP_TIMEOUT}s)"): $(grep -m1 -i 'error' "$out" | head -1 | cut -c1-160 | tr '\t|\n' '   ')"
  elif [ -n "$expect" ] && ! grep -q "$expect" "$out"; then
    status=invalid; note="expected '$expect'"
  elif [ "$(echo "$counts" | sed -nE 's/.*"retries":([0-9]+).*/\1/p')" -gt "$MAX_RETRIES" ] 2>/dev/null; then
    status=void; note="more than $MAX_RETRIES SDK retries in the provider log"
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$r" "$mode" "$step" "$label" "$secs" "$status" "$note" "$counts" >> "$WORK/records.tsv"
  log "  ${secs}s $status $note"
  echo "$status"
}

# ---- one mode in one round ----------------------------------------------------------------
run_mode() { # <round> <mode>
  local r=$1 mode=$2 e b prefix warm dir step st label nr failed=0
  e=$(engine_of "$mode"); b=$(bin_of "$e")
  prefix=oxb-$mode-${SIZE:0:1}-r$r-$(od -An -N2 -tx1 /dev/urandom | tr -d ' \n')
  export TF_VAR_prefix=$prefix
  # -refresh=false applies to Oxid too once its destroy refreshes; before that it never did.
  nr=0; { [ "$e" != oxid ] || [ $OXID_DESTROY_REFRESHES = 1 ]; } && nr=$(norefresh_round "$r")
  echo "- round $r $mode: prefix \`$prefix\`" >> "$WORK/meta.md"
  CURRENT="prefix $prefix, dir $WORK/r$r-$mode"
  log "r$r $mode: $CURRENT"

  # Untimed warm-up: init + empty-state plan in a throwaway copy (pages in the provider binary;
  # writes Oxid's schema cache, which only the warm "oxid" mode keeps).
  warm=$WORK/r$r-$mode-warm dir=$WORK/r$r-$mode
  for d in "$warm" "$dir"; do
    rm -rf "$d"; cp -R "$WORK/src" "$d" || die "copy failed"
    [ "$e" = oxid ] && { link_oxid_providers "$d" || die "linking providers failed"; }
  done
  local try
  for try in 1 2; do # one retry: a transient STS error should not end the run
    # shellcheck disable=SC2046
    (cd "$warm" && limit "$b" $(args_for "$e" init 0 0) && limit "$b" $(args_for "$e" plan 0 0)) > "$WORK/r$r-$mode.warmup.log" 2>&1 && break
    [ $try = 2 ] && die "warm-up failed twice: $WORK/r$r-$mode.warmup.log"
    sleep 30
  done
  if [ "$mode" = oxid ]; then
    (cd "$warm/.oxid/providers" && find . -name '.oxid-schema-*' -exec cp {} "$dir/.oxid/providers/{}" \;)
  fi

  for step in $STEPS; do
    label=$step
    [ "$step" = destroy ] && { if [ "$(norefresh_round "$r")" = 1 ]; then label="destroy ($( [ $OXID_DESTROY_REFRESHES = 1 ] && echo all engines || echo tf/tofu) -refresh=false)"; else label="destroy (default)"; fi; }
    [ $INTERRUPTED = 1 ] && failed=1
    if [ $failed = 1 ] && [ "$step" != destroy ]; then continue; fi
    st=$(run_step "$r" "$mode" "$dir" "$step" "$label" "$nr")
    case $step:$st in
      init:ok | apply:ok) ;;
      init:* | apply:fail) failed=1 ;; # nothing more to time; destroy what exists
    esac
    if [ "$step" = destroy ] && [ "$st" = fail ]; then
      log "destroy failed; retrying once (untimed)"
      # shellcheck disable=SC2046
      (cd "$dir" && TF_VAR_rev=2 limit "$b" $(args_for "$e" destroy 0 0)) > "$WORK/r$r-$mode.destroy-retry.out" 2>&1
    fi
    [ "$step" != destroy ] && [ $INTERRUPTED = 0 ] && cool "$COOL_STEP"
  done
  sweep "$prefix"
  CURRENT=none
}

# ---- order: balanced Latin square (Williams), randomized ---------------------------------
# Each block of N rounds uses every row of a Williams square once (every mode in every
# position, every mode right before every other), with modes and row order shuffled.
RANDOM=$SEED
read -r -a M <<< "$MODES"
N=${#M[@]}
shuffle() { local i j t; for ((i = ${#SH[@]} - 1; i > 0; i--)); do j=$((RANDOM % (i + 1))); t=${SH[i]}; SH[i]=${SH[j]}; SH[j]=$t; done; }
SH=("${M[@]}"); shuffle; M=("${SH[@]}") # bash 3.2 (macOS) has no namerefs
W=(0); for ((k = 1; k < N; k++)); do if ((k % 2)); then W+=($(((k + 1) / 2))); else W+=($((N - k / 2))); fi; done
ORDERS=()
for ((blk = 0; blk < ROUNDS; blk += N)); do
  SH=(); for ((i = 0; i < N; i++)); do SH+=("$i"); done
  shuffle; rows=("${SH[@]}")
  for ((i = 0; i < N && blk + i < ROUNDS; i++)); do
    row=(); for ((k = 0; k < N; k++)); do row+=("${M[(rows[i] + W[k]) % N]}"); done
    ORDERS+=("${row[*]}")
  done
done
# ORDER="m1 m2 ..." fixes the order of every round (e.g. to reverse an earlier round's order).
if [ -n "${ORDER:-}" ]; then
  for ((i = 0; i < ROUNDS; i++)); do ORDERS[i]=$ORDER; done
fi

# ---- run ----------------------------------------------------------------------------------
PKG=$MIRROR/registry.terraform.io/hashicorp/aws
{
  echo "# Real-AWS benchmark: $SIZE ($EXPECT_TOTAL resources, $REGION), $(date +%Y-%m-%d)"
  echo
  echo "- Machine: $(sysctl -n hw.model 2>/dev/null || uname -m), $(sysctl -n hw.ncpu 2>/dev/null || nproc) CPUs, $(uname -sr)"
  echo "- oxid: $("$OXID_BIN" --version 2>&1 | head -1) (repo HEAD at run time, not necessarily the binary's source: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null)$( [ -n "$(git -C "$REPO" status --porcelain -- src Cargo.toml Cargo.lock 2>/dev/null)" ] && echo ", src dirty"), sha256 $(shasum -a 256 "$OXID_BIN" | cut -c1-16)…); terraform: $("$TF_BIN" version 2>&1 | head -1); tofu: $("$TOFU_BIN" version 2>&1 | head -1)"
  echo "- Providers (one binary for every engine, from the mirror): $(echo "$PROVIDERS" | tr '\n' ' ')$( [ -d "$PKG" ] && echo "; aws sha256 $(shasum -a 256 "$PKG"/*/"$PLATFORM"/terraform-provider-aws* | cut -c1-16)…")"
  echo "- Lock-file hashes: $(grep -o 'h1:[^"]*' "$WORK/src/.terraform.lock.hcl" | tr '\n' ' ')"
  echo "- Rounds: $ROUNDS; modes: $MODES; seed $SEED; cool-downs: ${COOL_STEP}s steps, ${COOL_ENGINE}s engines, ${COOL_ROUND}s rounds"
  echo "- Destroy variant: $DESTROY_VARIANT (oxid destroy refreshes: $([ $OXID_DESTROY_REFRESHES = 1 ] && echo yes || echo no))"
  echo "- Parallelism $PARALLELISM for every engine; every timed step logs with TF_LOG_PROVIDER=trace; change step: TF_VAR_rev=2 ($EXPECT_CHANGED changed, $EXPECT_ADD added, $EXPECT_DESTROYED destroyed)"
  if [ "$REAL_AWS" = 1 ]; then preflight; fi
} > "$WORK/meta.md" || exit 3

for ((r = 1; r <= ROUNDS; r++)); do
  order=${ORDERS[r - 1]}
  echo "- round $r order: $order$( [ "$REAL_AWS" = 1 ] && echo "; RTT to ssm.$REGION: $(rtt)")" >> "$WORK/meta.md"
  log "round $r/$ROUNDS: $order"
  first=1
  for mode in $order; do
    [ $first = 1 ] || cool "$COOL_ENGINE"; first=0
    [ $INTERRUPTED = 1 ] && die "interrupted between modes; nothing was running"
    run_mode "$r" "$mode"
    [ $INTERRUPTED = 1 ] && die "interrupted; $mode in round $r was destroyed and swept"
  done
  [ "$r" -lt "$ROUNDS" ] && cool "$COOL_ROUND"
  [ $INTERRUPTED = 1 ] && die "interrupted between rounds; nothing was running"
done

OUT=$REPO/bench/results/$(date +%Y-%m-%d)-aws-fair-$SIZE.md
n=1; while [ -e "$OUT" ]; do n=$((n + 1)); OUT=$REPO/bench/results/$(date +%Y-%m-%d)-aws-fair-$SIZE-$n.md; done
python3 "$HERE/stats.py" report "$WORK" "$OUT" || die "report failed"
cat "$OUT"
log "results: $OUT; logs: $WORK"
