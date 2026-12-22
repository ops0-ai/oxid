#!/usr/bin/env bash
# Provider compatibility matrix: init -> plan -> apply -> plan (no changes) -> destroy
# for one minimal config per provider, then a PASS/FAIL table.
#
# Usage: tests/e2e/provider_matrix.sh [case...]
#   default cases: random noblock indexed null time functions tls local external archive shell
#                  modules
#                  docker aws localstack gcp
#   (modules: tests/e2e/08-modules, nested local modules)
# Env:
#   OXID_BIN          oxid binary (default: <repo>/target/release/oxid)
#   E2E_AWS=1         real AWS: free-tier aws_ssm_parameter in us-east-1
#   E2E_LOCALSTACK=1  AWS provider against a throwaway LocalStack container
#   LOCALSTACK_TAG    image tag (default 4.4, a community tag that runs without a license)
#   E2E_GCP=1         real GCP: google_storage_bucket (needs gcloud ADC)
#   GCP_PROJECT       default ops0-470113
#   E2E_PROVIDER_CACHE  shared .oxid/providers dir (default ~/.cache/oxid-e2e/providers)
#   E2E_REPORT        also write the markdown report to this file
#   E2E_SKIP_DESTROY=1  skip the destroy step (e.g. where policy forbids running it); the
#                     CLI fallback below still removes everything, and the verdict covers
#                     the other steps
#
# Every case cleans up even on failure: `oxid destroy`, then a CLI fallback
# (aws / gcloud / docker), then a final sweep that lists anything left behind.
set -u

REPO=$(cd "$(dirname "$0")/../.." && pwd)
OXID_BIN=${OXID_BIN:-$REPO/target/release/oxid}
CACHE=${E2E_PROVIDER_CACHE:-$HOME/.cache/oxid-e2e/providers}
GCP_PROJECT=${GCP_PROJECT:-ops0-470113}
CASES=${*:-random noblock indexed null time functions tls local external archive shell modules docker aws localstack gcp}
ROOT=$(mktemp -d -t oxid-matrix)
RUN_ID=$(LC_ALL=C tr -dc 'a-z0-9' </dev/urandom | head -c 8)
export NO_COLOR=1
# Agent mode stays off here, even when an agent runs this script (design 0008, 12.2).
export OXID_AGENT_DETECT=0
unset OXID_AGENT_ID
mkdir -p "$CACHE"

RESULTS="$ROOT/results"; : > "$RESULTS"   # case|init|plan|apply|noop|destroy|verdict
ERRORS="$ROOT/errors"; : > "$ERRORS"
CLEANUPS=""                               # case names whose cleanup_<case> must run
LOCALSTACK_CONTAINER=""

AWS_PARAM="oxid-e2e-$RUN_ID"
LS_PARAM="oxid-e2e-ls-$RUN_ID"
LS_QUEUE="oxid-e2e-ls-$RUN_ID"
GCP_BUCKET="oxid-e2e-$RUN_ID"
DOCKER_NET="oxid-e2e-$RUN_ID"

# ─── configs ────────────────────────────────────────────────────────────────

cfg_random() { cat <<'EOF'
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
provider "random" {}
resource "random_pet" "p" { length = 2 }
resource "random_integer" "i" {
  min = 1
  max = 100
}
EOF
}

# Same as random but without a provider block (valid Terraform: blocks are optional).
cfg_noblock() { cfg_random | grep -v '^provider '; }

# count / for_each instances referenced by index, key, splat and as a whole.
cfg_indexed() { cat <<'EOF'
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
    null   = { source = "hashicorp/null", version = "3.2.4" }
  }
}
resource "random_id" "cnt" {
  count       = 2
  byte_length = 4
}
resource "random_id" "fe" {
  for_each    = toset(["a", "b"])
  byte_length = 4
}
resource "null_resource" "n" {
  triggers = {
    idx   = random_id.cnt[0].hex
    key   = random_id.fe["a"].hex
    splat = join(",", random_id.cnt[*].hex)
    count = length(random_id.cnt)
    keys  = join(",", keys(random_id.fe))
  }
}
output "hexes" { value = random_id.cnt[*].hex }
EOF
}

cfg_null() { cat <<'EOF'
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
provider "null" {}
resource "null_resource" "a" {
  triggers = { k = "v" }
}
resource "null_resource" "b" {
  triggers = { a = null_resource.a.id }
}
EOF
}

cfg_time() { cat <<'EOF'
terraform {
  required_providers {
    time = { source = "hashicorp/time", version = "0.13.1" }
  }
}
provider "time" {}
resource "time_static" "t" {}
EOF
}

# Provider-defined functions (providers used only for them) in for_each, arguments, outputs.
cfg_functions() { cat <<'EOF'
terraform {
  required_providers {
    time      = { source = "hashicorp/time", version = "0.13.1" }
    cfncompat = { source = "cdktn-io/cfncompat", version = "0.4.0" }
  }
}
resource "terraform_data" "d" {
  for_each = toset(provider::cfncompat::split(",", "a,b"))
  input    = provider::cfncompat::join("-", [each.key, provider::time::rfc3339_parse("2024-02-29T00:00:00Z").month_name])
}
output "joined" {
  value = provider::cfncompat::join(",", [for d in terraform_data.d : d.output])
}
EOF
}

cfg_tls() { cat <<'EOF'
terraform {
  required_providers {
    tls = { source = "hashicorp/tls", version = "4.1.0" }
  }
}
provider "tls" {}
resource "tls_private_key" "k" { algorithm = "ED25519" }
EOF
}

cfg_local() { cat <<EOF
terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "2.5.3" }
  }
}
provider "local" {}
resource "local_file" "f" {
  filename = "$1/hello.txt"
  content  = "hello from oxid"
}
EOF
}

cfg_external() { cat <<'EOF'
terraform {
  required_providers {
    external = { source = "hashicorp/external", version = "2.3.5" }
    null     = { source = "hashicorp/null", version = "3.2.4" }
  }
}
provider "external" {}
provider "null" {}
data "external" "e" {
  program = ["sh", "-c", "echo '{\"greeting\":\"hi\"}'"]
}
resource "null_resource" "n" {
  triggers = { g = data.external.e.result.greeting }
}
EOF
}

# Data source only (no provider block), feeding a resource.
cfg_archive() { cat <<EOF
terraform {
  required_providers {
    archive = { source = "hashicorp/archive", version = "~> 2.7" }
    local   = { source = "hashicorp/local", version = "2.5.3" }
  }
}
data "archive_file" "z" {
  type        = "zip"
  output_path = "$1/out.zip"
  source {
    content  = "hello from oxid"
    filename = "hello.txt"
  }
}
resource "local_file" "sum" {
  filename = "$1/sum.txt"
  content  = data.archive_file.z.output_sha
}
EOF
}

# Third-party namespace, no credentials: runs local shell commands.
cfg_shell() { cat <<'EOF'
terraform {
  required_providers {
    shell = { source = "scottwinkler/shell", version = "1.7.10" }
  }
}
provider "shell" {}
resource "shell_script" "s" {
  lifecycle_commands {
    create = "echo '{\"msg\":\"created\"}'"
    delete = "true"
  }
}
EOF
}

# Third-party namespace against the local Docker daemon: network, image pull, container.
# keep_locally: destroy must not delete an alpine:3.20 image the user already had.
cfg_docker() { cat <<EOF
terraform {
  required_providers {
    docker = { source = "kreuzwerker/docker", version = "3.6.2" }
  }
}
provider "docker" {}
resource "docker_network" "n" { name = "$DOCKER_NET" }
resource "docker_image" "alpine" {
  name         = "alpine:3.20"
  keep_locally = true
}
resource "docker_container" "c" {
  name    = "$DOCKER_NET"
  image   = docker_image.alpine.image_id
  command = ["sleep", "600"]
  networks_advanced { name = docker_network.n.name }
}
EOF
}

cfg_aws() { cat <<EOF
terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "6.32.1" }
  }
}
provider "aws" { region = "us-east-1" }
data "aws_caller_identity" "me" {}
resource "aws_ssm_parameter" "p" {
  name  = "$AWS_PARAM"
  type  = "String"
  tier  = "Standard"
  value = "oxid e2e by \${data.aws_caller_identity.me.account_id}"
}
EOF
}

cfg_localstack() { cat <<EOF
terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "6.32.1" }
  }
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    sqs = "http://localhost:$1"
    ssm = "http://localhost:$1"
    sts = "http://localhost:$1"
  }
}
# SQS, not S3: aws provider 6.x CreateBucket gets MalformedXML from LocalStack 4.4 (Terraform too).
resource "aws_sqs_queue" "q" { name = "$LS_QUEUE" }
resource "aws_ssm_parameter" "p" {
  name  = "$LS_PARAM"
  type  = "String"
  value = aws_sqs_queue.q.url
}
EOF
}

cfg_gcp() { cat <<EOF
terraform {
  required_providers {
    google = { source = "hashicorp/google", version = "6.50.0" }
  }
}
provider "google" { project = "$GCP_PROJECT" }
resource "google_storage_bucket" "b" {
  name                        = "$GCP_BUCKET"
  location                    = "US"
  force_destroy               = true
  uniform_bucket_level_access = true
}
EOF
}

# ─── CLI fallback cleanup (runs after every case and again on exit) ─────────

cleanup_aws() {
  aws ssm delete-parameter --region us-east-1 --name "$AWS_PARAM" >/dev/null 2>&1 \
    && echo "cleanup: deleted leftover SSM parameter $AWS_PARAM via aws CLI" >&2
  return 0
}
cleanup_gcp() {
  gcloud storage buckets describe "gs://$GCP_BUCKET" >/dev/null 2>&1 \
    && gcloud storage rm -r "gs://$GCP_BUCKET" >/dev/null 2>&1 \
    && echo "cleanup: deleted leftover bucket gs://$GCP_BUCKET via gcloud" >&2
  return 0
}
cleanup_docker() {
  docker container inspect "$DOCKER_NET" >/dev/null 2>&1 \
    && docker rm -f "$DOCKER_NET" >/dev/null 2>&1 \
    && echo "cleanup: removed leftover docker container $DOCKER_NET" >&2
  docker network rm "$DOCKER_NET" >/dev/null 2>&1 \
    && echo "cleanup: removed leftover docker network $DOCKER_NET" >&2
  return 0
}
cleanup_localstack() {
  [ -n "$LOCALSTACK_CONTAINER" ] && docker rm -f "$LOCALSTACK_CONTAINER" >/dev/null 2>&1
  LOCALSTACK_CONTAINER=""
  return 0
}

cleanup_all() {
  for c in $CLEANUPS; do "cleanup_$c"; done
}
trap 'cleanup_all; exit 130' INT TERM
trap cleanup_all EXIT

# ─── runner ─────────────────────────────────────────────────────────────────

record() { echo "$*" >> "$RESULTS"; }

# step <case> <dir> <name> <oxid args...>: runs and prints PASS/FAIL.
step() {
  local c=$1 dir=$2 name=$3; shift 3
  local log="$ROOT/$c.$name.log"
  (cd "$dir" && "$OXID_BIN" "$@") > "$log" 2>&1
  local rc=$?
  # Exit 0 is not enough: apply/destroy must really touch resources (exit 98),
  # and the post-apply plan must be empty (exit 99).
  if [ $rc -eq 0 ]; then
    case $name in
      noop) grep -q "No changes" "$log" || rc=99 ;;
      apply) grep -qE 'Resources: [1-9][0-9]* added' "$log" || rc=98 ;;
      destroy) grep -qE 'Resources: [1-9][0-9]* destroyed' "$log" || rc=98 ;;
    esac
  fi
  if [ $rc -eq 0 ]; then echo PASS; return 0; fi
  {
    echo "### $c: $name (exit $rc)"
    echo '```'
    if [ $rc -eq 98 ]; then
      echo "exited 0 but created/destroyed nothing; last lines:"
      grep -vE '^\s*$|Refreshing state' "$log" | tail -3
    elif [ $rc -eq 99 ]; then
      grep -E '^\s*(#|~ |-/\+|- |\+ )|Plan:' "$log" | head -10
    else
      # Drop provider JSON log lines; keep each error with its "Caused by" detail.
      grep -v ' WARN {' "$log" | grep -E -A5 'Error|panic' | grep -vE '^\s*$|^--$' | head -10
    fi
    echo '```'
  } >> "$ERRORS"
  echo FAIL
  return 1
}

run_case() {
  local c=$1 dir="$ROOT/$1" port=""
  mkdir -p "$dir/.oxid"
  ln -s "$CACHE" "$dir/.oxid/providers"

  case $c in
    aws)
      [ "${E2E_AWS:-}" = 1 ] || { record "$c|-|-|-|-|-|SKIP (E2E_AWS!=1)"; return; }
      aws sts get-caller-identity >/dev/null 2>&1 || { record "$c|-|-|-|-|-|SKIP (no AWS creds)"; return; } ;;
    gcp)
      [ "${E2E_GCP:-}" = 1 ] || { record "$c|-|-|-|-|-|SKIP (E2E_GCP!=1)"; return; }
      gcloud auth application-default print-access-token >/dev/null 2>&1 \
        || { record "$c|-|-|-|-|-|SKIP (gcloud ADC not configured)"; return; } ;;
    docker)
      docker info >/dev/null 2>&1 || { record "$c|-|-|-|-|-|SKIP (no docker)"; return; } ;;
    localstack)
      [ "${E2E_LOCALSTACK:-}" = 1 ] || { record "$c|-|-|-|-|-|SKIP (E2E_LOCALSTACK!=1)"; return; }
      port=$(python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')
      LOCALSTACK_CONTAINER="oxid-e2e-ls-$RUN_ID"
      CLEANUPS="$CLEANUPS localstack"
      # Pinned: localstack:latest now quits without LOCALSTACK_AUTH_TOKEN (license check).
      if ! docker run -d --name "$LOCALSTACK_CONTAINER" -p "127.0.0.1:$port:4566" \
          -e LOCALSTACK_AUTH_TOKEN="${LOCALSTACK_AUTH_TOKEN:-}" \
          "localstack/localstack:${LOCALSTACK_TAG:-4.4}" > "$ROOT/localstack.log" 2>&1; then
        record "$c|-|-|-|-|-|FAIL (docker run)"; return
      fi
      local i=0
      until curl -sf "http://localhost:$port/_localstack/health" 2>/dev/null | grep -q '"s3"'; do
        i=$((i + 1))
        if [ $i -gt 60 ] || ! docker ps -q -f "name=$LOCALSTACK_CONTAINER" | grep -q .; then
          { echo "### localstack: container start"; echo '```'
            docker logs "$LOCALSTACK_CONTAINER" 2>&1 | tail -5; echo '```'; } >> "$ERRORS"
          record "$c|-|-|-|-|-|FAIL (LocalStack did not start)"; cleanup_localstack; return
        fi
        sleep 2
      done ;;
  esac
  case $c in aws|gcp|docker) CLEANUPS="$CLEANUPS $c" ;; esac

  case $c in
    local|archive) "cfg_$c" "$dir" ;;
    localstack) cfg_localstack "$port" ;;
    modules) cp -R "$REPO/tests/e2e/08-modules/modules" "$dir/"; cat "$REPO/tests/e2e/08-modules/main.tf" ;;
    *) "cfg_$c" ;;
  esac > "$dir/main.tf"

  echo "[$c] running in $dir" >&2
  local init=skip plan=skip apply=skip noop=skip destroy=skip
  init=$(step "$c" "$dir" init init)
  if [ "$init" = PASS ]; then
    plan=$(step "$c" "$dir" plan plan)
    apply=$(step "$c" "$dir" apply apply --auto-approve)
    [ "$apply" = PASS ] && noop=$(step "$c" "$dir" noop plan)
    if [ "${E2E_SKIP_DESTROY:-}" = 1 ]; then
      destroy=skipped
    elif [ "$apply" = PASS ]; then
      destroy=$(step "$c" "$dir" destroy destroy --auto-approve)
    else  # still destroy whatever a partial apply created, without the "touched" check
      destroy=$(step "$c" "$dir" cleanup destroy --auto-approve)
    fi
  fi

  # Verify the resource is really gone, then fall back to the CLI.
  local leftover=""
  case $c in
    aws) aws ssm get-parameter --region us-east-1 --name "$AWS_PARAM" >/dev/null 2>&1 && leftover=yes ;;
    gcp) gcloud storage buckets describe "gs://$GCP_BUCKET" >/dev/null 2>&1 && leftover=yes ;;
    docker) { docker network inspect "$DOCKER_NET" || docker container inspect "$DOCKER_NET"; } \
              >/dev/null 2>&1 && leftover=yes ;;
    local) [ -e "$dir/hello.txt" ] && leftover=yes ;;
    archive) [ -e "$dir/sum.txt" ] && leftover=yes ;;
  esac
  if [ -n "$leftover" ] && [ "$destroy" != skipped ]; then
    destroy="$destroy (LEFTOVER)"
    echo "### $c: resource still present after oxid destroy" >> "$ERRORS"
  fi
  case $c in aws|gcp|docker|localstack) "cleanup_$c" ;; esac

  local verdict=PASS
  for s in "$init" "$plan" "$apply" "$noop" "$destroy"; do
    [ "$s" = PASS ] || [ "$s" = skipped ] || verdict=FAIL
  done
  record "$c|$init|$plan|$apply|$noop|$destroy|$verdict"
}

[ -x "$OXID_BIN" ] || { echo "oxid binary not found: $OXID_BIN" >&2; exit 2; }
for c in $CASES; do run_case "$c"; done

# ─── final sweep: list anything left behind ─────────────────────────────────
SWEEP=""
if [ "${E2E_AWS:-}" = 1 ] || [ "${E2E_LOCALSTACK:-}" = 1 ]; then
  left=$(aws ssm describe-parameters --region us-east-1 \
    --parameter-filters "Key=Name,Option=BeginsWith,Values=oxid-e2e-" \
    --query 'Parameters[].Name' --output text 2>&1)
  SWEEP="$SWEEP
- AWS SSM parameters named oxid-e2e-* in us-east-1: ${left:-none}"
fi
if [ "${E2E_GCP:-}" = 1 ]; then
  left=$(gcloud storage buckets list --project "$GCP_PROJECT" --format='value(name)' 2>&1 | grep oxid-e2e || true)
  SWEEP="$SWEEP
- GCS buckets named oxid-e2e-* in $GCP_PROJECT: ${left:-none}"
fi
left=$(docker ps -a --format '{{.Names}}' 2>/dev/null | grep oxid-e2e || true)
left2=$(docker network ls --format '{{.Name}}' 2>/dev/null | grep oxid-e2e || true)
SWEEP="$SWEEP
- Docker containers/networks named oxid-e2e-*: ${left:-none} ${left2}"

REPORT=$(
  echo "# Provider matrix ($(date +%Y-%m-%d), $("$OXID_BIN" --version 2>&1))"
  echo
  echo "Steps: init, plan, apply --auto-approve, plan (must say \"No changes\"), destroy --auto-approve."
  echo
  echo "| case | init | plan | apply | no-op plan | destroy | result |"
  echo "| --- | --- | --- | --- | --- | --- | --- |"
  while IFS='|' read -r c a b d e f g; do
    echo "| $c | $a | $b | $d | $e | $f | $g |"
  done < "$RESULTS"
  echo
  echo "## Leftover check"
  echo "$SWEEP"
  if [ -s "$ERRORS" ]; then echo; echo "## Failures"; echo; cat "$ERRORS"; fi
)
echo "$REPORT"
[ -n "${E2E_REPORT:-}" ] && echo "$REPORT" > "$E2E_REPORT"
echo "logs: $ROOT" >&2
! grep -q '|FAIL' "$RESULTS"
