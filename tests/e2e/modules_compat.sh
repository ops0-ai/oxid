#!/usr/bin/env bash
# Real registry modules, plan only, oxid against OpenTofu (design 0002, section 10).
#
# For each case in tests/fixtures/modules/compat/, in two copies of its directory:
#   tofu init, validate, plan -out p, show -json p
#   oxid init, validate, plan -out p, show --json p
# then compares
#   init      .terraform/modules/modules.json (Key, Source, Version, Dir)
#   validate  both succeed, or both fail
#   plan      the human plan from "will perform the following actions" to the end of
#             "Changes to Outputs" (ids and timestamps written ID)
#   json      the plan JSON, with what differs by design removed (see normalize below)
# and prints a table. Diffs and logs stay in the work directory it names (under /tmp).
#
# No cloud API is called and nothing is created: the AWS cases use fake credentials with
# the provider's skip_* settings, and their STS and SSM endpoints are a local stub (for
# aws_caller_identity and aws_ssm_parameter); the Google case uses a fake access token. Modules and providers are
# downloaded from the registries and GitHub.
#
# Usage: tests/e2e/modules_compat.sh [case...]      (default: every case directory)
# Env:
#   OXID_BIN            oxid binary (default: <repo>/target/release/oxid)
#   TOFU_BIN            OpenTofu binary (default: tofu; 1.11.5 expected)
#   E2E_PROVIDER_CACHE  oxid's shared providers dir (default ~/.cache/oxid-e2e/providers)
#   TOFU_PLUGIN_CACHE   tofu's plugin cache (default ~/.cache/oxid-e2e/tofu-plugins)
#   TOFU_CLI_CONFIG     a CLI configuration for tofu only (a provider mirror, say); none by default
set -u

REPO=$(cd "$(dirname "$0")/../.." && pwd)
CASES_DIR="$REPO/tests/fixtures/modules/compat"
OXID_BIN=${OXID_BIN:-$REPO/target/release/oxid}
# Absolute: each step runs from its own work directory.
OXID_BIN=$(cd "$(dirname "$OXID_BIN")" && pwd)/$(basename "$OXID_BIN")
TOFU_BIN=${TOFU_BIN:-tofu}
CACHE=${E2E_PROVIDER_CACHE:-$HOME/.cache/oxid-e2e/providers}
export TF_PLUGIN_CACHE_DIR=${TOFU_PLUGIN_CACHE:-$HOME/.cache/oxid-e2e/tofu-plugins}
CASES=${*:-$(cd "$CASES_DIR" && ls -d */ | tr -d /)}
# A short path: provider sockets live under it, and a Unix socket path holds about 100 bytes.
ROOT=$(mktemp -d /tmp/oxid-compat.XXXXXX)
export TMPDIR=$ROOT
export NO_COLOR=1 TF_IN_AUTOMATION=1 CHECKPOINT_DISABLE=1
# Agent mode stays off here, even when an agent runs this script (design 0008, 12.2).
export OXID_AGENT_DETECT=0
unset OXID_AGENT_ID
# Never pick up real credentials or the user's CLI configuration (~/.tofurc, ~/.terraformrc):
# both tools read an empty one, or TOFU_CLI_CONFIG for tofu's init.
unset AWS_PROFILE AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_DEFAULT_PROFILE
unset GOOGLE_APPLICATION_CREDENTIALS GOOGLE_CREDENTIALS GOOGLE_OAUTH_ACCESS_TOKEN
: > "$ROOT/empty.tfrc"
export TF_CLI_CONFIG_FILE=$ROOT/empty.tfrc
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null AWS_EC2_METADATA_DISABLED=true
mkdir -p "$CACHE" "$TF_PLUGIN_CACHE_DIR"
[ -x "$OXID_BIN" ] || { echo "oxid binary not found: $OXID_BIN" >&2; exit 2; }

# ─── a local AWS stub: STS GetCallerIdentity and SSM GetParameter for a fake account ───
STUB_PORT=$(python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')
python3 -I - "$STUB_PORT" <<'EOF' > "$ROOT/stub.log" 2>&1 &
import http.server, json, sys
STS = b"""<GetCallerIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
<GetCallerIdentityResult><Arn>arn:aws:iam::123456789012:user/oxid-compat</Arn>
<UserId>AIDAOXIDCOMPAT0000000</UserId><Account>123456789012</Account></GetCallerIdentityResult>
<ResponseMetadata><RequestId>00000000-0000-0000-0000-000000000000</RequestId></ResponseMetadata>
</GetCallerIdentityResponse>"""
class H(http.server.BaseHTTPRequestHandler):
    def reply(self, code, ctype, body):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.end_headers()
        self.wfile.write(body)
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if b"Action=GetCallerIdentity" in body:
            return self.reply(200, "text/xml", STS)
        if self.headers.get("X-Amz-Target") == "AmazonSSM.GetParameter":
            name = json.loads(body)["Name"]
            p = {"Name": name, "Type": "String", "Value": "1.33.0-20250101", "Version": 1,
                 "DataType": "text", "ARN": "arn:aws:ssm:eu-central-1::parameter" + name}
            return self.reply(200, "application/x-amz-json-1.1", json.dumps({"Parameter": p}).encode())
        self.reply(400, "text/xml", b"<ErrorResponse><Error><Code>NotStubbed</Code></Error></ErrorResponse>")
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
EOF
STUB_PID=$!
trap 'kill $STUB_PID 2>/dev/null' EXIT
export TF_VAR_aws_stub_endpoint="http://127.0.0.1:$STUB_PORT"

# ─── normalization ──────────────────────────────────────────────────────────

# The human plan's actions and outputs, ids written ID.
actions() {
  python3 -I - "$1" <<'EOF'
import re, sys
t = open(sys.argv[1]).read()
i = t.find("will perform the following actions")
if i < 0:
    sys.exit(0)
t = t[i:]
j = t.find("\nChanges to Outputs:")
end = t.find("\n\n", j + 1) if j >= 0 else t.find("\n", t.find("\nPlan: ") + 1)
t = t[: end if end >= 0 else len(t)]
t = t.replace("the OpenTofu state", "the state")
t = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|\d{8,}", "ID", t)
print(t.rstrip())
EOF
}

# Plan JSON without what differs by design (design 0002, 4.5 and 4.9): versions and the time,
# the registry host, relevant_attributes, applyable/complete, checks (condition results),
# schema_version, the empty markers ([] or {}) in after_sensitive and sensitive_values, and
# the order of child_modules.
normalize() {
  python3 -I - "$1" <<'EOF'
import json, re, sys
v = json.loads(re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "ID",
                      open(sys.argv[1]).read()))
v.pop("relevant_attributes", None)
def walk(x, sens=False):
    if isinstance(x, dict):
        for k in ("timestamp", "terraform_version", "applyable", "complete", "errored",
                  "checks", "schema_version"):
            x.pop(k, None)
        out = {}
        for k, y in x.items():
            s = sens or k in ("after_sensitive", "before_sensitive", "sensitive_values")
            y = walk(y, s)
            if not (s and y in ([], {})):
                out[k] = y
        if "child_modules" in out:  # OpenTofu: in the order its walk planned them
            out["child_modules"].sort(key=lambda m: m.get("address", ""))
        return out
    if isinstance(x, list):
        return [walk(y, sens) for y in x]
    if isinstance(x, str):
        return x.replace("registry.opentofu.org/", "registry.terraform.io/")
    return x
v = walk(v)
print(json.dumps(v, indent=1, sort_keys=True))
EOF
}

manifest() {
  [ -f "$1" ] || { echo "(none)"; return; }
  jq -S '.Modules | map({Key, Source, Version, Dir}) | sort_by(.Key)' "$1"
}

# ─── runner ─────────────────────────────────────────────────────────────────

RESULTS="$ROOT/results"; : > "$RESULTS"

# run <dir> <log> <cmd...>: exit status of cmd run in dir, output to log.
run() { local d=$1 log=$2; shift 2; (cd "$d" && "$@") < /dev/null > "$log" 2>&1; echo $?; }

# same <a> <b> <diff file>: "match", or "DIFF (n lines)".
same() {
  if diff -u "$1" "$2" > "$3"; then echo match; else echo "DIFF ($(grep -c '^[-+][^-+]' "$3") lines)"; fi
}

for c in $CASES; do
  src="$CASES_DIR/$c"; w="$ROOT/$c"
  [ -d "$src" ] || { echo "no case $c" >&2; echo "$c|exit: no such case|-|-|-" >> "$RESULTS"; continue; }
  mkdir -p "$w/tofu" "$w/oxid/.oxid"
  cp -R "$src/." "$w/tofu/"; cp -R "$src/." "$w/oxid/"
  ln -s "$CACHE" "$w/oxid/.oxid/providers"
  echo "[$c] $w" >&2

  t_init=$(TF_CLI_CONFIG_FILE=${TOFU_CLI_CONFIG:-$TF_CLI_CONFIG_FILE} run "$w/tofu" "$w/tofu.init.log" "$TOFU_BIN" init -input=false -no-color)
  o_init=$(run "$w/oxid" "$w/oxid.init.log" "$OXID_BIN" init)
  manifest "$w/tofu/.terraform/modules/modules.json" > "$w/tofu.modules.json"
  manifest "$w/oxid/.terraform/modules/modules.json" > "$w/oxid.modules.json"
  init=$(same "$w/tofu.modules.json" "$w/oxid.modules.json" "$w/modules.diff")
  [ "$t_init$o_init" = 00 ] || init="$init (exit tofu $t_init, oxid $o_init)"

  # Past init nothing needs the network but the local stub: a proxy that is not there makes
  # any other request fail, so none can reach a cloud API.
  export HTTPS_PROXY=http://127.0.0.1:9 HTTP_PROXY=http://127.0.0.1:9 NO_PROXY=127.0.0.1,localhost
  t_val=$(run "$w/tofu" "$w/tofu.validate.log" "$TOFU_BIN" validate -no-color)
  o_val=$(run "$w/oxid" "$w/oxid.validate.log" "$OXID_BIN" validate)
  if [ "$t_val" = 0 ] && [ "$o_val" = 0 ]; then val=match
  elif [ "$t_val" != 0 ] && [ "$o_val" != 0 ]; then val="both fail"
  else val="DIFF (exit tofu $t_val, oxid $o_val)"; fi

  t_plan=$(run "$w/tofu" "$w/tofu.plan.log" "$TOFU_BIN" plan -input=false -no-color -out=p)
  o_plan=$(run "$w/oxid" "$w/oxid.plan.log" "$OXID_BIN" plan -out=p)
  actions "$w/tofu.plan.log" > "$w/tofu.actions"; actions "$w/oxid.plan.log" > "$w/oxid.actions"
  if [ "$t_plan$o_plan" = 00 ]; then
    plan=$(same "$w/tofu.actions" "$w/oxid.actions" "$w/plan.diff")
    t_show=0; o_show=0
    (cd "$w/tofu" && "$TOFU_BIN" show -json p) > "$w/tofu.plan.json" 2>"$w/tofu.show.log" || t_show=$?
    (cd "$w/oxid" && "$OXID_BIN" show --json p) > "$w/oxid.plan.json" 2>"$w/oxid.show.log" || o_show=$?
    normalize "$w/tofu.plan.json" > "$w/tofu.norm.json"; normalize "$w/oxid.plan.json" > "$w/oxid.norm.json"
    json=$(same "$w/tofu.norm.json" "$w/oxid.norm.json" "$w/json.diff")
    [ "$t_show$o_show" = 00 ] || json="exit tofu $t_show, oxid $o_show"
  else
    plan="exit tofu $t_plan, oxid $o_plan"; json=-
  fi
  unset HTTPS_PROXY HTTP_PROXY NO_PROXY
  echo "$c|$init|$val|$plan|$json" >> "$RESULTS"
done

echo "# modules_compat ($(date +%Y-%m-%d), $("$OXID_BIN" --version 2>&1), $("$TOFU_BIN" version | head -1))"
echo
echo "| case | init (modules.json) | validate | plan | plan JSON |"
echo "| --- | --- | --- | --- | --- |"
while IFS='|' read -r c a b d e; do echo "| $c | $a | $b | $d | $e |"; done < "$RESULTS"
echo
echo "work dir (diffs and logs): $ROOT" >&2
# eks's plan differs only in how two data sources read at apply are shown, a known gap
# (design 0005, "Comparison"): its plan and plan JSON may differ, but it must plan. Any other
# difference fails, and so does a run with no case.
[ -s "$RESULTS" ] || exit 1
! sed -E 's/^(eks\|[^|]*\|[^|]*)\|(DIFF [^|]*|match)\|(DIFF [^|]*|match)$/\1|known|known/' "$RESULTS" |
  grep -qE 'DIFF|exit ' 
