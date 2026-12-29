#!/usr/bin/env bash
# The module corpus: oxid against OpenTofu on 261 configurations, plan only and offline (design
# 0007, section 10.6): 201 public module examples and 60 local fixtures of newer language features
# (override files, provider for_each, ephemeral resources and variables, import, removed, check and
# moved blocks) on providers that need no cloud. The release gate of 0.10 is `gate` below
# (section 1); the weekly check (.github/workflows/corpus.yml) is `check`.
#
# Each case of tests/e2e/corpus-cases.csv (case, module, version, example, target) is its module
# repository at the pinned version, copied twice (tofu, oxid) so `source = "../../"` resolves; a
# case whose module is `local` (version `-`) is tests/e2e/corpus-local/, its example a directory
# there. In the example directory of each copy:
#   tofu init, validate, plan -out=p, show -json p
#   oxid init, validate, plan -out=p, show --json p
# tofu's .terraform.lock.hcl is copied into oxid's copy before `oxid init`, so both use the same
# provider versions. The human plan and the plan JSON are compared with modules_compat.sh's own
# normalization (its actions, normalize and manifest functions, read from that file).
#
# Offline: every AWS_*, GOOGLE_*, CLOUDSDK_*, ARM_*, AZURE_*, TF_* and OXID_* variable and HOME are
# replaced with fakes; AWS_ENDPOINT_URL points every AWS service at a local stub (below), and past
# init HTTPS_PROXY is a closed port, so nothing reaches a cloud API. Required root variables with
# no default get placeholders (zz_corpus.auto.tfvars.json); a cloudposse fixtures.*.tfvars is
# loaded. Nothing is applied.
#
# Usage:
#   tests/e2e/corpus.sh [case...]            run the cases (default: all), print the buckets
#   tests/e2e/corpus.sh gate BASE RESULTS    the 0.10 release gate: RESULTS (this release) against
#                                            BASE (the 0.9.1 run); exit 1 if a threshold fails
#   tests/e2e/corpus.sh check RESULTS [BASE] the weekly check: exit 1 if a case that is a same plan
#                                            in BASE (default: CORPUS_REFERENCE's baseline) is
#                                            not one in RESULTS, the same-plan count is lower, or
#                                            oxid crashed; every case needs a BASE row
#   tests/e2e/corpus.sh selftest             checks the bucketing and the gate on made-up rows
# Env:
#   OXID_BIN            oxid binary (default: <repo>/target/release/oxid)
#   TOFU_BIN            OpenTofu binary (default: tofu), of CORPUS_REFERENCE's version
#   CORPUS_REFERENCE    the reference: 1.11.5 (default; baseline tests/e2e/corpus-baseline.csv) or
#                       1.12.x (tests/e2e/corpus-baseline-1.12.csv); TOFU_BIN must be that version
#                       1.12.x leaves resource identity out of the comparison (#137, see
#                       reference_gaps); corpus-baseline-1.12-changes.csv lists each case whose
#                       bucket differs from the 1.11.5 baseline, and why
#   E2E_PROVIDER_CACHE  oxid's shared providers dir (default ~/.cache/oxid-e2e/providers)
#   TOFU_PLUGIN_CACHE   tofu's plugin cache (default ~/.cache/oxid-e2e/tofu-plugins)
#   CORPUS_SRC          module checkouts, kept between runs (default ~/.cache/oxid-e2e/corpus-src)
#   CORPUS_JOBS         cases at a time (default 2)
#   CORPUS_TIMEOUT      seconds per command (default 1200); a timeout is exit 124
#   CORPUS_OUT          also copy results.csv here
set -u

REPO=$(cd "$(dirname "$0")/../.." && pwd)
SELF="$REPO/tests/e2e/corpus.sh"
CASES_FILE=$REPO/tests/e2e/corpus-cases.csv

# One normalization for both harnesses: modules_compat.sh's functions, not a copy.
eval "$(sed -n '/^actions() {/,/^}/p; /^normalize() {/,/^}/p; /^manifest() {/,/^}/p' \
  "$REPO/tests/e2e/modules_compat.sh")"
declare -F actions normalize manifest > /dev/null ||
  { echo "corpus.sh: actions, normalize or manifest not found in modules_compat.sh" >&2; exit 2; }

# ─── bucketing, the gate, inputs (Python) ───────────────────────────────────

corpus_py() {
  python3 -I - "$@" <<'EOF'
import csv, json, os, re, sys

SAME = "same plan"
DIFF = "planned with differences"
REFUSED = "refused by oxid (tofu plans)"
REFUSED_FIRST = "refused by oxid (tofu then fails: env/API/input)"
REFUSED_BOTH = "refused by both (config needs newer Terraform than tofu 1.11)"
FAILED = "failed in both"
OXID_ONLY = "oxid plans, tofu fails"
CRASH = "oxid crash, panic or hang"
PLANNED = (SAME, DIFF)

# Section 1 of design 0007; hard gates for stable (section 17, decision 10).
MAX_REFUSED, MIN_TARGET_PLANS, MIN_SAME_GAIN = 5, 20, 10
BASELINE_MIN_SAME = 57  # the 0.9.0 run of 2026-12-21

def exits(s):
    t, o = s.split("/")
    return int(t), int(o)

def bucket(r):
    """r: a raw row (see run_case). Bucket names are those of the 2026-12-21 run."""
    if "p" in r["flags"]:
        return CRASH
    t_plan, o_plan = exits(r["plan"])
    if t_plan == 0 and o_plan == 0:
        return SAME if r["text"] == "match" and r["json"] == "match" else DIFF
    if t_plan == 0:
        return REFUSED
    if o_plan == 0:
        return OXID_ONLY
    if "r" in r["flags"]:  # both fail, and oxid's error is one of its refusals
        return REFUSED_BOTH if "n" in r["flags"] else REFUSED_FIRST
    return FAILED

def read(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))

def gate(cases_path, base_path, res_path):
    cases = read(cases_path)
    base = {r["case"]: r["bucket"] for r in read(base_path)}
    res = {r["case"]: r["bucket"] for r in read(res_path)}
    names = {c["case"] for c in cases}
    fail = []
    for label, got in (("baseline", base), ("results", res)):
        if set(got) != names:
            fail.append(f"{label} does not cover the case list: missing {sorted(names - set(got))[:5]}, "
                        f"extra {sorted(set(got) - names)[:5]}")
    # 0.9.1 only fixes 0.9.0 bugs: a baseline below 0.9.0's 57 same plans is a flaky run
    # (a registry or network failure), and it would make the thresholds below easier.
    if sum(1 for b in base.values() if b == SAME) < BASELINE_MIN_SAME:
        fail.append(f"baseline has fewer than {BASELINE_MIN_SAME} same plans: rerun it")
    if fail:
        print("\n".join("FAIL " + f for f in fail)); return 1
    count = lambda d, *bs: sum(1 for b in d.values() if b in bs)
    refused = count(res, REFUSED, REFUSED_FIRST)
    targets = [c["case"] for c in cases if c["target"] == "1"]
    target_plans = sum(1 for c in targets if res[c] in PLANNED)
    same_base, same_res = count(base, SAME), count(res, SAME)
    lost = sorted(c for c in names if base[c] == SAME and res[c] != SAME)
    crashes = sorted(c for c in names if res[c] == CRASH)
    checks = [
        (refused <= MAX_REFUSED, f"refused by oxid: {refused} (at most {MAX_REFUSED})"),
        (target_plans >= MIN_TARGET_PLANS,
         f"targeted configurations that plan: {target_plans} of {len(targets)} (at least {MIN_TARGET_PLANS})"),
        (same_res >= same_base + MIN_SAME_GAIN,
         f"same plan as OpenTofu: {same_res} (baseline {same_base}, at least {same_base + MIN_SAME_GAIN})"),
        (not lost, f"matched on the baseline and no longer: {len(lost)} {lost}"),
        (not crashes, f"crash, panic or hang: {len(crashes)} {crashes}"),
    ]
    for ok, text in checks:
        print(("ok   " if ok else "FAIL ") + text)
    changed = sorted(c for c in names if base[c] != res[c])
    print(f"\nChanged bucket since the baseline ({len(changed)}); each newly differing or failing one "
          "needs a fix or a release-notes row (section 10.6):")
    for c in changed:
        print(f"  {c}: {base[c]} -> {res[c]}")
    print("\nNot automated: wrong value without an error (P0, gate 0). Read every "
          f"'{DIFF}' diff by hand (plan.diff, json.diff in each case's work directory).")
    return 0 if all(ok for ok, _ in checks) else 1

def check(cases_path, base_path, res_path):
    """The weekly check (.github/workflows/corpus.yml): BASE is tests/e2e/corpus-baseline.csv."""
    names = {c["case"] for c in read(cases_path)}
    base = {r["case"]: r["bucket"] for r in read(base_path)}
    res = {r["case"]: r["bucket"] for r in read(res_path)}
    fail = [f"{label} does not cover the case list: missing {sorted(names - set(got))[:5]}"
            for label, got in (("baseline", base), ("results", res)) if names - set(got)]
    if fail:
        print("\n".join("FAIL " + f for f in fail)); return 1
    same_base = sum(1 for c in names if base[c] == SAME)
    same_res = sum(1 for c in names if res[c] == SAME)
    lost = sorted(c for c in names if base[c] == SAME and res[c] != SAME)
    crashes = sorted(c for c in names if res[c] == CRASH)
    checks = [
        (same_res >= same_base, f"same plan as OpenTofu: {same_res} (baseline {same_base})"),
        (not lost, f"matched on the baseline and no longer: {len(lost)} {lost}"),
        (not crashes, f"crash, panic or hang: {len(crashes)} {crashes}"),
    ]
    for ok, text in checks:
        print(("ok   " if ok else "FAIL ") + text)
    for c in sorted(c for c in names if base[c] != res[c]):
        print(f"  {c}: {base[c]} -> {res[c]}")
    return 0 if all(ok for ok, _ in checks) else 1

def summarize(cases_path, raw_path, out_path):
    raw = {r["case"]: r for r in read(raw_path)}
    rows = []
    for c in read(cases_path):
        r = raw.get(c["case"])
        if r is None:
            continue
        r["bucket"] = bucket(r)
        rows.append(r)
    fields = ["case", "init", "validate", "plan", "show", "modules", "text", "json", "flags",
              "bucket", "oxid_error"]
    with open(out_path, "w", newline="") as f:
        w = csv.DictWriter(f, fields, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    print("| case | init t/o | validate t/o | plan t/o | modules.json | plan | plan JSON | bucket |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for r in rows:
        print(f"| {r['case']} | {r['init']} | {r['validate']} | {r['plan']} | {r['modules']} | "
              f"{r['text']} | {r['json']} | {r['bucket']} |")
    print()
    for b in (SAME, DIFF, REFUSED, REFUSED_FIRST, REFUSED_BOTH, FAILED, OXID_ONLY, CRASH):
        print(f"{sum(1 for r in rows if r['bucket'] == b):4d}  {b}")
    print(f"{len(rows):4d}  total")

# Placeholders for required root variables, by type and name.
# shortcut: a regex reader of `variable` blocks, not an HCL parser (a brace inside a trailing
# comment confuses it); enough for example roots, replace with `oxid` output if one gets wrong.
def placeholders(d, skip_file):
    skip = set()
    if skip_file and os.path.exists(skip_file):
        skip = set(re.findall(r"(?m)^\s*([A-Za-z_][\w-]*)\s*=", open(skip_file).read()))
    out = {}
    for name in sorted(os.listdir(d)):
        p = os.path.join(d, name)
        if name.endswith(".tf.json"):
            try:
                vs = json.load(open(p)).get("variable", {})
            except ValueError:
                continue
            for k, v in (vs.items() if isinstance(vs, dict) else []):
                if isinstance(v, dict) and "default" not in v and k not in skip:
                    out[k] = fake(k, str(v.get("type", "")))
        elif name.endswith(".tf"):
            for k, body in var_blocks(open(p, errors="replace").read()):
                top = top_level(body)
                if not re.search(r"(?m)^\s*default\s*=", top) and k not in skip:
                    m = re.search(r"(?m)^\s*type\s*=\s*(\S+)", top)
                    out[k] = fake(k, m.group(1) if m else "")
    return out

def var_blocks(t):
    t = re.sub(r"(?m)^\s*(#|//).*$", "", t)
    for m in re.finditer(r'(?m)^\s*variable\s+"([^"]+)"\s*\{', t):
        depth, i = 1, m.end()
        while i < len(t) and depth:
            depth += {"{": 1, "}": -1}.get(t[i], 0)
            i += 1
        yield m.group(1), t[m.end():i - 1]

def top_level(body):
    keep, depth = [], 0
    for ch in body:
        if depth == 0:
            keep.append(ch)
        depth += {"{": 1, "}": -1, "(": 1, ")": -1, "[": 1, "]": -1}.get(ch, 0)
    return "".join(keep)

def fake(name, typ):
    n, t = name.lower(), typ.replace(" ", "")
    if t.startswith("number"):
        return 1
    if t.startswith("bool"):
        return False
    if t.startswith(("list", "set", "tuple")):
        return []
    if t.startswith(("map", "object")):
        return {}
    for key, val in (("cidr", "10.0.0.0/16"), ("email", "oxid-corpus@example.com"),
                     ("domain", "example.com"), ("region", "eu-west-1"),
                     ("billing_account", "000000-000000-000000"), ("org_id", "000000000000"),
                     ("folder_id", "000000000000"), ("project", "oxid-corpus-project"),
                     ("subscription_id", "00000000-0000-0000-0000-000000000000"),
                     ("tenant_id", "00000000-0000-0000-0000-000000000000")):
        if key in n:
            return val
    return "oxid-corpus"

# What the stub must know about a case (its module and the modules init installed): a
# hosted zone for each domain name, and an image for each aws_ami name_regex.
def scan(d):
    found = set()
    for root, _, files in os.walk(d):
        for f in files:
            if not f.endswith((".tf", ".tfvars", ".tf.json")):
                continue
            t = open(os.path.join(root, f), errors="replace").read()
            found |= {"zone " + z for z in re.findall(
                r'"((?:[a-z0-9-]+\.)+(?:com|net|org|io|dev|cloud|app|xyz|info|co|ai|sh))"', t)}
            for rx in re.findall(r'name_regex\s*=\s*"((?:[^"\\]|\\.)*)"', t):
                rx = rx.replace('\\"', '"').replace("\\\\", "\\")
                name = ami_name(rx)
                if name:
                    found.add("ami " + name)
    return sorted(found)

# A name a name_regex matches, for the usual AMI patterns; None when the guess does not match.
def ami_name(rx):
    s = rx.lstrip("^").rstrip("$")
    s = re.sub(r"\\d[+*]?|\[0-9\][+*]?|\\d\{\d+(,\d*)?\}", "1", s)
    s = re.sub(r"\.[*+]", "2025", s)
    s = re.sub(r"\((?:\?:)?([^|()]*)\|[^()]*\)", r"\1", s)
    s = re.sub(r"\\(.)", r"\1", s)
    try:
        return s if re.search(rx, s) else None
    except re.error:
        return None

BASELINES = {"1.11": "corpus-baseline.csv", "1.12": "corpus-baseline-1.12.csv"}

def baseline_for(reference, d):
    """The baseline file of CORPUS_REFERENCE (1.11.5, 1.12.x or 1.12.16)."""
    m = re.fullmatch(r"1\.(11|12)\.(\d+|x)", reference)
    if not m or (m.group(1) == "11" and m.group(2) != "5"):
        raise SystemExit(f"CORPUS_REFERENCE={reference}: 1.11.5 or 1.12.x")
    return os.path.join(d, BASELINES["1." + m.group(1)])

def reference_matches(reference, version_text):
    """Whether `tofu version`'s first line is CORPUS_REFERENCE's version."""
    want = re.escape(reference).replace(r"x", r"\d+")
    return re.fullmatch(rf"OpenTofu v{want}", version_text.strip()) is not None

def selftest(d):
    assert baseline_for("1.11.5", d).endswith("/corpus-baseline.csv")
    assert baseline_for("1.12.x", d).endswith("/corpus-baseline-1.12.csv")
    assert baseline_for("1.12.16", d).endswith("/corpus-baseline-1.12.csv")
    for bad in ("1.11.4", "1.13.0", "1.12", "x"):
        try:
            baseline_for(bad, d)
        except SystemExit:
            continue
        raise AssertionError(f"{bad} has no baseline")
    assert reference_matches("1.12.x", "OpenTofu v1.12.16")
    assert reference_matches("1.12.16", "OpenTofu v1.12.16")
    assert not reference_matches("1.12.16", "OpenTofu v1.12.1")
    assert not reference_matches("1.11.5", "OpenTofu v1.12.16")
    assert os.path.isfile(baseline_for("1.11.5", d)) and os.path.isfile(baseline_for("1.12.x", d)), \
        "each reference has its baseline committed"
    def raw(case, plan, text="match", js="match", flags=""):
        return {"case": case, "plan": plan, "text": text, "json": js, "flags": flags}
    expect = [
        (raw("a", "0/0"), SAME), (raw("b", "0/0", text="DIFF (3 lines)"), DIFF),
        (raw("c", "0/0", js="exit tofu 0 oxid 1"), DIFF), (raw("d", "0/1"), REFUSED),
        (raw("e", "1/1", flags="r"), REFUSED_FIRST), (raw("f", "1/1", flags="rn"), REFUSED_BOTH),
        (raw("g", "1/1"), FAILED), (raw("h", "1/0"), OXID_ONLY), (raw("i", "0/124", flags="p"), CRASH),
    ]
    for r, want in expect:
        assert bucket(r) == want, (r, bucket(r), want)
    import tempfile
    tmp = tempfile.mkdtemp()
    def write(name, rows, fields):
        p = os.path.join(tmp, name)
        with open(p, "w", newline="") as f:
            w = csv.DictWriter(f, fields, extrasaction="ignore"); w.writeheader(); w.writerows(rows)
        return p
    names = [f"c{i:02d}" for i in range(100)]
    cases = write("cases.csv", [{"case": c, "target": "1" if i < 23 else ""} for i, c in enumerate(names)],
                  ["case", "target"])
    # baseline: the 23 targets refused, 60 same plan, the rest failing in both
    b = {c: REFUSED if i < 23 else SAME if i < 83 else FAILED for i, c in enumerate(names)}
    good = dict(b)
    for i, c in enumerate(names):
        good[c] = SAME if i < 15 or 23 <= i < 83 else DIFF if i < 21 else good[c]  # 21 plan, 15+60 same
    def run(res, base=None, fn=gate):
        out = os.path.join(tmp, "out.txt")
        bp = write("base.csv", [{"case": c, "bucket": v} for c, v in (base or b).items()], ["case", "bucket"])
        rp = write("res.csv", [{"case": c, "bucket": v} for c, v in res.items()], ["case", "bucket"])
        old, sys.stdout = sys.stdout, open(out, "w")
        try:
            return fn(cases, bp, rp)
        finally:
            sys.stdout.close(); sys.stdout = old
    assert run(good) == 0, "a release that meets every threshold passes"
    assert run({**good, "c23": DIFF}) == 1, "a baseline match that stops matching fails"
    assert run({**good, "c90": CRASH}) == 1, "a crash fails"
    few = {**good, **{c: REFUSED for c in names[15:21]}}
    assert run(few) == 1, "too few targets planning (and too many refused) fails"
    assert run({c: v for c, v in good.items() if c != "c99"}) == 1, "a partial run cannot be gated"
    assert run({**good, **{c: SAME for c in names[15:17]}}) == 0
    assert run({**good, **{c: DIFF for c in names[10:15]}}) == 0, "a same-plan gain of exactly 10 passes"
    assert run({**good, **{c: DIFF for c in names[9:15]}}) == 1, "a same-plan gain below 10 fails"
    flaky = {**b, **{c: FAILED for c in names[23:27]}}  # 56 same plans
    assert run({**good, **{c: SAME for c in names[15:21]}}, flaky) == 1, "a flaky baseline cannot be gated"
    # A plan-text-only divergence (plan JSON the same, human plan not) is not a same plan, and a
    # baseline match that diverges so fails both the gate and the weekly check.
    text_only = bucket(raw("c30", "0/0", text="DIFF (1 lines)"))
    assert text_only == DIFF, text_only
    assert run({**good, "c30": text_only}) == 1, "a plan-text-only divergence fails the gate"
    assert run(good, fn=check) == 0, "the weekly check passes on a run as good as its baseline"
    assert run(b, good, fn=check) == 1, "fewer same plans than the baseline fail the weekly check"
    assert run({**good, "c30": text_only}, good, fn=check) == 1, \
        "a plan-text-only divergence fails the weekly check"
    assert run({**good, "c90": CRASH}, fn=check) == 1, "a crash fails the weekly check"
    assert run(good, {c: v for c, v in good.items() if c != "c99"}, fn=check) == 1, \
        "a case without a baseline row fails the weekly check"
    d = os.path.join(tmp, "ex"); os.mkdir(d)
    open(os.path.join(d, "variables.tf"), "w").write(
        'variable "name" {}\nvariable "n" {\n  type = number\n}\n'
        'variable "o" {\n  type = object({ a = string })\n  validation {\n    condition = true\n  }\n}\n'
        'variable "d" {\n  type    = string\n  default = "x"\n}\n'
        '# variable "commented" {}\nvariable "vpc_cidr" {\n  type = string\n}\n')
    open(os.path.join(d, "fixtures.tfvars"), "w").write('n = 2\n')
    got = placeholders(d, os.path.join(d, "fixtures.tfvars"))
    assert got == {"name": "oxid-corpus", "o": {}, "vpc_cidr": "10.0.0.0/16"}, got
    for rx in ("^al2023-ami-2023.*-x86_64", "amzn2-ami-hvm-.*-x86_64-gp2$", r"^ubuntu/images/hvm-ssd/ubuntu-\d+.\d+-amd64",
               "^Windows_Server-2022-English-(Full|Core)-Base"):
        assert ami_name(rx) and re.search(rx, ami_name(rx)), (rx, ami_name(rx))
    print("selftest ok")

cmd = sys.argv[1]
if cmd == "gate":
    sys.exit(gate(*sys.argv[2:5]))
elif cmd == "check":
    sys.exit(check(*sys.argv[2:5]))
elif cmd == "summarize":
    summarize(*sys.argv[2:5])
elif cmd == "placeholders":
    json.dump(placeholders(sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else ""), sys.stdout, indent=1)
elif cmd == "scan":
    print("\n".join(scan(sys.argv[2])))
elif cmd == "selftest":
    selftest(sys.argv[2])
elif cmd == "baseline":
    print(baseline_for(sys.argv[3], sys.argv[2]))
elif cmd == "reference-ok":
    sys.exit(0 if reference_matches(sys.argv[2], sys.argv[3]) else 1)
EOF
}

CORPUS_REFERENCE=${CORPUS_REFERENCE:-1.11.5}
case "${1:-}" in
  gate)
    [ $# = 3 ] || { echo "usage: $0 gate BASELINE_RESULTS RESULTS" >&2; exit 2; }
    corpus_py gate "$CASES_FILE" "$2" "$3"; exit $? ;;
  check)
    [ $# = 2 ] || [ $# = 3 ] || { echo "usage: $0 check RESULTS [BASELINE]" >&2; exit 2; }
    base=${3:-$(corpus_py baseline "$REPO/tests/e2e" "$CORPUS_REFERENCE")} || exit 2
    corpus_py check "$CASES_FILE" "$base" "$2"; exit $? ;;
  selftest)
    corpus_py selftest "$REPO/tests/e2e"; exit $? ;;
esac

# reference_gaps: the plan JSON (stdin) without what the reference writes and oxid does not yet,
# a documented gap: OpenTofu 1.12's resource identity (#137): `identity` and
# `identity_schema_version` of a resource (an object with address and mode), `after_identity`
# and `before_identity` of a change. Unchanged for 1.11.
reference_gaps() {
  case "$CORPUS_REFERENCE" in
    1.12.*) jq 'walk(if type == "object" and has("address") and has("mode")
                     then del(.identity, .identity_schema_version) else . end
                   | if type == "object" and has("actions")
                     then del(.after_identity, .before_identity) else . end)' ;;
    *) cat ;;
  esac
}

# ─── one case, in two phases (each run by xargs, in its own process) ────────
# init: every case, one at a time (provider caches are not safe for concurrent installs, and
# the stub's answers, from every case's scan, are complete before any plan starts).
# plan: CORPUS_JOBS cases at a time.

# run <dir> <log> <cmd...>: exit status of cmd in dir (124 for a timeout), output to log.
run() {
  local d=$1 log=$2 s; shift 2
  (cd "$d" && "${TMO[@]}" "$@") < /dev/null > "$log" 2>&1; s=$?
  [ "$s" = 142 ] && s=124  # perl's alarm: SIGALRM
  echo "$s"
}
same() {
  if diff -u "$1" "$2" > "$3"; then echo match; else echo "DIFF ($(grep -c '^[-+][^-+]' "$3") lines)"; fi
}
if command -v timeout > /dev/null; then TMO=(timeout "${CORPUS_TIMEOUT:-1200}")
else TMO=(perl -e 'alarm shift; exec @ARGV or exit 127' "${CORPUS_TIMEOUT:-1200}"); fi
# A `local` case is a fixture of tests/e2e/corpus-local/ (its example column), no download.
src_dir() { if [ "$1" = local ]; then echo "$REPO/tests/e2e/corpus-local"; else echo "$SRC/$(echo "$1" | tr / _)@$2"; fi; }
clone_tree() { cp -cR "$1" "$2" 2> /dev/null || { rm -rf "$2"; cp -R "$1" "$2"; }; }

case_dirs() {
  IFS=, read -r _ module version example _ < <(grep "^$c," "$CASES_FILE")
  w="$ROOT/$c"; t="$w/tofu/$example"; o="$w/oxid/$example"
}

init_case() {
  local c=$1 module version example w t o t_init o_init modules
  case_dirs; mkdir -p "$w"
  clone_tree "$(src_dir "$module" "$version")" "$w/tofu"; clone_tree "$(src_dir "$module" "$version")" "$w/oxid"
  # No raw.csv: the summary counts the case as not finished, which fails the gate.
  [ -d "$t" ] || { echo "[$c] no directory $example in $module $version" >&2; return; }
  for d in "$t" "$o"; do
    for fx in "$d"/fixtures.*.tfvars; do [ -f "$fx" ] && cp "$fx" "$d/fixtures.auto.tfvars"; break; done
    corpus_py placeholders "$d" "$d/fixtures.auto.tfvars" > "$d/zz_corpus.auto.tfvars.json"
  done
  mkdir -p "$o/.oxid"; ln -s "$CACHE" "$o/.oxid/providers"
  echo "[$c] $w" >&2

  # A failed init is retried once: module and provider downloads cross the network, and a
  # flaky baseline would make the gate easier.
  t_init=$(run "$t" "$w/tofu.init.log" "${TOFU[@]}" init -input=false -no-color)
  [ "$t_init" = 0 ] || t_init=$(run "$t" "$w/tofu.init.log" "${TOFU[@]}" init -input=false -no-color)
  [ -f "$t/.terraform.lock.hcl" ] && cp "$t/.terraform.lock.hcl" "$o/"
  o_init=$(run "$o" "$w/oxid.init.log" "$OXID_BIN" init)
  [ "$o_init" = 0 ] || o_init=$(run "$o" "$w/oxid.init.log" "$OXID_BIN" init)
  corpus_py scan "$w/tofu" >> "$ROOT/scan.txt"
  manifest "$t/.terraform/modules/modules.json" > "$w/tofu.modules.json"
  manifest "$o/.terraform/modules/modules.json" > "$w/oxid.modules.json"
  modules=$(same "$w/tofu.modules.json" "$w/oxid.modules.json" "$w/modules.diff")
  echo "$t_init $o_init $modules" > "$w/init.txt"
}

plan_case() {
  local c=$1 module version example w t o t_init o_init t_val o_val t_plan o_plan t_show=- o_show=-
  local modules text=- json=- flags="" err
  case_dirs
  [ -f "$w/init.txt" ] || return  # init_case gave up: no raw.csv
  read -r t_init o_init modules < "$w/init.txt"

  # Past init only the local stub answers: any other request goes to a closed proxy port.
  export HTTPS_PROXY=http://127.0.0.1:9 HTTP_PROXY=http://127.0.0.1:9 NO_PROXY=127.0.0.1,localhost
  t_val=$(run "$t" "$w/tofu.validate.log" "${TOFU[@]}" validate -no-color)
  o_val=$(run "$o" "$w/oxid.validate.log" "$OXID_BIN" validate)
  t_plan=$(run "$t" "$w/tofu.plan.log" "${TOFU[@]}" plan -input=false -no-color -out=p)
  o_plan=$(run "$o" "$w/oxid.plan.log" "$OXID_BIN" plan -input=false -out=p)
  if [ "$t_plan$o_plan" = 00 ]; then
    actions "$w/tofu.plan.log" > "$w/tofu.actions"; actions "$w/oxid.plan.log" > "$w/oxid.actions"
    text=$(same "$w/tofu.actions" "$w/oxid.actions" "$w/plan.diff")
    t_show=0; o_show=0
    (cd "$t" && "${TMO[@]}" "${TOFU[@]}" show -json p) > "$w/tofu.plan.json" 2> "$w/tofu.show.log" || t_show=$?
    (cd "$o" && "${TMO[@]}" "$OXID_BIN" show --json p) > "$w/oxid.plan.json" 2> "$w/oxid.show.log" || o_show=$?
    [ "$o_show" = 142 ] && o_show=124
    normalize "$w/tofu.plan.json" | reference_gaps > "$w/tofu.norm.json"
    normalize "$w/oxid.plan.json" | reference_gaps > "$w/oxid.norm.json"
    json=$(same "$w/tofu.norm.json" "$w/oxid.norm.json" "$w/json.diff")
    [ "$t_show$o_show" = 00 ] || json="exit tofu $t_show oxid $o_show"
  fi

  # r: oxid refused a construct; n: tofu says the configuration needs a newer version;
  # p: oxid panicked, was killed by a signal or timed out.
  grep -qE 'not supported|unknown top-level block type' "$w"/oxid.*.log && flags+=r
  grep -qE 'Unsupported OpenTofu Core version|only allowed in the root module' "$w"/tofu.*.log && flags+=n
  grep -q 'panicked at' "$w"/oxid.*.log && flags+=p
  for s in "$o_init" "$o_val" "$o_plan" "$o_show"; do
    [ "$s" != - ] && [ "$s" -ge 124 ] && [[ $flags != *p* ]] && flags+=p
  done
  err=$(grep -h -m1 -A3 '^Error' "$w/oxid.plan.log" 2> /dev/null | tr '\n,"' '   ' | cut -c1-240)
  echo "$c,$t_init/$o_init,$t_val/$o_val,$t_plan/$o_plan,$t_show/$o_show,$modules,$text,$json,$flags,\"$err\"" \
    > "$w/raw.csv"
}

if [ "${1:-}" = __init ] || [ "${1:-}" = __plan ]; then
  TOFU=(env "TF_CLI_CONFIG_FILE=$ROOT/tofu.tfrc" "TF_PLUGIN_CACHE_DIR=$TOFU_PLUGINS" "$TOFU_BIN")
  if [ "$1" = __init ]; then init_case "$2"; else plan_case "$2"; fi
  exit 0
fi

# ─── setup ──────────────────────────────────────────────────────────────────

OXID_BIN=${OXID_BIN:-$REPO/target/release/oxid}
OXID_BIN=$(cd "$(dirname "$OXID_BIN")" && pwd)/$(basename "$OXID_BIN")
TOFU_BIN=${TOFU_BIN:-tofu}
CACHE=${E2E_PROVIDER_CACHE:-$HOME/.cache/oxid-e2e/providers}
TOFU_PLUGINS=${TOFU_PLUGIN_CACHE:-$HOME/.cache/oxid-e2e/tofu-plugins}
SRC=${CORPUS_SRC:-$HOME/.cache/oxid-e2e/corpus-src}
JOBS=${CORPUS_JOBS:-2}
[ -x "$OXID_BIN" ] || { echo "oxid binary not found: $OXID_BIN" >&2; exit 2; }
command -v "$TOFU_BIN" > /dev/null || { echo "tofu not found: $TOFU_BIN" >&2; exit 2; }
corpus_py baseline "$REPO/tests/e2e" "$CORPUS_REFERENCE" > /dev/null || exit 2
corpus_py reference-ok "$CORPUS_REFERENCE" "$("$TOFU_BIN" version | head -1)" ||
  { echo "TOFU_BIN is $("$TOFU_BIN" version | head -1), not CORPUS_REFERENCE=$CORPUS_REFERENCE" >&2; exit 2; }
for tool in jq git curl python3 perl; do
  command -v "$tool" > /dev/null || { echo "corpus.sh needs $tool" >&2; exit 2; }
done
if [ $# -gt 0 ]; then CASES="$*"; else CASES=$(tail -n +2 "$CASES_FILE" | cut -d, -f1); fi
for c in $CASES; do grep -q "^$c," "$CASES_FILE" || { echo "no case $c" >&2; exit 2; }; done
mkdir -p "$CACHE" "$TOFU_PLUGINS" "$SRC"

# Module sources: each module repository at its pinned commit, fetched once. OpenTofu's registry
# download endpoint names the repository and commit (`git::https://...?ref=<sha>`); a case
# whose module is owner/repo pins a GitHub commit directly.
for mv in $(for c in $CASES; do grep "^$c," "$CASES_FILE" | cut -d, -f2,3; done | sort -u); do
  module=${mv%,*}; version=${mv#*,}; d=$(src_dir "$module" "$version")
  [ "$module" = local ] || [ -f "$d/.corpus-fetched" ] && continue
  if [ "$(echo "$module" | tr -cd / | wc -c)" -eq 2 ]; then
    get=$(curl -fsS "https://registry.opentofu.org/v1/modules/$module/$version/download" |
      jq -r '.location // empty' | sed -n 's/^git::\(.*\)/\1/p')
    url=${get%%\?ref=*}; ref=${get##*\?ref=}
  else
    url="https://github.com/$module"; ref=$version
  fi
  [ -n "${url:-}" ] && [ -n "${ref:-}" ] || { echo "cannot resolve $module $version" >&2; exit 2; }
  echo "fetch $module $version ($ref)" >&2
  rm -rf "$d"; mkdir -p "$d"
  if (cd "$d" && git init -q && git fetch -q --depth 1 "$url" "$ref" && git checkout -q FETCH_HEAD); then
    rm -rf "$d/.git"; touch "$d/.corpus-fetched"
  else
    echo "fetch failed: $module $version (a partial corpus cannot be gated)" >&2; exit 2
  fi
done

# A short path: provider sockets live under it, and a Unix socket path holds about 100 bytes.
ROOT=$(mktemp -d /tmp/oxid-corpus.XXXXXX)
export TMPDIR=$ROOT
# Nothing real reaches the tools: no credentials, profiles, CLI configs or oxid database.
for v in $(compgen -e); do
  case $v in
    OXID_BIN) ;;
    AWS_* | GOOGLE_* | CLOUDSDK_* | ARM_* | AZURE_* | TF_* | OXID_*) unset "$v" ;;
  esac
done
mkdir -p "$ROOT/home"
export HOME=$ROOT/home NO_COLOR=1 TF_IN_AUTOMATION=1 CHECKPOINT_DISABLE=1
# Agent mode stays off here, even when an agent runs this script (design 0008, 12.2).
export OXID_AGENT_DETECT=0
unset OXID_AGENT_ID
: > "$ROOT/empty.tfrc"; export TF_CLI_CONFIG_FILE=$ROOT/empty.tfrc
echo 'plugin_cache_may_break_dependency_lock_file = true' > "$ROOT/tofu.tfrc"
export AWS_ACCESS_KEY_ID=AKIAOXIDCORPUS000000 AWS_SECRET_ACCESS_KEY=oxid-corpus-fake-secret
export AWS_REGION=eu-west-1 AWS_DEFAULT_REGION=eu-west-1
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null AWS_EC2_METADATA_DISABLED=true
export GOOGLE_OAUTH_ACCESS_TOKEN=oxid-corpus-fake-token CLOUDSDK_CONFIG=$ROOT/gcloud
export ARM_CLIENT_ID=00000000-0000-0000-0000-000000000001 ARM_CLIENT_SECRET=oxid-corpus-fake
export ARM_TENANT_ID=00000000-0000-0000-0000-000000000002
export ARM_SUBSCRIPTION_ID=00000000-0000-0000-0000-000000000003
export ARM_RESOURCE_PROVIDER_REGISTRATIONS=none ARM_USE_CLI=false
: > "$ROOT/scan.txt"

# ─── the AWS stub: the read calls the corpus's data sources and providers make ───
STUB_PORT=$(python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')
python3 -I - "$STUB_PORT" "$ROOT/scan.txt" <<'EOF' > "$ROOT/stub.log" 2>&1 &
import base64, fnmatch, hashlib, http.server, json, re, sys, urllib.parse
ACCT = "123456789012"
EC2NS = "http://ec2.amazonaws.com/doc/2016-11-15/"
def scanned(kind):
    return sorted({l.split(" ", 1)[1].strip() for l in open(sys.argv[2]) if l.startswith(kind + " ")})
def zones():
    names = sorted({n.rstrip(".") for n in scanned("zone")})
    return [(n, "Z" + hashlib.sha1(n.encode()).hexdigest()[:12].upper()) for n in names]
def zone_xml(n, i):
    return (f"<HostedZone><Id>/hostedzone/{i}</Id><Name>{n}.</Name><CallerReference>oxid</CallerReference>"
            "<Config><PrivateZone>false</PrivateZone></Config><ResourceRecordSetCount>2</ResourceRecordSetCount></HostedZone>")
def ec2(action, inner):
    return f'<{action}Response xmlns="{EC2NS}"><requestId>0</requestId>{inner}</{action}Response>'.encode()
def items(xs):
    return "".join(f"<item>{x}</item>" for x in xs)
def query_param(q, prefix, want):
    # Filter.N.Name == want -> Filter.N.Value.1
    for k, v in q.items():
        m = re.fullmatch(prefix + r"\.(\d+)\.Name", k)
        if m and v[0] == want:
            return q.get(f"{prefix}.{m.group(1)}.Value.1", [""])[0]
    return ""
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass
    def reply(self, code, ctype, body):
        self.send_response(code); self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def region(self):
        m = re.search(r"Credential=[^/]+/\d+/([^/]+)/", self.headers.get("Authorization", ""))
        return m.group(1) if m else "eu-west-1"
    def miss(self, what):
        print("not stubbed:", what, flush=True)
        if self.headers.get("X-Amz-Target"):
            return self.reply(400, "application/x-amz-json-1.1",
                              json.dumps({"__type": "NotStubbed", "message": what}).encode())
        self.reply(400, "text/xml", b"<ErrorResponse><Error><Code>NotStubbed</Code></Error></ErrorResponse>")
    def do_GET(self):
        p = urllib.parse.urlparse(self.path).path
        if p.startswith("/2013-04-01/hostedzone"):
            zs = zones()
            zid = p.rsplit("/", 1)[-1]
            ns = 'xmlns="https://route53.amazonaws.com/doc/2013-04-01/"'
            if p.rstrip("/") == "/2013-04-01/hostedzone":
                body = (f"<ListHostedZonesResponse {ns}><HostedZones>{''.join(zone_xml(n, i) for n, i in zs)}"
                        "</HostedZones><IsTruncated>false</IsTruncated><MaxItems>100</MaxItems></ListHostedZonesResponse>")
                return self.reply(200, "text/xml", body.encode())
            for n, i in zs:
                if i == zid:
                    body = (f"<GetHostedZoneResponse {ns}>{zone_xml(n, i)}<DelegationSet><NameServers>"
                            "<NameServer>ns-1.awsdns-00.com</NameServer></NameServers></DelegationSet></GetHostedZoneResponse>")
                    return self.reply(200, "text/xml", body.encode())
        if p.startswith("/2013-04-01/tags/hostedzone/"):
            zid = p.rsplit("/", 1)[-1]
            body = ('<ListTagsForResourceResponse xmlns="https://route53.amazonaws.com/doc/2013-04-01/">'
                    f"<ResourceTagSet><ResourceType>hostedzone</ResourceType><ResourceId>{zid}</ResourceId><Tags/>"
                    "</ResourceTagSet></ListTagsForResourceResponse>")
            return self.reply(200, "text/xml", body.encode())
        if p == "/" and "/s3/" in self.headers.get("Authorization", ""):
            return self.reply(200, "application/xml",
                              b'<ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>0</ID>'
                              b"<DisplayName>oxid</DisplayName></Owner><Buckets></Buckets></ListAllMyBucketsResult>")
        self.miss("GET " + p)
    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        target = self.headers.get("X-Amz-Target", "")
        r = self.region()
        if target:
            req = json.loads(raw or b"{}")
            op = target.rsplit(".", 1)[-1]
            ok = lambda v: self.reply(200, "application/x-amz-json-1.1", json.dumps(v).encode())
            if op == "GetParameter":
                n = req["Name"]
                v = "1.33.0-20250101" if n.endswith("release_version") else "ami-0123456789abcdef0"
                return ok({"Parameter": {"Name": n, "Type": "String", "Value": v, "Version": 1, "DataType": "text",
                                         "ARN": f"arn:aws:ssm:{r}::parameter{n}"}})
            tok = base64.b64encode(b"AWS:oxid-corpus-fake").decode()
            if target.startswith("AmazonEC2ContainerRegistry") and op == "GetAuthorizationToken":
                return ok({"authorizationData": [{"authorizationToken": tok, "expiresAt": 4070908800,
                                                  "proxyEndpoint": f"https://{ACCT}.dkr.ecr.{r}.amazonaws.com"}]})
            if target.startswith("SpencerFrontendService") and op == "GetAuthorizationToken":
                return ok({"authorizationData": {"authorizationToken": tok, "expiresAt": 4070908800}})
            if op == "ValidateStateMachineDefinition":
                return ok({"result": "OK", "diagnostics": []})
            if op == "DescribeEventBus":
                n = req.get("Name") or "default"
                return ok({"Name": n, "Arn": f"arn:aws:events:{r}:{ACCT}:event-bus/{n}"})
            if op == "DescribeOrganization":
                return ok({"Organization": {"Id": "o-oxidcorpus0", "FeatureSet": "ALL", "MasterAccountId": ACCT,
                                            "Arn": f"arn:aws:organizations::{ACCT}:organization/o-oxidcorpus0",
                                            "MasterAccountArn": f"arn:aws:organizations::{ACCT}:account/o-oxidcorpus0/{ACCT}",
                                            "MasterAccountEmail": "oxid-corpus@example.com"}})
            if op == "ListReleaseLabels":
                return ok({"ReleaseLabels": ["emr-7.5.0"]})
            if op == "DescribeLimits":
                return ok({"ShardLimit": 500, "OpenShardCount": 0, "OnDemandStreamCount": 0,
                           "OnDemandStreamCountLimit": 50})
            return self.miss(target)
        q = urllib.parse.parse_qs(raw.decode())
        a = q.get("Action", [""])[0]
        sts = 'xmlns="https://sts.amazonaws.com/doc/2011-06-15/"'
        meta = "<ResponseMetadata><RequestId>0</RequestId></ResponseMetadata>"
        xml = lambda s: self.reply(200, "text/xml", s.encode() if isinstance(s, str) else s)
        if a == "GetCallerIdentity":
            return xml(f"<GetCallerIdentityResponse {sts}><GetCallerIdentityResult><Arn>arn:aws:iam::{ACCT}:user/oxid-corpus</Arn>"
                       f"<UserId>AIDAOXIDCORPUS0000000</UserId><Account>{ACCT}</Account></GetCallerIdentityResult>{meta}"
                       "</GetCallerIdentityResponse>")
        if a == "AssumeRole":
            return xml(f"<AssumeRoleResponse {sts}><AssumeRoleResult><Credentials><AccessKeyId>ASIAOXIDCORPUS000000</AccessKeyId>"
                       "<SecretAccessKey>fake</SecretAccessKey><SessionToken>fake</SessionToken>"
                       "<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials><AssumedRoleUser>"
                       f"<Arn>arn:aws:sts::{ACCT}:assumed-role/oxid/corpus</Arn><AssumedRoleId>AROAOXIDCORPUS:corpus</AssumedRoleId>"
                       f"</AssumedRoleUser></AssumeRoleResult>{meta}</AssumeRoleResponse>")
        azs = [f"{r}{s}" for s in "abc"]
        if a == "DescribeAvailabilityZones":
            return xml(ec2(a, "<availabilityZoneInfo>" + items(
                f"<zoneName>{z}</zoneName><zoneId>{r[:2]}{r.split('-')[1][0]}{r[-1]}-az{i + 1}</zoneId><zoneState>available</zoneState>"
                f"<regionName>{r}</regionName><zoneType>availability-zone</zoneType><groupName>{r}</groupName>"
                f"<optInStatus>opt-in-not-required</optInStatus><networkBorderGroup>{r}</networkBorderGroup><messageSet/>"
                for i, z in enumerate(azs)) + "</availabilityZoneInfo>"))
        if a == "DescribeRegions":
            return xml(ec2(a, "<regionInfo>" + items(
                f"<regionName>{x}</regionName><regionEndpoint>ec2.{x}.amazonaws.com</regionEndpoint>"
                "<optInStatus>opt-in-not-required</optInStatus>"
                for x in sorted({r, "eu-west-1", "us-east-1", "us-west-2"})) + "</regionInfo>"))
        if a == "DescribeImages":
            # One image for the `name` filter (wildcards filled in) and one per name_regex found
            # by scan; the provider applies name_regex itself. shortcut: a regex scan cannot
            # guess finds nothing, in both tools alike.
            pattern = query_param(q, "Filter", "name")
            names = {pattern.replace("*", "20250101").replace("?", "x") or "oxid-corpus-image"} | \
                {n for n in scanned("ami") if not pattern or fnmatch.fnmatchcase(n, pattern)}
            arch = query_param(q, "Filter", "architecture") or "x86_64"
            return xml(ec2(a, "<imagesSet>" + items(
                f"<imageId>ami-{hashlib.sha1(name.encode()).hexdigest()[:17]}</imageId><name>{name}</name>"
                "<imageState>available</imageState>"
                f"<creationDate>2025-01-01T00:00:00.000Z</creationDate><architecture>{arch}</architecture>"
                "<imageType>machine</imageType><rootDeviceType>ebs</rootDeviceType><rootDeviceName>/dev/xvda</rootDeviceName>"
                "<virtualizationType>hvm</virtualizationType><hypervisor>xen</hypervisor><imageOwnerId>137112412989</imageOwnerId>"
                "<isPublic>true</isPublic><blockDeviceMapping><item><deviceName>/dev/xvda</deviceName><ebs>"
                "<snapshotId>snap-0123456789abcdef0</snapshotId><volumeSize>8</volumeSize><deleteOnTermination>true</deleteOnTermination>"
                "<volumeType>gp3</volumeType><encrypted>false</encrypted></ebs></item></blockDeviceMapping>"
                for name in sorted(names)) + "</imagesSet>"))
        if a == "DescribeVpcEndpointServices":
            names = [v[0] for k, v in q.items() if k.startswith("ServiceName.")] or \
                    [query_param(q, "Filter", "service-name") or f"com.amazonaws.{r}.s3"]
            def svc(n):
                kind = "Gateway" if n.rsplit(".", 1)[-1] in ("s3", "dynamodb") else "Interface"
                return (f"<serviceName>{n}</serviceName><serviceId>vpce-svc-0123456789abcdef0</serviceId>"
                        f"<serviceType><item><serviceType>{kind}</serviceType></item></serviceType>"
                        f"<availabilityZoneSet>{items(azs)}</availabilityZoneSet><owner>amazon</owner>"
                        f"<baseEndpointDnsNameSet><item>{n.rsplit('.', 1)[-1]}.{r}.amazonaws.com</item></baseEndpointDnsNameSet>"
                        "<vpcEndpointPolicySupported>true</vpcEndpointPolicySupported><acceptanceRequired>false</acceptanceRequired>"
                        "<managesVpcEndpoints>false</managesVpcEndpoints><supportedIpAddressTypeSet><item>ipv4</item>"
                        "</supportedIpAddressTypeSet>")
            return xml(ec2(a, f"<serviceSet>{items(svc(n) for n in names)}</serviceSet>"
                                  f"<serviceNameSet>{items(names)}</serviceNameSet>"))
        if a == "DescribeVpcs":
            return xml(ec2(a, "<vpcSet>" + items(
                f"<vpcId>vpc-0123456789abcdef0</vpcId><ownerId>{ACCT}</ownerId><state>available</state>"
                "<cidrBlock>172.31.0.0/16</cidrBlock><cidrBlockAssociationSet><item><cidrBlock>172.31.0.0/16</cidrBlock>"
                "<associationId>vpc-cidr-assoc-0123456789abcdef0</associationId><cidrBlockState><state>associated</state>"
                "</cidrBlockState></item></cidrBlockAssociationSet><dhcpOptionsId>dopt-0123456789abcdef0</dhcpOptionsId>"
                "<instanceTenancy>default</instanceTenancy><isDefault>true</isDefault>" for _ in [0]) + "</vpcSet>"))
        if a == "DescribeVpcAttribute":
            at = q.get("Attribute", ["enableDnsSupport"])[0]
            return xml(ec2(a, f"<vpcId>vpc-0123456789abcdef0</vpcId><{at}><value>true</value></{at}>"))
        if a == "DescribeSubnets":
            return xml(ec2(a, "<subnetSet>" + items(
                f"<subnetId>subnet-0{i}23456789abcdef0</subnetId><state>available</state><vpcId>vpc-0123456789abcdef0</vpcId>"
                f"<cidrBlock>172.31.{16 * i}.0/20</cidrBlock><availableIpAddressCount>4091</availableIpAddressCount>"
                f"<availabilityZone>{z}</availabilityZone><defaultForAz>true</defaultForAz>"
                f"<mapPublicIpOnLaunch>true</mapPublicIpOnLaunch><ownerId>{ACCT}</ownerId>"
                f"<subnetArn>arn:aws:ec2:{r}:{ACCT}:subnet/subnet-0{i}23456789abcdef0</subnetArn>"
                "<assignIpv6AddressOnCreation>false</assignIpv6AddressOnCreation><ipv6CidrBlockAssociationSet/>"
                for i, z in enumerate(azs)) + "</subnetSet>"))
        iam = 'xmlns="https://iam.amazonaws.com/doc/2010-05-08/"'
        arn = q.get("PolicyArn", [f"arn:aws:iam::aws:policy/OxidCorpus"])[0]
        if a == "GetPolicy":
            return xml(f"<GetPolicyResponse {iam}><GetPolicyResult><Policy><PolicyName>{arn.rsplit('/', 1)[-1]}</PolicyName>"
                       f"<PolicyId>ANPAOXIDCORPUS0000000</PolicyId><Arn>{arn}</Arn><Path>/</Path><DefaultVersionId>v1</DefaultVersionId>"
                       "<AttachmentCount>0</AttachmentCount><IsAttachable>true</IsAttachable>"
                       "<CreateDate>2020-01-01T00:00:00Z</CreateDate><UpdateDate>2020-01-01T00:00:00Z</UpdateDate>"
                       f"</Policy></GetPolicyResult>{meta}</GetPolicyResponse>")
        if a == "GetPolicyVersion":
            doc = urllib.parse.quote('{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}')
            return xml(f"<GetPolicyVersionResponse {iam}><GetPolicyVersionResult><PolicyVersion><Document>{doc}</Document>"
                       "<VersionId>v1</VersionId><IsDefaultVersion>true</IsDefaultVersion><CreateDate>2020-01-01T00:00:00Z</CreateDate>"
                       f"</PolicyVersion></GetPolicyVersionResult>{meta}</GetPolicyVersionResponse>")
        self.miss("Action=" + a)
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
EOF
STUB_PID=$!
trap 'kill $STUB_PID 2> /dev/null' EXIT
export AWS_ENDPOINT_URL="http://127.0.0.1:$STUB_PORT"

# ─── run, then bucket ───────────────────────────────────────────────────────

export ROOT CASES_FILE OXID_BIN TOFU_BIN TOFU_PLUGINS CACHE SRC CORPUS_TIMEOUT CORPUS_REFERENCE
# shellcheck disable=SC2086  # one case per word
printf '%s\n' $CASES | xargs -n 1 "$SELF" __init
# shellcheck disable=SC2086
printf '%s\n' $CASES | xargs -P "$JOBS" -n 1 "$SELF" __plan

echo "case,init,validate,plan,show,modules,text,json,flags,oxid_error" > "$ROOT/raw.csv"
for c in $CASES; do
  if [ -f "$ROOT/$c/raw.csv" ]; then cat "$ROOT/$c/raw.csv"
  else echo "$c,-/-,-/-,-1/-1,-/-,-,-,-,p,\"harness: the case did not finish\""; fi
done >> "$ROOT/raw.csv"
echo "# corpus ($(date +%Y-%m-%d), $("$OXID_BIN" --version 2>&1 | head -1), $("$TOFU_BIN" version | head -1))"
echo
corpus_py summarize "$CASES_FILE" "$ROOT/raw.csv" "$ROOT/results.csv"
[ -n "${CORPUS_OUT:-}" ] && cp "$ROOT/results.csv" "$CORPUS_OUT"
echo "results: $ROOT/results.csv (per-case logs and diffs next to it)" >&2
