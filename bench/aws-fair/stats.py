#!/usr/bin/env python3
"""Counters and report for bench/aws-fair/run.sh.

  stats.py count <log>               one JSON line: provider RPCs, provider starts, AWS API
                                     calls, throttles, SDK retries, HTTP error responses
  stats.py report <work_dir> <out>   markdown report from <work_dir>/records.tsv + meta.md
  stats.py selfcheck                 assert the parsers on sample lines of both log formats

<log> is a Terraform/OpenTofu TF_LOG_PATH file or Oxid `-v` stderr, both written with
TF_LOG_PROVIDER=trace. Counts come from the provider's own log lines ("Received request"
from terraform-plugin-go, "HTTP Request Sent" from aws-sdk-go-base), so the same code
produces them under every engine. Oxid relays them as JSON, Terraform/OpenTofu as key=value.
"""
import collections
import json
import os
import re
import statistics
import sys

ANSI = re.compile(r"\x1b\[[0-9;]*m")
RPC = re.compile(r'tf_rpc"?[=:]"?([A-Za-z]+)')
REQ_ID = re.compile(r'tf_req_id"?[=:]"?([0-9a-f-]+)')
# aws-sdk-go-base logs no service name; the endpoint host names it (ssm.eu-central-1...,
# iam.amazonaws.com, <bucket>.s3.eu-central-1...).
HOST = re.compile(r'net\.peer\.name"?[=:]\s*"?([^\s",]+)')
SERVICE = re.compile(r"(?:^|\.)([a-z0-9-]+)\.(?:[a-z]{2}-[a-z]+-\d\.)?amazonaws\.com")
METHOD = re.compile(r'rpc\.method"?[=:]\s*"?([A-Za-z0-9]+)')
RECORD = re.compile(r"\d{4}-\d\d-\d\dT")  # Terraform logs multi-line values on continuation lines
STATUS = re.compile(r'http\.status_code"?[=:]\s*"?(\d{3})')
THROTTLE = re.compile(r"Throttl|RequestLimitExceeded|TooManyRequests|Rate exceeded|SlowDown|"
                      r"failed to get rate limit token")
RETRY = re.compile(r"retrying request ([A-Za-z0-9 ]+/[A-Za-z0-9]+)?")
STARTS = ("plugin started:", "Starting provider:")
MAX_RETRIES = 5  # a step with more SDK retries (or a failed command) is void; fewer are kept and shown


def records(path):
    rec = []
    with open(path, errors="replace") as f:
        for line in f:
            line = ANSI.sub("", line)
            if RECORD.match(line) and rec:
                yield " ".join(rec)
                rec = []
            rec.append(line.rstrip("\n"))
    if rec:
        yield " ".join(rec)


def count(path):
    rpc, api, errors = collections.Counter(), collections.Counter(), collections.Counter()
    seen, starts, throttles, retries, retried = set(), 0, 0, 0, collections.Counter()
    for line in records(path):
        if "Received request" in line:
            m, rid = RPC.search(line), REQ_ID.search(line)
            key = (rid.group(1) if rid else len(seen), m and m.group(1))
            if m and key not in seen:  # a muxed provider may log one request twice
                seen.add(key)
                rpc[m.group(1)] += 1
        elif "HTTP Request Sent" in line:
            h, m = HOST.search(line), METHOD.search(line)
            s = h and SERVICE.search(h.group(1))
            api[f"{s.group(1) if s else '?'}.{m.group(1) if m else '?'}"] += 1
        elif "HTTP Response Received" in line:
            m = STATUS.search(line)
            if m and m.group(1) >= "400":
                errors[m.group(1)] += 1
        if any(s in line for s in STARTS):
            starts += 1
        if THROTTLE.search(line):
            throttles += 1
        m = RETRY.search(line)
        if m:
            retries += 1
            retried[m.group(1) or "?"] += 1
    return {"rpc": dict(sorted(rpc.items())), "starts": starts, "api": dict(sorted(api.items())),
            "api_total": sum(api.values()), "http_errors": dict(sorted(errors.items())),
            "throttles": throttles, "retries": retries, "retried": dict(retried)}


def selfcheck():
    tf = ('2026-12-13T23:47:02.561-0600 [TRACE] provider.terraform-provider-null_v3.2.4_x5: Received request: '
          '@module=sdk.proto tf_req_id=5dc1d6ff-56b2 tf_rpc=GetProviderSchema timestamp=x\n'
          '2026-12-13T23:47:02.561-0600 [TRACE] provider.terraform-provider-null_v3.2.4_x5: Received request: '
          '@module=sdk.proto tf_req_id=5dc1d6ff-56b2 tf_rpc=GetProviderSchema timestamp=x\n'
          '2026-12-13T23:47:02.534-0600 [DEBUG] provider: plugin started: path=x pid=1\n'
          '2026-12-13T23:55:34.631-0600 [DEBUG] provider.terraform-provider-aws: HTTP Request Sent: tf_rpc=ApplyResourceChange\n'
          '  http.request.body=\n'
          '  | Action=CreateLogGroup\n'
          '   rpc.method=CreateLogGroup net.peer.name=logs.eu-central-1.amazonaws.com\n'
          '2026-12-13T23:55:34.700-0600 [DEBUG] provider.terraform-provider-aws: HTTP Request Sent: rpc.method=PutBucketTagging '
          'net.peer.name=oxb-x-e0.s3.eu-central-1.amazonaws.com\n'
          '2026-12-13T23:55:34.701-0600 [DEBUG] provider.terraform-provider-aws: HTTP Response Received: http.status_code=400\n'
          '  http.response.body=\n'
          '  | {"__type":"ThrottlingException"}\n'
          '2026-12-13T23:55:34.747-0600 [DEBUG] provider.terraform-provider-aws: retrying request SSM/PutParameter, attempt 2\n')
    ox = ('\x1b[2m2026-12-14T05:55:06.285867Z\x1b[0m \x1b[34mDEBUG\x1b[0m {"@message":"Received request","tf_req_id":"9bff","tf_rpc":"ReadResource"}\n'
          '2026-12-14T05:55:06.285867Z  INFO Starting provider: .oxid/providers/x\n'
          '2026-12-14T05:55:06.285867Z DEBUG {"@message":"HTTP Request Sent","http.request.body":"Action=X\\n",'
          '"net.peer.name":"iam.amazonaws.com","rpc.method":"CreateRole"}\n'
          '2026-12-14T05:55:06.285867Z DEBUG {"@message":"HTTP Response Received","http.status_code":200}\n')
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        for name, text in (("tf", tf), ("ox", ox)):
            with open(os.path.join(d, name), "w") as f:
                f.write(text)
        a, b = count(os.path.join(d, "tf")), count(os.path.join(d, "ox"))
    assert a["rpc"] == {"GetProviderSchema": 1} and a["starts"] == 1, a
    assert a["api"] == {"logs.CreateLogGroup": 1, "s3.PutBucketTagging": 1}, a
    assert a["http_errors"] == {"400": 1} and a["throttles"] == 1 and a["retries"] == 1, a
    assert a["retried"] == {"SSM/PutParameter": 1}, a
    assert b["rpc"] == {"ReadResource": 1} and b["starts"] == 1 and b["api"] == {"iam.CreateRole": 1}, b
    assert b["throttles"] == 0 and b["retries"] == 0 and b["http_errors"] == {}, b
    print("stats.py selfcheck ok")


def fmt_range(xs):
    if not xs:
        return "–"
    med = statistics.median(xs)
    return f"{med:.2f}s ({min(xs):.2f}–{max(xs):.2f}, n={len(xs)})" if len(xs) > 1 else f"{med:.2f}s (n=1)"


def num(xs):
    """Median of a count; '*' marks a count that differed between valid runs."""
    if not xs:
        return "–"
    m = statistics.median(xs)
    return f"{m:g}" + ("*" if min(xs) != max(xs) else "")


DISCLOSURES = """\
## What is and isn't the same work

Based on the Terraform, OpenTofu and Oxid architecture reviews (2026-12-13). Read every
number above with these points in mind.

- **Same work:**
  - one ReadResource per managed resource on every refresh, destroy included when every
    engine's destroy refreshes;
  - on apply, one PlanResourceChange per resource, plus a re-plan before each create or
    in-place update. Replacements differ: in the offline self-test Oxid made 30
    PlanResourceChange calls against 24 for 2 replacements; the AWS change step has none;
  - the same parallelism on every engine (the value is in the metadata above);
  - the same `registry.terraform.io/hashicorp/aws` 6.32.1 binary, from a filesystem mirror,
    with one lock file. OpenTofu's init logs that it "calculated lock file checksums locally"
    and rewrites its lock entry, but the `h1:` hash stays identical;
  - a lock-file hash check on every command;
  - no data sources in the config, so `-refresh=false` means the same thing on every engine.
- **Different, in Oxid's favour (structural, disclosed, not neutralized):**
  - Oxid starts each provider once per command. Terraform and OpenTofu start it 3 times per
    plan, 4 per apply and 5 per destroy (schema, validate, plan and apply walks), and call
    Configure (one STS GetCallerIdentity) again in each. The time this costs was not
    measured separately here.
  - Oxid keeps provider schemas in an on-disk cache. The **oxid** column ran with the cache
    written by the untimed warm-up; the **oxidcold** column deleted it before every step.
    Quote headline numbers from oxidcold.
  - Oxid calls UpgradeResourceState only when the stored schema version changed, calls
    ValidateResourceConfig only for resources that change, and never calls
    ValidateProviderConfig. Terraform and OpenTofu call all three every time, so they catch
    some configuration errors Oxid does not. The RPC tables show each count.
- **Destroy:** rows labelled `default` ran every engine's default destroy. When the metadata
  says Oxid's destroy refreshes, every engine refreshed (equal ReadResource), and the
  remaining differences are in the RPC table:
  - provider starts: 1 against 5;
  - PlanResourceChange: 1 against 2 per resource;
  - UpgradeResourceState: 0 against 3 per resource;
  - STS GetCallerIdentity: 1 against 3.

  Rows labelled `-refresh=false` (if any) skip the refresh on the engines named.
- **init is not like-for-like:**
  - Terraform and OpenTofu install from the filesystem mirror inside the timed step (a
    symlink, no registry call).
  - Oxid's provider directory was hard-linked from the same mirror before timing, so its
    timed init only re-hashes the package and creates its database.
  - No init lead is claimed.
- **State:** Terraform 1.17 rewrote the whole state file after every resource in the
  reviews' offline traces. OpenTofu wrote it once, and Oxid writes one SQLite row per
  resource. How much time this costs on AWS was not measured here.
- **Logging:**
  - Every timed step ran with `TF_LOG_PROVIDER=trace`: Terraform and OpenTofu log to
    `TF_LOG_PATH`, and Oxid runs with `-v` and stderr goes to a file. Throttling and retries
    are only visible in those logs.
  - Logging slows every engine, not necessarily equally. The overhead was measured offline
    only (`bench/aws-fair/README.md`), not on AWS.
- **AWS waits:** IAM propagation retries, S3 existence waits and VPC/IGW delete polling are
  provider-side and the same for every engine. They dominate apply and destroy, so expect
  the ranges to overlap there. A speed-up is claimed only where the ranges do not overlap.
- **Retries and void steps:**
  - A step with more than 5 SDK retries, or a failed command, is void and left out of the
    medians. Steps with 5 retries or fewer are kept.
  - The retries table lists each run's retry count and the operations retried, per engine.
  - The "excluding steps with any SDK retry" table shows the medians without those steps.
  - Invalid steps (a no-op plan without "No changes", wrong change counts) are also left
    out.
- **Statistics:** two samples from the same distribution fail to overlap by chance:
  - with 3 runs per side: 1 time in 20 in a given direction (1 in 10 either way);
  - with 4 runs per side: 1 time in 70 (1 in 35 either way).

  Some of the non-overlapping gaps are only about 0.5 s, so treat them as indications, not
  proof.
"""


def report(work, out):
    recs = []
    with open(os.path.join(work, "records.tsv")) as f:
        for line in f:
            f8 = line.rstrip("\n").split("\t")
            if len(f8) != 8:  # never lose a whole report to one bad row
                print(f"skipping malformed row: {line[:120]!r}", file=sys.stderr)
                continue
            rnd, mode, step, label, secs, status, note, counts = f8
            recs.append(dict(round=int(rnd), mode=mode, step=step, label=label, secs=float(secs),
                             status=status, note=note, c=json.loads(counts)))
            r = recs[-1]
            # The rule changed mid-run: re-judge steps an earlier runner voided for a few retries.
            if r["status"] == "void" and r["c"].get("retries", 0) <= MAX_RETRIES:
                r["status"], r["note"] = "ok", ""
    modes = list(dict.fromkeys(r["mode"] for r in recs))
    labels = list(dict.fromkeys(r["label"] for r in recs))
    ok = collections.defaultdict(list)
    for r in recs:
        if r["status"] == "ok":
            ok[(r["label"], r["mode"])].append(r)
    meta = open(os.path.join(work, "meta.md")).read()
    head = "| step | " + " | ".join(modes) + " |\n" + "| --- |" + " ---: |" * len(modes) + "\n"
    o = [meta, f"\n## Wall time: median (min–max, n valid runs), all valid steps\n\n"
               f"Steps with up to {MAX_RETRIES} SDK retries are included; their retries are listed in the "
               "next table.\n\n", head]
    for lb in labels:
        o.append(f"| {lb} | " + " | ".join(fmt_range([r["secs"] for r in ok[(lb, m)]]) for m in modes) + " |\n")
    o.append("\n## Wall time excluding steps with any SDK retry\n\n" + head)
    for lb in labels:
        o.append(f"| {lb} | " + " | ".join(fmt_range([r["secs"] for r in ok[(lb, m)] if not r["c"].get("retries")])
                                               for m in modes) + " |\n")
    o.append("\n## SDK retries per step (valid runs: per-run counts; retried operations)\n\n" + head)
    for lb in labels:
        cells = []
        for m in modes:
            rs = ok[(lb, m)]
            ops = collections.Counter()
            for r in rs:
                ops.update(r["c"].get("retried", {}))
            n = "/".join(str(r["c"].get("retries", 0)) for r in rs) or "–"
            cells.append(n + (" (" + ", ".join(f"{k}×{v}" for k, v in sorted(ops.items())) + ")" if ops else ""))
        o.append(f"| {lb} | " + " | ".join(cells) + " |\n")
    # Left-out runs per mode, next to the medians: dropping a void run can favour the engine that caused it.
    bad_n = collections.Counter(r["mode"] for r in recs if r["status"] != "ok")
    o.append("\nSteps left out (void/invalid/fail): " + ", ".join(f"{m} {bad_n[m]}" for m in modes) + "\n")

    rpcs = sorted({k for r in recs for k in r["c"].get("rpc", {})})
    o.append("\n## Provider RPCs per step (median over valid runs; * = varied)\n")
    for lb in labels:
        o.append(f"\n**{lb}**\n\n| RPC | " + " | ".join(modes) + " |\n| --- |" + " ---: |" * len(modes) + "\n")
        for k in rpcs + ["provider starts", "AWS API calls", "HTTP 4xx/5xx"]:
            vals = []
            for m in modes:
                rs = ok[(lb, m)]
                if k == "provider starts":
                    xs = [r["c"].get("starts", 0) for r in rs]
                elif k == "AWS API calls":
                    xs = [r["c"].get("api_total", 0) for r in rs]
                elif k == "HTTP 4xx/5xx":
                    xs = [sum(r["c"].get("http_errors", {}).values()) for r in rs]
                else:
                    xs = [r["c"].get("rpc", {}).get(k, 0) for r in rs]
                vals.append(num(xs))
            if any(v not in ("0", "–") for v in vals):
                o.append(f"| {k} | " + " | ".join(vals) + " |\n")

    o.append("\n## AWS API calls per step and operation (median over valid runs)\n")
    for lb in labels:
        ops = sorted({k for m in modes for r in ok[(lb, m)] for k in r["c"].get("api", {})})
        if not ops:
            continue
        o.append(f"\n<details><summary>{lb}</summary>\n\n| operation | " + " | ".join(modes) +
                 " |\n| --- |" + " ---: |" * len(modes) + "\n")
        for k in ops:
            o.append(f"| {k} | " + " | ".join(num([r["c"].get("api", {}).get(k, 0) for r in ok[(lb, m)]])
                                               for m in modes) + " |\n")
        o.append("\n</details>\n")

    bad = [r for r in recs if r["status"] != "ok"]
    o.append("\n## Void, invalid and failed steps\n\n")
    if bad:
        o.append("| round | mode | step | status | secs | throttles | SDK retries (operations) | note |\n"
                 "| ---: | --- | --- | --- | ---: | ---: | ---: | --- |\n")
        for r in bad:
            o.append(f"| {r['round']} | {r['mode']} | {r['label']} | {r['status']} | {r['secs']:.2f} | "
                     f"{r['c'].get('throttles', 0)} | {r['c'].get('retries', 0)} {json.dumps(r['c'].get('retried', {}))} | {r['note']} |\n")
    else:
        o.append("None.\n")
    o.append("\n" + DISCLOSURES)
    with open(out, "w") as f:
        f.write("".join(o))


def main():
    a = sys.argv[1:]
    if a[:1] == ["count"] and len(a) == 2:
        print(json.dumps(count(a[1]), separators=(",", ":")))
    elif a[:1] == ["report"] and len(a) == 3:
        report(a[1], a[2])
    elif a == ["selfcheck"]:
        selfcheck()
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
