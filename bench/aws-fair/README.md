# Fair real-AWS benchmark (eu-central-1)

This spec merges three reviews written on 2026-12-13 from the Terraform, OpenTofu and Oxid
sides. Where they disagreed, the choice and the reason are given in
[Decisions](#decisions). The harness has three parts:

- `bench/gen_aws.py`: the config generator;
- `bench/aws-fair/run.sh`: the runner;
- `bench/aws-fair/stats.py`: the log counters and the report.

```bash
cargo build --release
bench/aws-fair/run.sh small                  # 4 rounds x 4 modes, about 2-3 h
ROUNDS=2 bench/aws-fair/run.sh large         # about 1.5-2.5 h
# Offline check of the runner and the RPC counter (null/random, no credentials, about 1 min):
BENCH_SRC=bench/aws-fair/selftest REAL_AWS=0 ROUNDS=4 COOL_STEP=0 COOL_ENGINE=0 COOL_ROUND=0 \
  bench/aws-fair/run.sh selftest
```

**This creates and deletes real AWS resources.** Only free resource types are used. After
every destroy the runner checks that nothing is left, and it stops loudly if anything is.
The provider must already be in the mirror
(`~/.cache/oxid-bench/plugin-cache/registry.terraform.io/hashicorp/aws/6.32.1/<os_arch>/`).
To fill it once, run `TF_PLUGIN_CACHE_DIR=<mirror> terraform init` on any config that
requires that provider.

## Config (`bench/gen_aws.py <small|large> <dir>`)

| | small | large |
|---|---:|---:|
| VPCs (environments) | 1 | 3 |
| tiers per VPC (tiers with IAM) | 5 (5) | 13 (5) |
| resources | **60** | **300** |
| changed by `TF_VAR_rev=2` | **6** (10%) | **30** (10%) |

- **Per VPC (20 resources):**
  - the VPC and an internet gateway;
  - 6 subnets (3 public, 3 private, over 3 AZs);
  - 2 route tables, a default route to the gateway and 6 route-table associations;
  - an empty S3 bucket (`force_destroy`) with a public access block;
  - an SSM parameter holding `jsonencode` of the VPC and subnet IDs.
- **Per tier (5 resources):**
  - a security group;
  - an ingress rule from the previous tier's SG (tier 0: from the VPC CIDR);
  - an egress rule to the next tier's SG (last tier: 0.0.0.0/0);
  - an empty log group with 1-day retention;
  - an SSM parameter holding the SG ID.
- **Per IAM tier (3 resources):** a role, a policy that names the tier's log group, SSM
  parameter and bucket ARNs, and the attachment.
- **Dependencies are real:** subnets, route tables and SGs hang off the VPC; SG rules chain
  SG to SG; the SSM parameters fan in IDs; the policies fan in ARNs; attachments need both
  the role and the policy.
- **No data sources, no billed resources:** no NAT, EIP, public IPv4, KMS, flow logs or
  compute. CIDRs and AZs are literals, so the only function used is `jsonencode`.
- **Variables:** `prefix` puts a unique name on every resource in every run;
  `rev` (default `"1"`) drives the change step.
- **Tags:** the provider sets `default_tags { bench = "oxid-bench", run = var.prefix }`.
- **Change step:** `TF_VAR_rev=2` updates a `rev` tag in place on every k-th taggable
  resource. `expect.env` records the expected counts, and the runner checks them.
  - small: 1 each of subnet, SSM parameter, SG, ingress rule, egress rule and log group;
  - large: 3 subnets, 6 ingress and 3 egress rules, 6 SSM parameters, 3 IAM policies,
    6 SGs and 3 log groups.
- **Same provider binary:** the source is `registry.terraform.io/hashicorp/aws` 6.32.1, so
  OpenTofu runs the same HashiCorp build as the others.
- `--offline` adds the provider's `skip_*` flags, so `plan` works with fake credentials.
  It is for config checks only, never for timed runs.

## Runner (`bench/aws-fair/run.sh <small|large>`)

**Setup, once per run:**

1. Generate the config.
2. Write a CLI config whose `filesystem_mirror` covers `registry.terraform.io/hashicorp/*`,
   with `direct` excluding the same addresses. Terraform and OpenTofu therefore never
   contact a registry, and both symlink the package from the mirror (checked offline).
   `TF_PLUGIN_CACHE_DIR` is unset, which avoids the OpenTofu shared-cache init hang.
3. Run one `terraform init` to write the lock file (`h1:` hashes of the mirror's package).
   Every engine uses that lock file.
4. Give Oxid the same package: hard-link the mirror's files into
   `.oxid/providers/registry.terraform.io/hashicorp/aws/6.32.1/`. Oxid has no mirror
   setting, so this happens untimed.
5. Preflight: credentials; the VPC and internet-gateway quotas against the VPCs this size
   needs; a stop if AWS Config is recording in the region, or if that check fails (see
  [Cost](#cost)); and a stop if session credentials expire within `ROUNDS` hours
  (`ALLOW_SHORT_CREDS=1` overrides). Sweep calls that error out stop the run rather than
  being mistaken for leftovers.

**Modes:**

- `oxid`: keeps the schema cache written by the warm-up.
- `oxidcold`: deletes `.oxid-schema-*` before every step.
- `terraform`: 1.17.3.
- `tofu`: 1.13.11.

**Order:** a Williams balanced Latin square. Within each block of 4 rounds, every mode runs
once in every position, and right after every other mode once. The mode labels and the row
order are shuffled with `SEED`, which is logged; reuse it (with the same bash version) to replay an order.
Engines never run concurrently. The destroy variants alternate by round, so each variant
sees only half of the square; `n` in the report shows how many samples each has.
With an odd number of modes (e.g. `MODES` without `oxidcold`), the square balances
positions but not which mode runs right before which.

**Per mode per round:** one fresh directory and a fresh `prefix`
(`oxb-<mode>-<s|l>-r<round>-<hex4>`), shared by that mode's steps in that round.

| # | step | timed | Terraform / OpenTofu | Oxid | check |
|---|---|---|---|---|---|
| 0 | warm-up: `init` + empty-state `plan` in a throwaway copy | no | | | must succeed |
| 1 | init | yes | `init -input=false -no-color` | `init` | exit 0 |
| 2 | first apply | yes | `apply -auto-approve -input=false -no-color -parallelism=$PARALLELISM` | `apply --auto-approve --parallelism $PARALLELISM` | `Resources: N added, 0 changed, 0 destroyed` |
| 3 | no-op plan | yes | `plan ... -parallelism=$PARALLELISM` | `plan --parallelism $PARALLELISM` | `No changes` |
| 4 | no-op plan, refresh off | yes | `plan ... -refresh=false` | `plan --refresh=false` | `No changes` |
| 5 | change 10%, plan-free apply | yes | `TF_VAR_rev=2 apply ...` | same | `Resources: 0 added, K changed, 0 destroyed` |
| 6 | destroy | yes | default, or `-refresh=false` (see below) | `destroy --auto-approve --parallelism $PARALLELISM` (default; `--refresh=false` in the same rounds as the others) | `Resources: N destroyed` |
| 7 | cleanup sweep | no | | | nothing left, or the run stops |

- **Parallelism:** `PARALLELISM` (default 10) is passed to every engine on plan, apply and
  destroy. **The 2026-12-14 runs used 5**, because EC2 throttled subnet creation at 10.
- **Cool-downs:** 30 s between steps, 120 s between engines and 300 s between rounds
  (`COOL_STEP`, `COOL_ENGINE`, `COOL_ROUND`).
- **If something fails:**
  - after `STEP_TIMEOUT` (2400 s) the engine gets SIGINT so it can save state; 300 s
    later its whole process group (engine and providers) is killed, and the step is marked
    `fail`;
  - the first Ctrl-C lets the engine stop cleanly, then destroys and sweeps the current
    mode and ends the run; a second Ctrl-C aborts at once with a banner naming the prefix
    and directory;
  - the warm-up is retried once;
  - if the run stops early, a partial report is written to `BENCH_WORK/partial-report.md`;
  - a failed init or apply skips straight to destroy;
  - a failed destroy is retried once, untimed;
  - the sweep always runs.
- **Every timed step is instrumented:**
  - The step runs with `TF_LOG_PROVIDER=trace`. Terraform and OpenTofu write to
    `TF_LOG_PATH`; Oxid runs with `-v` and its stderr is captured. The provider inherits
    the variable under every engine.
  - `stats.py count` reads the log and counts:
    - provider RPCs, from terraform-plugin-go's `Received request` lines (`tf_rpc`,
      deduplicated by `tf_req_id`);
    - provider process starts (`plugin started:` / `Starting provider:`);
    - AWS API calls by `service.operation`, from aws-sdk-go-base's `HTTP Request Sent`
      lines (the service comes from `net.peer.name`, the operation from `rpc.method`);
    - HTTP 4xx/5xx responses;
    - throttles (`Throttl`, `RequestLimitExceeded`, `TooManyRequests`, `Rate exceeded`,
      `SlowDown`);
    - SDK retries (`retrying request`).
  - Terraform writes multi-line values (request bodies) on continuation lines. The counter
    joins them back into one record.
- **Status of a step:**
  - `fail`: non-zero exit;
  - `invalid`: the check in the table did not match;
  - `void`: more than `MAX_RETRIES` (5) SDK retries. Steps with fewer retries are kept,
    and the report lists each step's retry count and retried operations, plus medians that
    exclude any retried step. The rule was changed on 2026-12-14 from "any retry" after EC2
    throttled `CreateSubnet` on most first applies, even at parallelism 5.
    Run one large round on its own first: SSM is the likeliest service to throttle, and
    the engine with the fastest burst is the one most likely to lose samples.
  - `ok`: everything else. Only `ok` steps go into medians.
- **Cleanup sweep, after every destroy:**
  - Direct checks:
    - EC2 VPCs, internet gateways and SGs by `tag:run`;
    - S3 buckets, IAM roles and IAM policies by name prefix;
    - log groups and SSM parameters by path prefix.
  - Together these cover every type in the config. A VPC cannot be deleted while its
    subnets, route tables, routes, associations or SGs (with their rules) exist, a bucket
    takes its access block with it, and a role cannot be deleted while it has
    attachments.
  - The Resource Groups Tagging API (`run=<prefix>`) is checked as well.
  - The direct checks retry every 30 s for up to `SWEEP_WAIT` (300 s). If they still find
    anything, **the whole run stops** with a banner that lists the leftovers and the
    directory to destroy them from. A check that errors out stops the run too, rather than
    passing as clean.
  - The tagging API's index lags behind deletes. If it still lists ARNs once the direct
    checks are clean, it is asked again after 60 s, and anything it still lists is recorded
    in the report as a warning.
  - A report never overwrites an earlier one from the same day; a `-2`, `-3`... suffix is
    added.
- **Report:** `bench/results/<date>-aws-fair-<size>.md`. It contains:
  - metadata: machine, versions, provider sha256 and `h1:`, seed, per-round order and RTT
    to `ssm.eu-central-1`, prefixes and quotas;
  - wall-time median (min–max, n) per step and mode;
  - provider RPC counts and AWS API call totals per step and mode;
  - per-operation AWS call tables;
  - the void, invalid and failed steps;
  - the disclosure notes.
  - Logs stay in `BENCH_WORK`. They hold request metadata, including request signatures
    (the provider masks only the access key ID), so do not publish them raw.

## Decisions

| question | Terraform review | OpenTofu review | Oxid review | chosen | why |
|---|---|---|---|---|---|
| Config shape | 63/300 via `count`, `cidrsubnet`, `element`, `format` | 60/306 via `count` and conditionals | generator, literal CIDRs/AZs, `jsonencode` only | **generator, 60/300** | Plain HCL that every engine parses the same way, and exact sizes. The resource mix takes the union of the three. |
| VPCs at large size | 4 | 1 | 2 | **3** | The default quota is 5 VPCs and 5 IGWs per region, and the default VPC uses one of each. Three VPCs leave a spare, and the preflight checks it. |
| IAM volume | 36 roles | 20 roles + instance profiles | ≤ 15 roles | **5 / 15 roles** | IAM is global, has low mutation limits and is eventually consistent; this keeps throttling risk down. Instance profiles were dropped. |
| `random_id` in config | yes | no | no | **no** | The per-run hex suffix in `prefix` already makes names unique, and a second provider adds starts that are not AWS work. |
| S3 extras | versioning | SSE config | access block | **access block only** | Free and real, but every extra bucket sub-resource multiplies the S3 reads on each refresh. SSE-S3 is the AWS default anyway. |
| Change step | 7/env tag updates (VPC, SGs, log group) | log-group retention + 2 SSM values | 6/30 tags across types | **exactly 10%, `rev` tag on every k-th taggable resource** | Exact 10% at both sizes, in place only, spread across services. |
| Provider binary | `hashicorp/aws` (OpenTofu got the opentofu.org build) | full `registry.terraform.io` address | — | **full address + filesystem mirror for TF/tofu, hard links for Oxid** | One binary and one lock file. No registry traffic: this removes Terraform's per-init registry GET and OpenTofu's cache hang. |
| Warm-up | init + empty plan | unscored warm-up round | init + empty plan per engine | **init + empty-state plan per mode per round, untimed** | Pages in the 761 MB binary before every timed sequence, and writes Oxid's schema cache for the warm mode. |
| Oxid schema cache | cold and warm, headline from cold | warm, plus a cold sensitivity row | warm default, cold row | **both as modes in the rotation; headline from `oxidcold`** | Cold is the conservative comparison; warm is what users get. |
| Destroy | `-refresh=false` main, default as footnote | alternate default / `-refresh=false` | alternate | **`DESTROY_VARIANT=auto`**: if `oxid destroy` has `--refresh` (it has since 60e9b74), every engine runs its default destroy, refresh included; before that, odd rounds ran the default destroy and even rounds Terraform/OpenTofu with `-refresh=false`. `DESTROY_VARIANT=alternate` still gives `-refresh=false` rows, now for all engines. Rows are labelled. | Matches the owner's instruction. Alternating needs no extra applies. With few rounds each variant has few samples, and the report shows `n`. |
| Rounds | 4 × 4 Latin square per size | 12 per size, all 6 permutations twice | 6 per size | **`ROUNDS`, default 4; plan 4 small + 2 large** | Fits the time budget. A full Williams block needs 4 rounds; with 2 large rounds, position balance is only partial (disclosed by the per-round order in the report). |
| Cool-downs | 30 s / 120 s / 5 min | 30 s / 120 s / 10 min | – / 60 s / 5 min | **30 s / 120 s / 5 min, configurable** | The majority choice; it lets SSM and IAM token buckets refill between engines. |
| Instrumentation | separate untimed pass | separate untimed pass | untimed twin pass | **in every timed step** (owner's spec) | Throttling and retries can only be detected in the run being timed, and the owner asked for void marking per run. The cost was measured and is disclosed (below). |
| Throttle handling | void and redo the round | publish the count, show the median without them | flag or reject | **void a step only above 5 SDK retries; show retries per step and medians with and without retried steps** | The first rule (void on any retry) voided nearly every large first apply on every engine. Rounds are not redone automatically. |
| Statistics | median + min–max | median + IQR (12 runs) | median + min–max | **median + min–max, n shown** | An IQR from 2–4 samples is meaningless. Claim a difference only where ranges do not overlap. |
| Cleanup check | tagging API + IAM | tagging API + IAM roles | tagging API + IAM + S3 | **direct checks (authoritative) + tagging API; stop on leftovers** | The tagging API lags behind deletes and misses untaggable types; direct checks do not lag. |
| Post-change verify plan | yes, untimed | no | yes, untimed | **no** | The two no-op plan checks already catch perpetual diffs; the change step checks exact counts. |
| CPU / RSS | cgroups on Linux | cgroups on Linux | – | **not measured** | On macOS `time -l` measures the provider, not the engine, and API latency dominates the timings. Left out rather than published misleading. |

### Logging overhead (measured offline, 2026-12-13, Mac15,9)

No-op plan of 1,000 null/random/time resources, 5 runs each, plain vs
`TF_LOG_PROVIDER=trace`:

| engine | plain | trace | overhead |
|---|---:|---:|---:|
| oxid (`-v`, stderr to file) | 0.35 s | 0.58 s | +0.23 s |
| terraform (`TF_LOG_PATH`) | 0.90 s | 1.18 s | +0.28 s |
| tofu (`TF_LOG_PATH`) | 0.88 s | 1.23 s | +0.35 s |

On an empty-state AWS plan (60 resources, no API calls) the overhead was under 0.05 s for
every engine. In absolute terms the overhead is similar across engines. Relative to its
runtime it is larger for Oxid, which slightly understates Oxid's lead on fast steps. With
real AWS, the debug lines for each HTTP request add to it. Treat sub-second differences on
plans with this in mind.

## Offline verification (2026-12-13, no AWS calls)

- **Plans:** both sizes were generated. Every engine planned them with fake credentials and
  `HTTPS_PROXY=http://127.0.0.1:9` (the `--offline` variant, needed so Configure skips
  STS):
  - small: `Plan: 60 to add` on terraform, tofu and oxid;
  - large: `Plan: 300 to add` on all three;
  - the sorted address lists were identical across the three engines at both sizes.
- **Validation:** the real (non-offline) configs pass `terraform validate`, `tofu validate`
  and `oxid validate`.
- **Init from the mirror** with the unreachable proxy succeeded for Terraform and OpenTofu.
  The trace had no registry request, and `.terraform/providers/...` was a symlink into the
  mirror.
- **RPC counter:** the self-test (null/random fixture, 20 resources, 4 rounds) gave counts
  that match the reviews' traces. For a first apply:
  - Terraform/OpenTofu: GetProviderSchema 2, PrepareProviderConfig 4, Configure 4,
    ValidateResourceTypeConfig 42, Plan 40, Apply 20, 8 starts;
  - Oxid: 2, 0, 2, 20, 40, 20, 2 starts (warm cache: 0 GetProviderSchema).
- **First trace of `destroy -refresh=false`:** ReadResource 0, PlanResourceChange 1 per
  resource (as Oxid), UpgradeResourceState 2 per resource, and 4 starts per provider. This
  is the Terraform review's prediction, now measured.
- **AWS API counter and retry detection:** the real config was planned against the
  unreachable proxy, so STS calls failed locally and were retried. Oxid and Terraform logs
  both gave `sts.GetCallerIdentity` 9 and SDK retries 8. Such a step would be marked void.
- `stats.py selfcheck` covers both log formats. The HTTP status field
  (`http.status_code`) and throttle error bodies have not been seen in a real response
  yet. Check them on the first real run.
- `shellcheck` reports no issues for `run.sh`.

## Cost

- The resources are free: VPC, subnets, route tables, routes, IGW (no traffic), SGs, IAM,
  standard SSM parameters, empty log groups and empty buckets. No public IPv4 is allocated.
- **S3 requests:** about 15 per bucket per refresh. That is a few thousand requests over
  4 small and 2 large rounds: **under $0.02**.
- **AWS Config:** if a configuration recorder is on in eu-central-1, every create, update
  and delete is a billed configuration item ($0.003). That would be about $7 for 4 small
  rounds and about $18 for 2 large. The preflight stops unless `ALLOW_CONFIG_COST=1`.
- Set a $1 budget alarm anyway.

## Disclosures to publish with the numbers

`stats.py` appends the "What is and isn't the same work" box to every report. Its sources:

- the Terraform review, section 5;
- the OpenTofu review, section 5;
- the Oxid review, section 7.2.

The box covers:

- provider starts: 1 for Oxid against 3, 4 or 5 per command for Terraform/OpenTofu;
- the schema cache (warm against cold);
- the RPCs Oxid skips: UpgradeResourceState at the same schema version,
  ValidateResourceConfig on unchanged resources, and ValidateProviderConfig;
- destroy: every engine refreshes now; Oxid still plans each resource once and starts the
  provider once;
- init is not like-for-like: Terraform and OpenTofu install from the mirror inside the timed
  step, while Oxid's provider is hard-linked before timing. No init lead is claimed.
  OpenTofu "calculated lock file checksums locally" and rewrote its lock entry; the `h1:`
  hash stayed the same;
- Terraform's per-resource rewrites of the whole state file (seen in the reviews' offline
  traces; not measured on AWS);
- that logging was on in every timed step;
- that provider-side AWS waits dominate apply and destroy.

Also state:

- the client location and the RTT (both in the report);
- that results come from a laptop if they do.

Claim a speed-up only where the ranges do not overlap.
