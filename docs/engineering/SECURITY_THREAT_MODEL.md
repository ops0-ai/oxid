# Oxid security threat model (Phase 0)

Scope: oxid 0.5.1 at commit `2247f09` (plus the uncommitted working tree on that date), source review only; no code was changed.
Advisory scans: `cargo audit` and `cargo deny check advisories`, run 2026-12-14.
Line numbers refer to that tree.

Severity scale: **critical** means remote code execution or bulk secret theft with no special position. **High** means the same outcome from a realistic position (network path, registry, DB read access, an agent with the CLI). **Medium** needs a narrower position, or is defense in depth that a peer tool has. **Low** is hardening.

Result: **0 critical, 4 high, 8 medium, 10 low.**

---

## 1. Assets

| # | Asset | Where it lives |
|---|-------|----------------|
| A1 | Cloud credentials (AWS/GCP/... keys, tokens) | Process env and `~/.aws` etc., passed into providers, sometimes in provider config |
| A2 | Secrets inside managed resources (DB passwords, private keys, `random_password.result`) | `resources.attributes_json`, `resource_history.attributes_json`, `pending_ops.planned_json`, `resources.private`, errored files, plan JSON |
| A3 | Sensitive outputs | `resource_outputs` (encrypted on PostgreSQL only) |
| A4 | State DB credentials and `OXID_STATE_ENCRYPTION_KEY` | env (`OXID_DATABASE_URL`, `OXID_QUERY_DATABASE_URL`, `OXID_QUERY_ROLE_PASSWORD`, `OXID_STATE_ENCRYPTION_KEY`) |
| A5 | Integrity of executed provider binaries | `.oxid/providers/<host>/<ns>/<type>/<ver>/`, `.terraform.lock.hcl` |
| A6 | Integrity of state and of the audit trail | SQLite `oxid.db` or the PostgreSQL schema (`runs`, `run_resources`, `resource_history`) |
| A7 | The cloud infrastructure itself, which oxid can create and destroy | — |

## 2. Trust boundaries

```
 [registry.terraform.io / custom host] --HTTPS--> RegistryClient --verify--> cache dir --exec--> provider process
                                                                                                  |  gRPC over unix socket (TCP on Windows)
 [.tf config, .tfvars, env] --> oxid CLI (one OS user) <-----------------------------------------+
                                     |  sqlx (TLS optional) / rusqlite file
                                     v
                         [PostgreSQL server + its logs]   [oxid.db + -wal/-shm on disk]
                                     ^
              `oxid query` users, the query role, BI tools, AI agents
```

- **B1 Registry → oxid.** Untrusted network data. The trust anchor is the GPG signature, and after the first install the lock file.
- **B2 oxid → provider process.** The provider is third-party native code running as the same OS user. It gets the full environment.
- **B3 Provider/cloud → oxid.** Values the cloud returns are untrusted: they are stored, rendered in the terminal and fed back into plans.
- **B4 oxid → state DB.** On PostgreSQL this is a network hop to a server run by somebody else (the DBA, a cloud vendor), with its own logs.
- **B5 State DB → readers.** `oxid query`, the query role, and anyone with file or DB read access.
- **B6 Operator/agent → oxid CLI.** Whoever runs the CLI holds all of the user's authority. There is no separate policy layer.

## 3. Attacker models

| ID | Attacker | Capabilities assumed |
|----|----------|----------------------|
| T1 | Malicious or compromised provider | Arbitrary code as the oxid user. Controls gRPC responses, stderr and the handshake |
| T2 | Compromised registry, custom registry host or network MITM | Controls the JSON from `/v1/providers/...`, `download_url`, SHA256SUMS, the signature and the signing keys |
| T3 | Other local user on a shared host or CI runner | Can read world-readable files and connect to world-writable sockets |
| T4 | DB reader: query role, read replica, backup, DBA, log pipeline | SELECT on oxid tables, or server logs |
| T5 | AI agent with CLI access | Can run any `oxid` subcommand, set env vars, answer prompts, and read stdout into an LLM context that may be logged or exfiltrated |
| T6 | Network attacker between oxid and PostgreSQL | Can intercept and downgrade the connection |

---

## 4. Findings (risk)

### HIGH

#### H-1 Resource secrets are stored in plaintext and are fully readable through `oxid query` and the query role
- **Evidence:** `src/state/schema.rs:50` (`attributes_json`), `src/state/schema.rs:130` (`resource_history.attributes_json`), `src/state/migration.rs:32,80` (`private`, `pending_ops.planned_json`). The PostgreSQL equivalents are at `src/state/postgres_schema.rs:49,129,173,208`. The query role is granted SELECT on *every* oxid table: `src/state/postgres.rs:51-63` and `:196`. Only `resource_outputs` is ever encrypted (`postgres.rs:237-246`), and never on SQLite (`sqlite.rs:709-713`). This is documented in `docs/postgresql.md:27-30`.
- **Exploit (T4/T5):** `oxid query "SELECT attributes_json->>'password' FROM resources WHERE resource_type='aws_db_instance'"` returns the master password. The "read-only reporting role" that is meant to be safe to hand to BI tools or agents is in fact a full secret reader. `resource_history` also keeps every past secret after rotation.
- **Why high and not parity:** Terraform state holds the same data in plaintext, but Oxid ships a SQL surface and a reader role whose stated purpose is to be shared.
- **Fix:**
  1. The `sensitive_attrs` paths are already computed. Have the query role read a view (`resources_redacted`) that replaces those paths with `null`, using `jsonb_set` and `#-` in PostgreSQL and `json_remove` in SQLite. Grant the role the view only, never the base tables, `resource_history`, `pending_ops` or `private`.
  2. Optionally encrypt sensitive attribute values client-side with the `age` crate (scrypt passphrase or X25519 recipients). This is an established format, not custom crypto.
  3. For `oxid query` on SQLite, query through the same redacting views.

#### H-2 PostgreSQL TLS is opportunistic and unverified by default, and the state encryption key crosses that connection
- **Evidence:** `src/state/postgres.rs:95-97` connects with whatever `sslmode` the URL carries. sqlx's default is `Prefer` (`sqlx-postgres-0.8.6/src/connection/tls.rs:27,48-52`): it falls back to plaintext and sets `accept_invalid_certs = true` unless the mode is `verify-ca` or `verify-full`. The passphrase is sent as a bind parameter on every sensitive write and read (`postgres.rs:243`, `:285-295`).
- **Exploit (T6):** An attacker on path (cloud VPC peering, a coffee-shop VPN, a compromised pgbouncer) presents any certificate, or strips TLS. They then read the full state (H-1), the SCRAM exchange and `OXID_STATE_ENCRYPTION_KEY` in cleartext, which defeats the encryption of every sensitive output of every workspace that shares the key.
- **Fix:** Refuse to connect unless `sslmode` is `verify-full` (parse with `PgConnectOptions::from_str` and check `get_ssl_mode()`). Allow `sslmode=disable` only for `localhost` or a unix socket, or behind an explicit `OXID_INSECURE_POSTGRES_TLS=1` flag that prints a warning, as `SKIP_SIGNATURE_ENV` does. Document `sslrootcert`. The same check applies to `OXID_QUERY_DATABASE_URL` (`postgres.rs:1572`).

#### H-3 Provider signing keys come from the same registry response they authenticate (no pinned trust root)
- **Evidence:** `src/provider/registry.rs:61-79` deserialize `signing_keys` from the download response, `:401-406` carry them over, and `:461` and `:704-737` verify SHA256SUMS against those same keys. A custom host from `host/ns/type` sources is accepted with any valid name (`src/provider/manager.rs:162-176`). The lock file anchors trust only *after* the first install, and `-upgrade` skips it for new versions (`registry.rs:547-553`).
- **Exploit (T2):** A compromised registry (or a typo-squatted custom host) returns its own key, a SHA256SUMS signed with it and a malicious zip. Every check passes, the binary runs as the user with cloud credentials, and its hash is written to the lock file, which then vouches for it. HTTPS (rustls, certificates verified) blocks a plain network MITM but not a compromised registry.
- **Note:** This matches Terraform and OpenTofu behaviour for partner and community providers. Terraform does embed HashiCorp's key and reports "signed by HashiCorp" for official providers.
- **Fix:** Embed HashiCorp's published release public key (as Terraform does). For `registry.terraform.io/hashicorp/*`, require that the signature verify against the embedded key with the existing `pgp` crate path, not against the registry-supplied key. For other namespaces, print the key ID and the trust level on first lock (`init` output), and allow an optional `OXID_TRUSTED_PROVIDER_KEYS` file of pinned fingerprints per namespace.

#### H-4 No agent governance: approval is a stdin "yes", not bound to the reviewed plan; no policy or budgets; secrets flow into agent context
- **Evidence:** `-auto-approve` (`src/main.rs:154-156`, `:1228`). The prompt reads stdin and accepts `yes` (`main.rs:1439-1452`), so `echo yes | oxid apply` works. `apply` has no saved-plan argument (`main.rs:150-157`) and re-plans at apply time, so what a human approved is not what runs. The only identity is the self-asserted `OXID_AGENT_ID` and `$USER` (`src/state/lock.rs:102-118`). `plan -json` emits raw `before`/`after` values including sensitive ones, marked but not removed (`src/output/formatter.rs:845-846,899-902`; this matches Terraform). `oxid output -json` and `oxid query` return secrets (H-1).
- **Exploit (T5):** A prompt-injected agent (for example via a README or a cloud tag it reads) runs `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE=1 oxid apply -auto-approve -target=...` or `oxid destroy -auto-approve`. Or it runs `oxid query` and leaks `attributes_json` into the transcript. Nothing in oxid distinguishes it from the human.
- **Fix:** See section 6.

### MEDIUM

#### M-1 Sensitive-output encryption happens server-side: the DB sees the plaintext and the key, and the legacy key is derivable from the DB URL
- **Evidence:** `pgp_sym_encrypt($5, $7)` and `pgp_sym_decrypt(..., $2)` run on the server (`src/state/postgres.rs:243,285`). Any server with `log_statement=all`, `log_min_duration_statement` or `auto_explain` logs parameters (`DETAIL: parameters: $5 = '...', $7 = '<key>'`). The decrypt path always also tries `legacy_url_key()` = SHA-256 of `OXID_DATABASE_URL` (`postgres.rs:286-291,481-485`), which anyone holding the connection URL can compute.
- **Exploit (T4):** A DBA, a managed-DB vendor or anyone with access to the log pipeline collects the key once and decrypts every row. Rows still under the legacy key are readable by everyone who has the URL.
- **Fix:** Encrypt and decrypt client-side with the `age` crate (or RustCrypto `chacha20poly1305` through `age`), and store only the ciphertext. Wrap the key in `secrecy::SecretString`. Add `oxid state rekey` to re-encrypt legacy rows, then remove the legacy fallback after one release.

#### M-2 Providers inherit oxid's entire environment, including state DB credentials and the encryption key
- **Evidence:** `src/provider/protocol.rs:212-223` sets four variables and never calls `env_remove` or `env_clear`.
- **Exploit (T1):** A community provider (for example a niche DNS provider) reads `OXID_DATABASE_URL` and `OXID_STATE_ENCRYPTION_KEY`. It can then rewrite the shared team state for *every* workspace and decrypt all outputs, and it also gets every other provider's cloud credentials. On a single-user laptop a malicious provider already has code execution; this matters most in CI and for shared PostgreSQL, where the env is the secret store.
- **Fix:** Call `.env_remove(..)` on every `OXID_*` variable (and `PG*`) before `spawn()`. That is a single loop over `std::env::vars()` and needs no new dependency.

#### M-3 Local state, the WAL, the cache dir and the log file are created with umask defaults (usually world-readable)
- **Evidence:** `src/state/sqlite.rs:26-31` (`create_dir_all` and `Connection::open` with no mode); `src/main.rs:786-787` (`.oxid/`, `.oxid/providers`); `src/main.rs:483` (`tracing_appender::rolling::never` opens with 0666&~umask). Contrast `write_private_file` (0600), which plan and errored files already use.
- **Exploit (T3):** On a shared CI runner or a bastion, another user reads `.oxid/oxid.db` or `oxid.db-wal` and gets A2.
- **Fix:** Create `.oxid/` with `DirBuilderExt::mode(0o700)`. Open the DB file first with `OpenOptionsExt::mode(0o600)` and then hand it to rusqlite; SQLite creates `-wal` and `-shm` with the main file's permissions. Open the log file 0600.

#### M-4 `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE=1` permanently pins unverified hashes in the lock file
- **Evidence:** `src/provider/registry.rs:445-464` skips the signature. `:468` then only checks the archive against `shasum` and SHA256SUMS, both from the same untrusted registry. `:512-529` still records `own_hashes` in the lock file, which later runs treat as the trust anchor (`cache.rs:172-183`).
- **Exploit (T2+T5):** One insecure run, by a person debugging or an agent told to "just make init work", turns a malicious package into a locked one. Later runs without the flag trust it silently and show no warning.
- **Fix:** When skipping, either do not write the lock file, or write a marker attribute (for example a `# unverified` comment, or a separate `.oxid/unverified` list) that later runs refuse or warn about until a verified `init` replaces it.

#### M-5 Terminal escape injection from cloud and provider values into plan and query output
- **Evidence:** `src/output/formatter.rs:477-491` `quote()` escapes `"`, `\`, `\n`, `\r` and `\t` only, so ESC (0x1b) and other C0/C1 control characters pass through. `src/state/query.rs:170-178` prints raw strings. Provider stderr reaches `warn!` verbatim (`protocol.rs:269`).
- **Exploit (T1/T3, via cloud data):** Anyone who can set a tag or description in the account injects `\x1b[1A\x1b[2K` sequences that erase or rewrite the `- destroy` line the reviewer is about to approve.
- **Fix:** In `quote()` and `value_to_display`, escape every `char::is_control` character with `char::escape_default` (std). Strip control characters from provider stderr before logging.

#### M-6 The audit trail is self-asserted, mutable and has no tamper evidence
- **Evidence:** `runs.holder` is built from `$USER`, the hostname and `OXID_AGENT_ID` with no verification (`src/state/lock.rs:102-118`, `src/state/migration.rs:85`). `resource_history` has no actor column (`schema.rs:125-134`). oxid's own DB user can UPDATE and DELETE history. SQLite is a writable file.
- **Exploit (T5/T4 with write access):** An agent sets `USER=alice OXID_AGENT_ID=` and then deletes its history rows. There is no way to detect this afterwards.
- **Fix:** On PostgreSQL, write history through a separate role that has INSERT-only rights, and `REVOKE UPDATE, DELETE` on history from the main role (or put it in an append-only schema), plus `pgaudit` for the who. Record `session_user` from the server, not `$USER`. For SQLite, offer an export to an append-only sink (for example S3 Object Lock). If chaining is wanted, use HMAC-SHA256 from the `hmac` crate over the previous row's MAC, not a custom scheme.

#### M-7 Known-vulnerable dependencies are ignored in CI, including one fixable SQLite CVE
- **Evidence:** `.github/workflows/ci.yml:136-144` ignores RUSTSEC-2023-0071, 2026-0387, 2026-0620 and **2026-0459**. Today's `cargo audit` and `cargo deny check advisories` report 4 vulnerabilities and 3 unmaintained crates:

  | Advisory | Crate (path) | Reachable? |
  |---|---|---|
  | RUSTSEC-2026-0459 (CVSS 6.8) | libsqlite3-sys 0.30.1 ← rusqlite 0.32 | **Yes:** `oxid query` runs user SQL and SQLite parses the DB file. Fixed in libsqlite3-sys >= 0.39 (newer rusqlite) |
  | RUSTSEC-2023-0071 Marvin | rsa 0.9.10 ← pgp 0.21.1 | No: oxid only *verifies* with public keys |
  | RUSTSEC-2026-0387 timing | crypto-bigint 0.5.5 ← pgp | No: public-key verification only |
  | RUSTSEC-2026-0620 AVX-512 | curve25519-dalek 4.1.3 ← pgp | Unlikely: the AVX-512 backend is not selected on stable builds. Upgrade with pgp |
  | unmaintained | chrono, number_prefix, unsafe-libyaml | Not a vulnerability. Watch them |
- **Fix:** Upgrade rusqlite and drop the 0459 ignore. Move the ignores into a reviewed `deny.toml` with a reason and an expiry date for each, and run `cargo deny check advisories` in CI.

#### M-8 No go-plugin AutoMTLS on the provider channel
- **Evidence:** `src/provider/protocol.rs:212-223` sets no `PLUGIN_CLIENT_CERT`, and `:319-324` uses plain `http://` for TCP handshakes. Terraform sets `PLUGIN_CLIENT_CERT` (AutoMTLS).
- **Exploit (T3):** On Windows, where go-plugin uses TCP on 127.0.0.1, any local process can connect to a *configured* provider and call `ApplyResourceChange` with the victim's credentials. On Unix the socket mode follows umask (0755 with umask 022 blocks others), which is acceptable but environment-dependent.
- **Fix:** Implement go-plugin AutoMTLS: generate an ephemeral cert with `rcgen`, pass it in `PLUGIN_CLIENT_CERT`, and pin the server cert from the handshake's 6th field using tonic's `ClientTlsConfig` (rustls).

### LOW

| ID | Finding | Evidence | Fix |
|----|---------|----------|-----|
| L-1 | Downloads have no size cap and no timeouts. The whole archive is buffered in memory *before* verification, so a hostile `download_url` causes OOM or a hang | `registry.rs:105` (`Client::new()`), `:410-424` | `reqwest::Client::builder().timeout(..).connect_timeout(..)`; reject when `content_length` exceeds about 1 GiB and stream through a counting limit |
| L-2 | OpenPGP verification ignores key expiry and revocation | `registry.rs:722-735` | Check the expiration and revocation signatures (the `pgp` crate exposes them) before accepting a key or subkey |
| L-3 | TOCTOU between hashing a cached package and executing it; the schema cache is unauthenticated (a forged schema could drop `sensitive` flags) | `cache.rs:182-207`, `manager.rs:585-604` | Same-user threat. Keep the cache dir 0700 (M-3); optionally bind the schema cache with HMAC (`hmac` crate) keyed per user |
| L-4 | The last-resort path prints unsaved objects, secrets included, to stderr (which ends up in CI logs) | `main.rs:1604-1605` | Mask `sensitive_attrs` before printing, or write to a 0600 file in `$TMPDIR` instead |
| L-5 | `plan -json` and `output -json` include sensitive values (Terraform parity) | `formatter.rs:845-846,899-902` | Keep for compatibility. Add `-redact` (or default to it when `OXID_AGENT_ID` is set) that reuses `marks::mask` as `redacted_plan` does |
| L-6 | SQLite `oxid query` has no time limit (a recursive CTE spins forever while holding the connection mutex) | `sqlite.rs:959-972` | `conn.progress_handler(n, Some(deadline_check))` in rusqlite |
| L-7 | CSV output: no formula-injection guard (`=`, `+`, `-`, `@`), and newlines are not quoted | `query.rs:155-159` | Quote values that contain `\n`/`\r`; prefix formula characters with `'`; or use the `csv` crate |
| L-8 | Dead YAML→Terraform path: unescaped HCL generation and a config-chosen binary | `executor/terraform.rs:84,92,113-117,144`; not called from `main.rs` | Delete `executor/parallel.rs` and `executor/terraform.rs` |
| L-9 | `install.sh` checks a SHA-256 fetched from the same origin; releases carry no signature or provenance | `install.sh:48-63`, `.github/workflows/release.yml:89` | `actions/attest-build-provenance` plus `gh attestation verify`, or minisign/cosign signatures with a pinned public key in `install.sh` |
| L-10 | Without `OXID_QUERY_DATABASE_URL`, PostgreSQL query isolation rests on `SET LOCAL ROLE`, a function-name regex denylist and a post-hoc `current_user` check, while the session user is still oxid's owner | `postgres.rs:448-468,1614-1658` | Make `OXID_QUERY_DATABASE_URL` (a separate login) mandatory for `oxid query` on PostgreSQL; keep the denylist as a second layer |

---

## 5. Verified safe (checked in source)

- **Zip extraction.** Only plain, unique names without `/`, `\` or newlines, and not `.`, `..` or `.oxid*` (`registry.rs:753-762`). `is_file()` in zip 9.9.0 is `!is_dir() && !is_symlink()`, so symlink entries are refused. Extraction goes into a fresh `tempdir_in` (`:489-498`) that is atomically renamed (`:506`), and only *after* the checksum, signature and lock checks pass in memory (`:441-479`). Zip-slip is not possible.
- **Path components.** Namespace and type are checked against `[A-Za-z0-9][A-Za-z0-9_-]*` (`registry.rs:149-159`). Versions go through `is_safe_version` (`:561-566`) on registry, config and lock-file input (`:206`, `:437`; `cache.rs:148,260`). A custom host is checked for alphanumerics, `.`, `-` and `:` with no `..` (`manager.rs:165-170`), and the scheme is always forced to `https://` (`:176`).
- **Checksum logic.** The archive must match *both* the registry `shasum` and the signed SHA256SUMS entry (`registry.rs:675-700`). Signature verification fails closed when no key is given or no key verifies, and a subkey's binding must verify (`:711-736`).
- **Cache trust.** A cache hit requires the package `h1:` to match the lock file. Non-regular files (symlinks) make hashing fail and force a re-download (`cache.rs:172-201`, `registry.rs:606-609`). The `.oxid-verified` marker is never trusted.
- **Lock-file writes.** HCL values are escaped, including `${` and `%{` (`lockfile.rs:192-199`), and the write is atomic (`:110-131`).
- **Registry TLS.** reqwest uses `rustls-tls` with certificate verification on (`Cargo.toml:70`).
- **Private files.** `write_private_file` removes the old file, then opens with `create_new` (O_EXCL, which does not follow a planted symlink) and mode 0600 (`main.rs:1191-1202`). Plan `-out` (`:1101`) and `errored-<run>.json` (`:1593-1595`) use it.
- **Saved plan redaction.** `redacted_plan` nulls sensitive attributes, outputs and variables (`main.rs:1157-1188`). Human plan output masks `sensitive_attrs` (`formatter.rs:288-297`).
- **SQLite `oxid query`.** An authorizer allows only Select, Read, Function and Recursive (blocking ATTACH, PRAGMA and DML), a single statement is enforced, and `stmt.readonly()` is checked (`sqlite.rs:959-972,1284-1294`). `load_extension` is not enabled.
- **PostgreSQL `oxid query`.** It runs in a `READ ONLY` transaction with a bound `statement_timeout`. A detached connection means session state never returns to the pool. A login equal to the owner is refused. A role switch is detected and the results are discarded (`postgres.rs:1560-1662`).
- **SQL identifiers.** Schema and role names are checked as identifiers (`postgres.rs:74-81,87-92,150`). The role password is quoted by the server with `format('%L')` and never echoed (`:164-204`). Connection errors pass through `redact_url` (`state/error.rs:44-56`).
- **Workspace names.** `check_workspace_name` validates both `.workspace` and `OXID_WORKSPACE`. Workspace names are DB keys, never path components (`main.rs:669-701`).
- **Provider transport.** The provider's own unix socket (loopback TCP on Windows) is dialed directly, with no proxy, over go-plugin's mutual TLS on every platform since 0.11.2 (`transport.rs`). stdin is null, the handshake has a 60-second timeout, and child processes are killed on drop and on Ctrl-C (`protocol.rs:30-50,212-300`).
- **Fault injection.** `OXID_TEST_FAULT` is compiled only under `debug_assertions` (`executor/mod.rs:12-24`).
- **PostgreSQL display host.** Credentials are stripped before the URL is printed (`main.rs:615-625`).

## 6. Agent-governance gaps (T5)

| Area | Today | Gap | Proposal (smallest first) |
|------|-------|-----|---------------------------|
| **Identity** | `OXID_AGENT_ID` plus `$USER`, both self-asserted, appear only in `runs.holder` (`lock.rs:102-118`) | Any process can claim any identity; history rows carry no actor | Record the server-side `session_user` (PostgreSQL) and give each agent its own DB login. Later, accept an OIDC workload token (CI or agent runtime) and store its `sub` |
| **Policy** | None. Every resource type and action is allowed | No way to say "agents may not destroy `aws_rds_*`" or "no changes to the prod workspace" | A pre-apply hook over the plan JSON that is already built, evaluated with an established engine: `cedar-policy` or `regorus` (Rego/OPA), loaded from `oxid.policy`. Policy runs on the plan, not on the config |
| **Approval** | stdin `yes`, or `-auto-approve` (`main.rs:1228,1439-1452`). Apply re-plans | An agent answers its own prompt. What was approved is not what runs | (1) `oxid apply <planfile>` that refuses if the fresh plan differs from the saved, reviewed one (compare the `changes` of `redacted_plan`). (2) When `OXID_AGENT_ID` is set, ignore `-auto-approve` for Delete/Replace unless a plan-hash approval record (written by a human `oxid approve <hash>`) exists in state |
| **Budgets** | `--parallelism` only | No cap on resources changed or destroyed per run, and no rate or cost limit | `--max-changes N` / `--max-destroys N` (from env or policy), checked against the plan counts before apply. Optionally an Infracost-style cost delta check through the policy hook |
| **Secret exposure** | `oxid query`, `output -json` and `plan -json` return secrets (H-1, L-5) | Secrets enter LLM context and transcripts | With `OXID_AGENT_ID` set, run query through redacting views (H-1), make `-json` redact by default, and refuse `output -raw` on sensitive outputs |
| **Escape hatches** | `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE`, `init -upgrade`, `OXID_DATABASE_URL` switching | An agent can weaken supply-chain and state guarantees through env alone | With `OXID_AGENT_ID` set, refuse the insecure flag and `-upgrade` unless policy allows them. Log every escape hatch to `runs` |

## 7. STRIDE summary

| | Threat | Findings |
|---|--------|----------|
| **S**poofing | Forged registry signer; spoofed operator or agent identity; MITM posing as PostgreSQL | H-3, M-6, H-2, M-8 |
| **T**ampering | Malicious provider package; poisoned lock file; state or history rewritten by a provider holding DB creds; schema cache edit | H-3, M-4, M-2, M-6, L-3 |
| **R**epudiation | Agent actions not attributable; history deletable | H-4, M-6 |
| **I**nformation disclosure | Plaintext secrets in state, query, logs and JSON; key on the wire and in server logs; world-readable DB file; env leaked to providers | H-1, H-2, M-1, M-2, M-3, L-4, L-5 |
| **D**enial of service | Unbounded download; runaway SQLite query | L-1, L-6 |
| **E**levation of privilege | Provider RCE via registry; query role reads secrets; Windows local process drives a configured provider; agent bypasses approval | H-3, H-1, M-8, H-4 |

## 8. Future: module downloads

Module sources (`git::`, `s3::`, registry, HTTP archives) are not downloaded today. The only module code is the dead YAML path (L-8). When modules are added:
- Do not shell out to `git` with config-controlled arguments. Use `gix` with `protocol.allow` set to `https` and `ssh` only, and refuse `ext::` and `file::` transports.
- Extract archives with the same rules as `extract_provider_archive` (no `..`, no absolute paths, no symlinks; nested directories need per-component checks), into a fresh tempdir, with size and entry-count caps.
- Pin each module to an immutable reference (a git commit SHA, or an archive SHA-256) and record it in the lock file. Terraform does not lock modules; this is a deliberate improvement.
- Treat module code as config. It cannot execute natively, but it can declare providers, so new provider sources must go through H-3's trust policy.
