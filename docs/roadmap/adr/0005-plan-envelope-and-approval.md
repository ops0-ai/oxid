# ADR 0005: Plan envelope and approval

Status: proposed (plan format v2 in 0.11.4; v3 with approvals in 0.12.0). Date: 2026-12-28.

## Context

A saved plan (`oxid-plan-v1`) binds the version, workspace, configuration digest (`config_sha256`,
which also hashes the raw variable values), lock file digest, targets, revision and plain SHA-256
digests of each variable. Plain digests of low-entropy values can be reversed by guessing, and
`config_sha256` leaks the same way. An unencrypted plan body already holds the values the plan
uses in plain text; an encrypted workspace seals the whole file. The real exposure is variables
that only reach provider configuration and so appear in the file only as digests. Nothing binds
policy, read set, principal or expiry, and nothing proves who approved a plan.

## Decision

1. **0.11.4 (M7.2), plan format `oxid-plan-v2`:** both digests (per-variable and the values inside
   `config_sha256`) become HMAC-SHA-256 under a per-workspace commitment key. With encryption on,
   the key is derived from the data key (HKDF, its own label) and the plan records the data key's
   id, so a plan saved during an unfinished rekey is checked with the key it was made with (a
   finished rekey deletes the retired key rows; plans made before it are refused, replan). With encryption
   off, the key is a random value in an owner-only file next to the state (`.oxid/`; on
   PostgreSQL, in a side table outside every query view and query role). Never in a SQLite table:
   `oxid query` on SQLite copies every table but `encryption_keys` into its query database, and
   0.11.3's list cannot be changed. The body stays byte-exact as in v1 (no re-canonicalization:
   cty numbers have arbitrary precision, which RFC 8785 cannot carry). Plans never cross oxid
   versions (every oxid refuses a plan another version made): 0.11.4 refuses a v1 file and 0.11.3
   a v2 file as an unsupported format.
2. **0.12.0, plan format `oxid-plan-v3`:** an envelope adds the read set with versions, the policy bundle digest, the
   principal, an expiry and the target identity. An approval is a signature over the envelope
   digest with approver, role, expiry and reason; requester and approver differ in protected
   environments.
3. At apply, everything bound is revalidated; any mismatch replans. Approval never widens scope.

## Consequences

Plans made before an upgrade must be made again after it, as today.
