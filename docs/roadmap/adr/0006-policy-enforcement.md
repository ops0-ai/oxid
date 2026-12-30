# ADR 0006: Policy enforcement

Status: proposed (0.12.0). Date: 2026-12-28.

## Decision

1. Policy is Cedar (`cedar-policy` crate, Apache-2.0), evaluated in the engine for every action in
   managed mode: plan, apply, destroy, state edits, export, unlock, recover, import, approval.
2. Facts come from trusted data computed by oxid (plan actions, resource attributes, environment,
   approvals verified by oxid), never from user-supplied JSON or model output.
3. Default deny. In managed mode any evaluation error, any policy that fails to parse, and any
   missing mandatory fact is a deny (Cedar skips erroring policies, so a broken `forbid` must not
   silently stop protecting).
4. Evaluate per plan and per resource; all must allow. Lifecycle protections and engine invariants
   apply regardless of policy.
5. Policy decides allow or deny; approval workflow is separate and handled by oxid.
6. Without managed mode, the CLI behaves as today, documented.
7. **Managed mode is PostgreSQL only**, with people and CI holding no writer grants: the write
   functions accept a change only with an approval token the policy decision issued, so an older
   binary or a direct SQL session cannot bypass it. SQLite cannot enforce this and is out of scope
   for managed mode.
8. An audited break-glass path (named person, reason, expiry, recorded) lets `recover` and
   `unlock` proceed when a broken policy would otherwise block recovery.

## Consequences

Starter bundles are tested and, where practical, checked with Cedar's analysis tooling.
