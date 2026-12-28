# ADR 0004: Inventory identity and observation

Status: proposed (0.11.5). Date: 2026-12-28.

## Context

oxid stores managed state only. To show what exists, what changed outside oxid and who owns what,
it needs observations that never overwrite state, and an identity for a physical resource that
does not depend on its name or tags.

## Decision

1. Three separate views: desired (configuration at a revision), managed (state rows), observed
   (append-only observations with time, scope, source, freshness and confidence).
2. Physical identity = provider type plus the provider's identity object where the provider
   supplies one (protocol 5.9/6.9 identity, strong), otherwise the import id (weak: not always
   canonical), scoped by account or project, region or location. One owner per physical identity
   across workspaces. A second owner of a strong identity warns in 0.11.5 and is refused in a
   later release once existing estates have been reported; weak identities only warn.
3. Discovery order: the provider's list resources call (protocol 5.10/6.10) where the provider
   implements it; a cloud inventory API for types the provider cannot list (AWS first); nothing is
   guessed from names. Each type's coverage is published.
4. An incomplete or permission-limited scan never marks anything deleted; absence is evidence only
   from a complete scan of that type in that scope.
5. Edges are `confirmed` (configuration or provider) or `inferred` (evidence), never mixed.

## Consequences

Protocol 5.10/6.10 support is a prerequisite (I0). Observations need retention limits and
redaction like history.
