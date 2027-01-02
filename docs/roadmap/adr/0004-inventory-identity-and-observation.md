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

## Amendment (2027-01-02, design 0011)

- Point 1: observed identities are kept one row per object and workspace (`observations`), and
  the append-only record is which object each list block of each scan listed (`scan_listings`),
  with appear and absent transitions as drift events; retention keeps the newest 20 complete scans
  per block and drift events resolved for under 180 days. Unowned objects' attributes are not
  observed in 0.11.5.
- Point 2: a new import of a strong identity another workspace holds is refused in the commit
  (a person may override with `-allow-shared-objects`); rows that already share one still only warn.
- Point 3: 0.11.5 ships the provider's list resources only. Cloud inventory APIs wait for a
  verified gap: the AWS provider lists every type of the first verified set.
- Point 4: absence also needs scope attributes for the type, the same block key (provider
  configuration, filter, limit, instance key) in the same workspace ordered by its scan sequence,
  and a witness from the same scope (design 0011, 8.4); types without scope attributes never
  become absent.
- Point 2 (digest): the identity digest covers the type and the canonical identity, not the
  provider source, whose stored forms differ (design 0011, 6.2).

## Consequences

Protocol 5.10/6.10 support is a prerequisite (I0). Observations need retention limits and
redaction like history.
