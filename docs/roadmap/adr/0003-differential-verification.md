# ADR 0003: Differential verification against a reference binary

Status: proposed (0.11.4). Date: 2026-12-28.

## Context

Parity is tested today by planning 261 configurations offline with oxid and OpenTofu 1.11.5 and
comparing JSON and text plans. That proves the language and planner on fresh state, not that a
real workspace with imported state plans the same.

## Decision

1. `oxid migration verify` runs a reference binary (OpenTofu in 0.11.4; Terraform profiles later)
   and oxid on the same configuration, inputs, provider lock and a copy of the imported state,
   both with refresh, in a temporary directory. The reference never touches the source backend: it
   runs with a local backend override file pointing at the state copy and `-lock=false`, and is
   given the state key when the state is encrypted. Neither run writes anywhere but the temporary
   directory.
2. Compare `show -json` plans after normalization that removes only representational
   differences: timestamps, ordering of unordered sets and of child modules, registry host
   aliases, and the encoding of `after_unknown` and `after_sensitive` (false, `{}` or absent all
   become the same set of paths; which paths are unknown or sensitive is still compared). Never
   normalize actions, attribute values, replacement reasons, outputs, or resource schema versions
   (a schema-version difference is reported, since it can hide a state-upgrade bug). Each
   reference version has its own normalization profile, tested with golden files.
3. A recorded list of accepted differences (address, path, reason, who accepted it) keeps known
   noisy refresh attributes from making every run inconclusive; it is part of the report.
4. Report per address and per path: equal, differs (both values, redacted where either engine
   marks the path sensitive or the value came from a sensitive variable), oxid-only,
   reference-only. A canary test proves no secret reaches the report.
   Drift both engines agree on is labelled as drift, not as a difference.
5. A live read that changes between the two runs makes the result inconclusive and reruns once;
   it never counts as equal.
6. The reference binary is opt-in and never needed to run oxid. OpenTofu 1.11.5 is the baseline;
   1.12.x is tested and its lifecycle differences are reported (owner decision, 2026-12-28).

## Consequences

Verify executes provider read paths and data sources: it needs read-only credentials and a trusted
checkout, stated in its help and report.
