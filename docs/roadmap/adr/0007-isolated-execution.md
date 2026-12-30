# ADR 0007: Isolated execution

Status: proposed (0.12.0). Date: 2026-12-28.

## Decision

1. Planning runs code (providers, data sources, provisioners, module downloads): in the control
   plane it runs only in a disposable runner per job, non-root, with a workspace-local temp dir,
   no host credentials, no Docker socket, bounded CPU, memory and time, and controlled egress.
2. Runners receive short-lived task credentials scoped to one job and action (separate plan and
   apply identities); the control plane never holds long-lived cloud keys and never runs
   providers itself.
3. No remote execution for pull requests from forks by default; only allowlisted providers with
   verified checksums and signatures.
4. Network isolation is a deployment property, documented, not claimed by policy.

## Consequences

The local CLI is unchanged; isolation applies to the optional control plane.
