# ADR 0008: Control plane API and MCP

Status: proposed (0.12.0). Date: 2026-12-28.

## Decision

1. One versioned HTTP API (OpenAPI) for applications, targets, runs, plans, approvals, inventory,
   drift, policies and events. The UI, MCP server and a future CLI remote mode all use it; none
   touches the database directly.
2. Mutations take idempotency keys; events stream over authenticated SSE with a replay cursor and
   carry redacted data only.
3. MCP follows the current stable MCP specification at build time (2026-07-28 at the time of
   writing): audience-validated tokens, no token pass-through. Read tools first. `request_apply`
   returns a durable run handle that needs approval; a client disconnect never cancels a running
   apply. MCP never approves, edits policy, runs shells or returns raw state or SQL.
4. Tool output is data, never instructions; decisions come from policy and verified intent.

## Consequences

A stdio MCP server for local use relies on the local boundary and says so; it cannot claim a
managed identity.
