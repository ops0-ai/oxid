# Read-only state queries for oxid

Run each as `OXID_AGENT_ID=<id> oxid query -no-color -f json "<SQL>"`. Only `SELECT` and
`WITH` are accepted. `oxid query --schema` lists the tables and columns of the version
you run. Columns marked **[0.9]** exist from 0.9.0-rc.1.

Who and what are recorded here is attribution, not authentication: anyone who can start
oxid can set `OXID_AGENT_ID`, `--reason` and the other provenance inputs.

## Locks: who holds what

```sql
SELECT resource_address, locked_by, operation, locked_at, expires_at
FROM resource_locks ORDER BY locked_at
```

`locked_by` ends in `agent=<OXID_AGENT_ID>` when the holder set one.

## Recent runs and why they stopped

```sql
SELECT id, operation, status, error_code, agent_id, started_at
FROM runs ORDER BY started_at DESC LIMIT 10
```

`status` is `running`, `succeeded`, `failed`, `crashed` or `refused`. A refusal has
`error_code` `lock_held`, `state_busy`, `plan_stale`, `saved_plan_mismatch` or
`pending_operations`; a failed apply has `apply_failed` or `state_write_failed`.

## Refused runs by agent

```sql
SELECT agent_id, error_code, COUNT(*) AS n
FROM runs WHERE status = 'refused'
GROUP BY agent_id, error_code ORDER BY n DESC
```

## Who started a run, and why [0.9]

```sql
SELECT id, operation, status, initiator_kind, agent, actor, reason, ci_run_url
FROM runs ORDER BY started_at DESC LIMIT 10
```

## Resources by type

```sql
SELECT resource_type, COUNT(*) AS n FROM resources GROUP BY resource_type ORDER BY n DESC
```

## What changed a resource, and when

```sql
SELECT h.captured_at, h.action, r.operation, r.agent_id
FROM resource_history h LEFT JOIN runs r ON r.id = h.run_id
WHERE h.address = 'aws_s3_bucket.logs'
ORDER BY h.captured_at DESC LIMIT 10
```

`oxid history <address>` prints the same history for a person to read.

## One attribute, not the whole object

```sql
SELECT address, attributes_json->>'instance_type' AS instance_type
FROM resources WHERE resource_type = 'aws_instance'
```

Pick the attribute you need instead of `attributes_json`: a provider can copy a secret
into an attribute that is not marked sensitive, and that one is not redacted.
