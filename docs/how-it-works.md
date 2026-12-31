# How oxid works

```mermaid
flowchart LR
  cfg[".tf / .tofu files"] --> eval["Parser and evaluator"]
  eval --> planner["Planner: resource graph"]
  planner <-->|"gRPC, plugin protocol 5 or 6"| prov["Terraform providers"]
  planner --> apply["Apply: lock the resources it changes, check the versions of what it changes and reads"]
  apply <-->|gRPC| prov
  apply <--> db[("State database: SQLite or PostgreSQL. Resources with versions, history, runs, locks")]
  db --> query["oxid query: read-only SQL"]
```

1. oxid parses the configuration itself and starts each provider as a plugin, talking to it over
   gRPC. There is no `terraform` or `tofu` binary underneath.
2. The planner reads each resource's row, and its version, from the state database.
3. Apply takes a lock row for each resource it will change, in one transaction: all or none. A
   resource another run holds refuses the run (`lock_held`). Then it checks that nothing it changes
   or reads has a newer version than the plan saw (`plan_stale`). The resources a change reads are
   not locked, so they are checked again just before that change is made.
4. Each change is written to a journal before the provider call, then saved as the resource's new
   row with a history row, under the run's id. After a crash, the next run lists what may exist
   but is not in state.
5. Locks are released when the run ends. A running apply renews them. A crashed run's locks are
   taken back by the next run on the same host once the dead process misses a renewal (up to
   about 3 minutes), and expire after 10 minutes on other hosts.

More: [state, guardrails and crash safety](state-and-safety.md).

## Workspace lock vs per-resource lock

Terraform and OpenTofu backends lock a workspace's whole state for a run. oxid locks resources.

| | Workspace lock | oxid per-resource lock |
|---|---|---|
| What an apply locks | The whole state | The resources it changes |
| Two applies on different resources | The second waits or is refused | Both run |
| Two applies on the same resource | The second waits or is refused | The second is refused with the holder's name, or waits with `-lock-timeout` and then must plan again if the resource changed |
| An apply that reads a resource another run is changing | The second waits or is refused | Refused |
| Full destroy, `sync`, `import tfstate`, some `state` commands | Whole state | Whole workspace |

Per-resource locks help only when runs change different resources. Agents that change the same
resources still take turns.
