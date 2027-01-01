---
title: Workers & cluster operation
description: StartWorkers, deployment patterns, failure behaviour.
sidebar:
  order: 9
---

## Start workers

```go
err := db.StartWorkers(ctx)
```

Starts this instance's background processing: projections, `OnEvent` reactors,
snapshot and archive workers, and migration shards where applicable.
Coordination via **leases with fencing** in the DB — per task exactly one
instance works cluster-wide, sticky; if it fails (lease TTL or `Close`) another
takes over. `ctx` cancellation or `db.Close()` stops the workers cleanly.

**A dead region does not hold up the others.** On Postgres/YugabyteDB every
declared region has its own worker for projection, reactors, snapshots and
archive, which reads only that region's partitions. If a region fails or hangs,
only its own task pauses: 30 s deadline, then a 10 s pause and a warning through
`log/slog`. The others carry on without delay, and the failed region catches up
on everything once it is back. Together the workers use at most half of the
connection pool; with fewer than four connections (`pool_max_conns`) they run one
after another and do wait for each other. Events from before the topology
(`geo = 'local'`) are only processed if you also declare `orm.Region("local")`. Regions come from the declared topology, not from a query across
all partitions. The instance heartbeat runs in its own loop and does not stall
while work hangs.

On YugabyteDB one single wait remains possible: the engine's own tables
(`ormpp_*`) are replicated across all regions. If the failed region held the
leader of one of them, access waits until another replica takes over (13 to 15 s
measured). To avoid that, keep the leaders in the region that matters most with
`yb-admin set_preferred_zones`.

## Deployment patterns

**One process (SQLite, desktop/demo):**

```go
db, _ := orm.Open(orm.SQLite("./app.db"))
registerModels(db)          // Register + Topology + SchemaVersion
db.Migrate(ctx)
db.StartWorkers(ctx)        // trivial: one region, one process
```

**N identical app instances (Postgres/Yugabyte):** identical code — each
instance calls `Migrate` (only the lease winner works) and `StartWorkers`
(leases distribute the work). No special case. While a table is being
[rebuilt](/en/guides/geo/#rebuilding-a-table), the others wait in `Migrate`.

**Dedicated worker processes:** same binary, the instance only serves
background work:

```go
db, _ := orm.Open(orm.Yugabyte(dsn),
	orm.InstanceGeo("eu-central"),
	orm.MigrationRole(orm.MigrationWorker),
)
registerModels(db)
db.Migrate(ctx)
db.StartWorkers(ctx)
<-ctx.Done()                // no HTTP server — workers only
```

## Failure behaviour

- **Worker failure:** the lease expires, another instance in the same region
  takes over at the checkpoint.
- **`Append`/CRUD during migration:** allowed at any time (online migration);
  the engine handles dual-write.
- **Broken aggregate** (error or panic in `Apply`/upcaster, or longer than 10 s):
  the others keep going. The projection skips it, reports it in the log and
  catches it up later.
- **Network split to the DB:** operations return pool errors; workers pause and
  resume at the checkpoint after reconnect.
