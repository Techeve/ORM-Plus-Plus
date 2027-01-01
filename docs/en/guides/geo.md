---
title: Geo-partitioning
description: Topology, geo modes and the home region per record.
sidebar:
  order: 8
---

The topology describes **which regions the cluster has**. It is cluster state,
not instance configuration: every instance declares the same topology (same
binary).

```go
orm.Topology(db,
	orm.Region("eu-central",   orm.Placement("ts_eu_central")),
	orm.Region("eu-southwest", orm.Placement("ts_eu_southwest")),
	orm.Region("na",           orm.Placement("ts_na")),
)
```

**Rules:**

- No `Topology` declaration ⇒ implicit region `local`. The simplest case needs
  zero geo code.
- **Add a region** = one more `orm.Region(...)` line + rollout. Additive, no
  special mode. `Migrate` reconciles partitions against the topology on
  **every** run, even without a new schema version. Rows of the new region move
  out of the DEFAULT partition, including ones written meanwhile; an aborted run
  resumes. While they move, writes wait, and on YugabyteDB the region's rows are
  missing from reads. A very large aggregate moves in one transaction. An
  instance with an older `SchemaVersion` does not add regions.
- **Remove a region** = drop it from the declaration, roll out, then call
  `db.RemoveRegion(ctx, name)`. The name must be registered, otherwise
  `ErrRegionNotActive`. If the region still holds data, the call fails with
  `ErrRegionHasData` and names the tables.
- On SQLite/single-region Postgres all regions collapse onto one — the
  declaration stays valid (behavioural-equality principle).

## Geo-partitioning is a core capability

As soon as a topology is declared, ORM++ partitions **every** table of a
non-GeoGlobal model by `geo` on PG/YB — CRUD tables, ES read models, event
logs, archives and snapshots. The API does not change. Existing
installations with unpartitioned tables are converted by `Migrate` itself.
Schedule the first `Migrate` after the upgrade into a quiet period, because the
tables are [rebuilt](#rebuilding-a-table).

### Access stays in the home region

In a context with `orm.WithTenant` **and** `orm.WithGeo`, every access to a
tenant-bound model touches only the rows of that home region: `Get`,
`GetForUpdate`, `Update`, `Upsert`, `Delete`, the query builder (`All`, `First`,
`Count`, `Exists`, `Iter`, `UpdateSet`, `Delete`), reference, restrict and
unique checks, and for event sourcing `Load`, `Refresh`, `AtVersion`,
`History`, `Stream`/`Watch` and `Append`. The query carries
`geo = '<home>'`, so Postgres/YugabyteDB read that partition only. If an
unrelated region goes down, the tenant's queries stay as fast as before —
without pruning, every query without a region filter runs into the timeout. A
lock on another region's partition, for instance during maintenance, does not
hold them up either.

Consequence: **a tenant's rows belong in the home region of the context.** A
record that lives elsewhere (via `SetGeo`, or written under another `WithGeo`)
is no longer visible to a context with a different home. An `Upsert` from that
context creates it there a second time (SQLite: `ErrUniqueConflict`).
`MoveTenant` remains the way to relocate a tenant with all its rows; afterwards
the context must carry the new home.

Not pruned:

- contexts without `WithGeo`, and topologies without regions,
- `orm.SingleTenant` and `TenantFree` models (their rows can live in any region),
- `GeoFlexible` models (the home is set per record and the context does not
  know it; replicas are still metadata only),
- `GeoGlobal` models (not partitioned),
- export, import, `MoveTenant`, `SetGeo` and `RebuildProjection`, which read
  across all partitions on purpose. The workers, by contrast, read only the
  partition of the region they work on.

The rule hangs on the topology, not the backend: SQLite prunes identically
(behavioural parity).

Two things move into the engine because they have no native counterpart on
partitioned tables:

- **References to partitioned targets**: existence and tenant checks on
  write, `restrict` before delete, `setnull`/`cascade` emulated inside the
  delete transaction. If the database still has a foreign key although ORM++
  enforces the rule, because `ondelete` was changed later, `restrict` checks all
  regions.
- **Unique constraints**: uniqueness holds per region. In the home region ORM++
  reports a duplicate with `orm.ErrUniqueConflict`; the same value in another
  region goes unnoticed. A check across all regions would block every write
  while one region is down.
  - Without a home region (list above), `Insert`, `InsertMany`, `Update` and
    `Upsert` check all regions. `Insert`, `Update` and `Upsert` lock the values
    until the end of the transaction, so simultaneous writes cannot miss each
    other. `InsertMany`, `Import` and YugabyteDB up to 2024.2, which has no
    advisory locks, take no lock.
  - `UpdateSet` and `Append` check only the region of the row.
- **Primary keys:** without a home region, `Insert`, `InsertMany` and `Upsert`
  check an ID you supply yourself across all regions and tenants
  (`ErrUniqueConflict`). Two simultaneous inserts of the same ID in different
  regions can miss each other; in the home context an ID is unique per region
  only. If an ID exists in several regions, `Get` returns `ErrIntegrity`, and
  `Update`/`Delete` without a home region hit both rows.
  - A value that must be unique across all regions, such as a login name,
    belongs in a `GeoGlobal` model.
  - SQLite keeps all regions in one table and therefore always rejects the
    duplicate. Do not rely on that in tests on SQLite.

## Placement: turning the label into physical residency

Without `Placement`, a region is just a column value — the rows sit wherever
the database puts them. `orm.Placement("ts_eu_central")` names an **existing**
tablespace that ORM++ binds the region's partitions to.

ORM++ never creates tablespaces: replica count and placement blocks are an
operations decision. If the named tablespace does not exist, `Migrate` aborts
with `ErrPlacementNotFound` before any DDL runs.

```sql
-- Operations task, once per region (YugabyteDB):
CREATE TABLESPACE ts_eu_central WITH (replica_placement='{
  "num_replicas": 3,
  "placement_blocks": [
    {"cloud":"cloud1","region":"eu-central","zone":"eu-central-1a","min_num_replicas":3}
  ]}');
```

If all copies of a region share one zone, as they do here, set
[`--durable_wal_write=true`](/en/guides/performance/#yugabytedb) as well. Otherwise
a power failure there can cost confirmed changes.

Measured on a three-node cluster with one node per region — `yb_local_tablets`
per node, counted for the partitions of one CRUD table (event logs, archives
and snapshots follow the same pattern):

| Partition | eu-central | eu-southwest | na |
|---|---|---|---|
| `geo_firma_geo_eu-central` | 1 | 0 | 0 |
| `geo_firma_geo_eu-southwest` | 0 | 1 | 0 |
| `geo_firma_geo_na` | 0 | 0 | 1 |
| `geo_firma_geo_default` (unbound) | 3 | 0 | 0 |

:::caution[ALTER TABLE … SET TABLESPACE does not rebind]
The binding is only ever established by the partition's `CREATE TABLE`.
YugabyteDB accepts `ALTER TABLE … SET TABLESPACE`, reports "data movement
successfully initiated" and rewrites the catalog — but without
`ysql_beta_feature_tablespace_alteration` the tablets do not move. The catalog
would then claim a placement that does not exist. ORM++ therefore does not use
it: if an existing partition is not in the declared tablespace, `Migrate`
reports `ErrPlacementMismatch` instead of faking a rebind.
:::

## Rebuilding a table

When `Migrate` has to rebuild a table, for instance to partition it or to switch
it to `GeoGlobal`, ORM++ builds it under a temporary name (`<table>_ormppneu`),
fills it and swaps only at the end. The real name always holds the complete
state. The replaced table (`<table>_ormppweg`) is dropped afterwards.

- **Writes wait** on PostgreSQL until the rebuild is done. Reads continue. If the
  first swap fails because of running reads, reads wait too on the next attempt.
- **YugabyteDB** rejects writes during the rebuild with SQLSTATE `40001`. ORM++
  retries them like other write conflicts; if it takes longer, the caller gets
  the database error. Between the two renames the table is missing for a moment
  (`relation does not exist`). If the building instance fails, the write lock
  ends after 30 s.
- **Abort:** the old state stays in service, the next `Migrate` builds again.
- **Duplicates:** if rows violate a uniqueness, `Migrate` aborts and names table
  and columns. Clean them up in the table itself (keep one row per value) and run
  `Migrate` again.
- **Locks:** ORM++ waits for a schema change lock in short attempts, at most five
  minutes, and warns after one minute.
- **Export:** if a table is rebuilt during an export, the export ends with
  `ErrMigrationPending`; export again afterwards. A running export holds up the
  cleanup. After five minutes `Migrate` fails, the next start continues.
- **Other instances** wait in `Migrate` until the rebuild is done and take over
  if the building instance fails. An instance with an older `SchemaVersion` does
  not change the layout.

## Switching a partitioned model to GeoGlobal

If a geo-partitioned CRUD model switches to `orm.GeoGlobal()`, `Migrate`
[rebuilds](#rebuilding-a-table) the table: it is created unpartitioned in the
default placement, and the rows keep their geo label. `Migrate` creates the
foreign keys of child tables on the now unpartitioned target where the existing
data satisfies them; otherwise it logs a warning, and ORM++ enforces the delete
rule itself.

Rows are copied in batches of 5000 (by key range, each batch its own short
statement). A `statement_timeout` in the DSN therefore does not abort the switch
even with millions of rows. Regions that are no longer declared do not interfere.

Uniqueness then holds across all regions. Clean up duplicates across regions
before the switch, otherwise `Migrate` aborts.

**Event-sourced models** are not rebuilt by ORM++: `Migrate` reports with the
table name and procedure that read model, archive and snapshots must be
recreated by hand as plain tables (`CREATE TABLE`, `INSERT … SELECT`,
`DROP TABLE`, `RENAME`), or that the model should stay without `GeoGlobal`.

## Moving to another region

```go
// An organisation relocates to North America — every model at once:
err := db.MoveTenant(ctx, tenant, "na")

// Or a single record / a whole aggregate:
err = orm.Repo[Zone](db).SetGeo(ctx, zoneID, "na")
```

- `SetGeo` applies to every geo mode except `GeoGlobal`. Replica options stay
  reserved for `GeoFlexible`.
- On event-sourced models `SetGeo` moves the whole aggregate — event log,
  archive and read model together, otherwise geo pinning would break.
- `Export` and `Import` do not carry the replica list (`geo_replicas`) of a
  `GeoFlexible` record or aggregate.
- On partitioned backends the rows move **physically** into the target
  region's partition.
- Moved events, archived ones included, get fresh `seq` values at the tail of
  the target region (the geo sequence is monotonic per region). Projections
  there re-apply them as latecomers — at-least-once, idempotent.
- Before the first change `MoveTenant` checks that no ID of the tenant belongs
  to another tenant in the target region (`ErrUniqueConflict`).
- `MoveTenant` runs in batches and is idempotent: after an abort, calling it
  again resumes. A batch takes whole aggregates including archive and
  snapshots, at most 500 events; a larger aggregate moves on its own. Locks are
  held per batch.
- Whatever appears with the old home during the move, `MoveTenant` picks up in
  further passes, at most five. If something is still outside the target region
  then, it returns `ErrRegionHasData`.
- While an import, `Purge` or another move runs for the tenant, `MoveTenant`
  returns `ErrTenantBusy`.
- While a `ReplaceModel` is open, `MoveTenant` returns `ErrMigrationPending`,
  and on instances of the new version so does a `SetGeo` that would have to move
  something — run `FinalizeMigration` first.
- A move runs alongside workers and appends. Switch the home context
  (`WithGeo`) only after it has returned: until then, access in the target
  region does not find data that has not moved yet. Whatever is written with the
  old home after the return stays there — pause writes until you have switched,
  or call `MoveTenant` again afterwards.

## Geo modes per model

| Option | Meaning |
|---|---|
| `orm.GeoScoped()` | Each record lives in exactly one region (the normal case). |
| `orm.GeoGlobal()` | Model present in **all** regions (master data). Writes pay cross-region consensus. |
| `orm.GeoFlexible()` | **Per record**: the home region; further regions can be noted. |

## Geo in the context & replicas

```go
ctx = orm.WithGeo(ctx, "eu-central", orm.ReplicateTo("us-east", "ap-south"))
err := groups.Insert(ctx, g)   // home EU; US and AP are only noted

// Move later / change the entries:
err = groups.SetGeo(ctx, g.ID, "us-east", orm.ReplicateTo("eu-central"))
```

`WithGeo` sets the **data geo** (where a record belongs) — independent of the
instance geo. An EU instance may write a US record; it lands correctly in the
US partition (with latency).

**Replicas are so far only entries on the record:** ORM++ creates no read
copies. Every instance reads and writes directly in the home region.
`orm.WriteForwarding()` and `orm.WriteHomeOnly()` are deprecated and have no
effect.

If `WithGeo` names a region that is not part of the topology, reads and writes
return `ErrRegionNotActive`, also with `SingleTenant`, `TenantFree` and
`GeoGlobal`; `Watch` closes the channel. Without a topology there is only
`local`: `Insert`, `InsertMany`, `Upsert`, `Append` and `Import` reject any other
region, all other accesses ignore `WithGeo`.

**Geo pinning (ES):** the data geo sticks to the aggregate from its first
event. `WithGeo` sets the home region at creation; subsequent appends always
write to the home partition.
