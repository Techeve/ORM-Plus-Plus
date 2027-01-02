---
title: API reference
description: Complete specification of ORM++'s public Go API.
sidebar:
  order: 4
---

This page is the complete implementation contract of the public Go API —
every signature documented here is implemented and runs behaviourally
identical on SQLite, PostgreSQL and YugabyteDB (identical test suite, CI
matrix). For a hands-on start with examples, see the
[guides](/en/guides/models/); for architecture background and the physical
schema, see [Architecture](/en/reference/architecture/).

```go
import orm "gitlab.techeve.de/techeve/orm-plus-plus"
```

## 1. Core principle

**Behavioural equality across all backends.** For the consuming application it is irrelevant which database sits underneath (SQLite, PostgreSQL, YugabyteDB). Every declaration is accepted and semantically fulfilled on every backend — natively where the DB can, emulated or collapsed where it cannot. App code **never** branches on the backend; the same application runs byte-for-byte identically on all three.

Consequences for the API:

- There is no function that reveals the backend (no `db.Kind()`). The one exception: the observability APIs (Section 10) show the *operator* the physical truth.
- A topology with five regions on SQLite is valid — SQLite implicitly has the single region `local`, and all declared regions map onto it. Responses from the behavioural API stay semantically correct.
- The application writes **no SQL** and knows no table, driver or dialect details.

---

## 2. Instantiation & connection

### 2.1 Open

```go
func Open(driver Driver, opts ...OpenOption) (*DB, error)
```

Builds the connection pool, validates the instance geo against the topology, registers the instance in the instance registry (with heartbeat) and loads the type dictionary. `Open` performs **no** schema changes — that is `Migrate`'s job (Section 8).

On PostgreSQL/YugabyteDB `Open` checks whether the backend knows advisory locks. Only if it rejects them does ORM++ work without them. If the check does not get through for any other reason, even after several attempts, `Open` fails.

**Drivers:**

```go
orm.SQLite(path string)      // embedded; demo/desktop/tests. WAL mode, one write connection.
orm.Postgres(dsn string)     // server, on-prem (pgx pool)
orm.Yugabyte(dsn string)     // distributed; DSN should include the regionally close endpoints
```

**SQLite in memory:** `orm.SQLite(":memory:")` is meant for tests only. Reads outside a transaction also see data of a transaction that is still open and may be rolled back. A database file does not have this limitation.

**SQLite file:** a new database file is created with mode `0600`, existing ones stay as they are. Deleted content is overwritten (`secure_delete`).

**TLS (Postgres/YugabyteDB):** if neither the DSN (`sslmode`) nor `PGSSLMODE` says anything about TLS and the connection to another machine may come up unencrypted, `Open` logs a warning. `sslmode=verify-full` is recommended.

**A database of its own:** ORM++ should ideally have a database of its own. If it shares one with other roles, those should not have `EXECUTE` on the advisory lock functions (`pg_advisory_*`, `pg_try_advisory_*`): a foreign lock under the same key holds ORM++ up.

**Options:**

| Option | Meaning | Default |
|---|---|---|
| `orm.InstanceGeo(geo string)` | Region this process runs in. Determines which background work (projection/migration shards) the instance may take on. | `"local"` |
| `orm.MigrationRole(role)` | `orm.MigrationNone` \| `orm.MigrationWorker` — may this instance take on backfill shards? | `MigrationNone` |
| `orm.AppVersion(v string)` | Application version, recorded in the instance registry (ops view). | `""` |
| `orm.DefaultSnapshotEvery(n int)` | Global snapshot default for all ES models. | `100` |
| `orm.EventTypePrefix(p string)` | Prefix for CloudEvents types, e.g. `"de.techeve.dns"`; applies to all models (Section 7.1). | module-path based |
| `orm.Integrity(p KeyProvider)` | Separate key for `orm.Verified()`. | derived from `Encryption` |

**Example — smallest sensible app (SQLite, no geo, no multi-tenant operation):**

```go
db, err := orm.Open(orm.SQLite("./app.db"))
if err != nil { ... }
defer db.Close()
```

**Example — cluster instance (Yugabyte, US-East region, allowed to migrate):**

```go
db, err := orm.Open(orm.Yugabyte(dsnUSEast),
    orm.InstanceGeo("us-east"),
    orm.MigrationRole(orm.MigrationWorker),
    orm.AppVersion("1.4.2"),
)
```

### 2.2 Close

```go
func (db *DB) Close() error
```

Deregisters the instance (leases released, workers stopped) and closes the pool.

---

## 3. Topology (geo regions)

The topology describes **which regions the cluster has**. It is cluster state (table `ormpp_geo_regions`), not instance configuration: every instance declares the same topology (same binary); whoever wins the bootstrap lease during `Migrate` applies the diff. There is no special "first instance".

```go
func Topology(db *DB, regions ...RegionDecl)
func Region(name string, opts ...RegionOption) RegionDecl

orm.Placement(tablespace string)   // PG/YB: name of an EXISTING tablespace

func (db *DB) RemoveRegion(ctx context.Context, name string) error
```

**Example:**

```go
orm.Topology(db,
    orm.Region("eu-central",   orm.Placement("ts_eu_central")),
    orm.Region("eu-southwest", orm.Placement("ts_eu_southwest")),
    orm.Region("na",           orm.Placement("ts_na")),
)
```

**Rules:**

- No `Topology` declaration ⇒ implicit region `local`. The simplest case needs zero geo code.
- **Add a region** = one more `orm.Region(...)` line + rollout. Additive, no special mode. `Migrate` reconciles partitions against the topology on **every** run, even if the schema version stays the same. Rows of the new region that sat in the DEFAULT partition move along, including ones written meanwhile. An aborted run resumes with the next `Migrate`; if duplicate values are in the way, `Migrate` names the table. While the rows move, writes wait, and on YugabyteDB the region's rows are missing from reads; a very large aggregate moves in one transaction. An instance with an older `SchemaVersion` does not add regions.
- **Remove a region** = drop it from the declaration, roll out, then call `db.RemoveRegion(ctx, name)`. The name must be registered, otherwise `ErrRegionNotActive`. If the region still holds data, the call fails with `ErrRegionHasData` and names the affected tables — moving data is the job of `MoveTenant`/`SetGeo`. Merely leaving it out of `Topology` removes nothing: old instances in a rollout may still know the region.
- On SQLite/single-region Postgres all regions collapse onto one — the declaration stays valid (core principle).

**Geo-partitioning is a core capability — it applies to all tables:**

As soon as a topology is declared, **all** tables of a non-GeoGlobal model are LIST-partitioned by `geo` on PG/YB: CRUD tables, ES read models, event logs, archives and snapshots. The primary key physically contains the partition key (`(pk, geo)` or `(aggregate_id, aggregate_seq, geo)`); the API does not change. In the home context (`WithTenant` ≠ `SingleTenant` plus `WithGeo`, tenant-bound model, not GeoFlexible/GeoGlobal) every access is pruned to `geo = <home>`; without `WithGeo`, for `SingleTenant`, `TenantFree`, export/import/`MoveTenant` they read across all regions; the workers read only the partition of their region. `Migrate` converts existing installations with unpartitioned tables itself; schedule the rebuild into a quiet period. GeoGlobal models stay unpartitioned: by definition they are in all regions.

**Rebuilding a table:** for partitioning and for switching a CRUD model to `GeoGlobal`, `Migrate` builds the table under a temporary name (`<table>_ormppneu`), fills it, compares the row count and swaps only at the end. The real name always holds the complete state; the replaced table (`<table>_ormppweg`) is dropped afterwards.

- PostgreSQL: writes wait, reads continue. If the first swap fails because of reads, reads wait too on the next attempt.
- YugabyteDB: writes are rejected with SQLSTATE `40001` and retried like other write conflicts. The lock ends 30 s after its holder has failed. Between the two renames the table is missing for a moment. A swap aborted there is finished by the next `Migrate`.
- If the rebuild aborts, the old state stays in service; the next run builds again. If rows violate a uniqueness, `Migrate` names table and columns; clean up in the table itself.
- ORM++ waits for schema change locks in short attempts (PostgreSQL: `lock_timeout` 3 s, 1 s pause), warns after one minute and gives up after five.
- An export during which a table is rebuilt ends with `ErrMigrationPending`. A running export holds up the cleanup; after 5 minutes `Migrate` fails, the next start continues.
- Other instances wait in `Migrate` and take over if the builder fails. An instance with an older `SchemaVersion` does not change the layout.

Because a unique on a partitioned table has to include the partition key, two things can no longer be expressed natively and move into the engine — **bound to the topology, not the backend**, so that SQLite behaves the same (one exception for unique, see below):

- **FKs to partitioned targets** are omitted from the DDL. The engine keeps checking: the reference target on every write (`ErrInvalidReference`), restrict before delete (`ErrReferenceInUse`), `ondelete=setnull/cascade` emulated inside the delete transaction (recursively, restrict protection at every level). If the database still has a foreign key although the engine enforces the rule, because `ondelete` was changed later, restrict checks all regions. FKs that remain possible (to `ormpp_tenants`, to GeoGlobal targets) stay in the DDL. Section 5.4 lists where else a foreign key is missing.
- **Unique constraints** apply per region, the index contains the geo. In the home context, `Insert`, `InsertMany`, `Update` and `Upsert` also check the home region only; the same value in another region goes unnoticed. A check across all regions would block every write while one region is down. Outside the home context these four calls check all regions. `Insert`, `Update` and `Upsert` lock the values until the end of the transaction (advisory locks), so simultaneous writes cannot miss each other. `InsertMany`, `Import` and YugabyteDB up to 2024.2 without advisory locks take no lock. `UpdateSet` and `Append` check only the region of the row. A value that must be unique across all regions belongs in a `GeoGlobal` model. **SQLite** keeps all regions in one table and therefore always rejects the duplicate.

`Upsert` runs in two steps on geo models: UPDATE by pk, otherwise INSERT. Outside the home context the UPDATE finds the record in any region. In the home context it searches only there: if a `SetGeo` moved the record to another region, `Upsert` creates it a second time in the home region (SQLite: `ErrUniqueConflict`). After a move, write with the new region in the context.

**Primary keys across regions:** outside the home context, `Insert`, `InsertMany` and `Upsert` check an ID you supply yourself on geo models with several regions across all regions and tenants (`ErrUniqueConflict`); generated IDs do not need that. Two simultaneous inserts of the same ID in different regions can miss each other. In the home context an ID is unique per region only. If an ID already exists in several regions, `Get` returns `ErrIntegrity`, and `Update`/`Delete` outside the home region hit both rows.

**Placement — physical residency:**

`orm.Placement("ts_eu_central")` names an **existing** tablespace. ORM++ never creates tablespaces: replica count and placement blocks are an operations decision, not an ORM decision. If the tablespace does not exist, `Migrate` aborts with `ErrPlacementNotFound` before any DDL runs.

```sql
-- Operations task, once per region (YugabyteDB):
CREATE TABLESPACE ts_eu_central WITH (replica_placement='{
  "num_replicas": 3,
  "placement_blocks": [
    {"cloud":"cloud1","region":"eu-central","zone":"eu-central-1a","min_num_replicas":3}
  ]}');
```

The binding only happens at the partition's `CREATE TABLE`:

```sql
CREATE TABLE "zone_events_geo_eu-central" PARTITION OF "zone_events"
  FOR VALUES IN ('eu-central') TABLESPACE "ts_eu_central";
```

On YugabyteDB `WITH (COLOCATION = false)` additionally precedes `TABLESPACE`: in a colocated database the tablespace would otherwise have no effect, without any error.

`ALTER TABLE … SET TABLESPACE` is **no substitute** and ORM++ does not use it: YugabyteDB reports "data movement successfully initiated" and rewrites `reltablespace`, but does not move the tablets without `ysql_beta_feature_tablespace_alteration` — the catalog would then claim a placement that does not exist. So if an existing partition is not in the declared tablespace, `Migrate` reports `ErrPlacementMismatch` instead of faking a rebind. A real rebind means `DETACH` → recreate with tablespace → copy → `ATTACH` and remains a deliberate operations task.

---

## 4. Context: tenant & geo

Tenant and geo are the **mandatory scope of every data operation** and hang off the `context.Context` — never off function signatures.

```go
func WithTenant(ctx context.Context, tenant uuid.UUID) context.Context
func WithGeo(ctx context.Context, home string, opts ...GeoOption) context.Context

orm.ReplicateTo(regions ...string)   // note further regions on the record (GeoFlexible only)
orm.ReplicateAll()                   // note all regions, future ones too
```

**Rules:**

- Missing tenant ⇒ `orm.ErrNoTenant` (fail-closed). Nothing runs tenant-less by accident. Single-tenant apps set a constant tenant once at startup.
- Missing geo ⇒ the topology's default region (`local` if no topology is declared); with a multi-region topology and no default ⇒ `orm.ErrNoGeo`.
- `WithGeo` sets the **data geo** (where a record belongs) — independent of the instance geo. An EU instance may write a US record; it lands correctly in the US partition (with latency).
- `WithGeo` with a region that is not part of the topology ⇒ `orm.ErrRegionNotActive`, on reads as on writes, also with `SingleTenant`, `TenantFree` and `GeoGlobal`; `Watch` then closes the channel.
- Without a topology there is only `local`: `Insert`, `InsertMany`, `Upsert`, `Append` and `Import` reject any other region with the same error, all other accesses ignore `WithGeo`.

**Example — typical request handler:**

```go
func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
    ctx := orm.WithTenant(r.Context(), tenantFromAuth(r))
    ctx = orm.WithGeo(ctx, regionFromUser(r))
    // ... all ORM calls with this ctx
}
```

### 4.1 Tenant registry (built in)

Tenants do not come from the app — ORM++ ships them as a system model (`ormpp_tenants`, created at bootstrap, `GeoGlobal` so every region can validate locally):

```go
tenants := db.Tenants()

t, err := tenants.Create(ctx, orm.TenantInfo{Name: "ACME GmbH"})   // ID: UUIDv7
t, err  = tenants.Get(ctx, id)
list, err := tenants.List(ctx)
err     = tenants.Archive(ctx, id)   // no hard delete: blocks new writes,
                                     // existing data stays readable
err     = tenants.Activate(ctx, id)  // undoes Archive, the data stays as it is;
                                     // ErrImportIncomplete after an aborted import

// GDPR: full data export of a tenant (JSON Lines, all models
// incl. events, snapshots and archive):
err = tenants.Export(ctx, id, w)

// Right to be forgotten: physical deletion of ALL of the tenant's data across
// every table, event, snapshot and archive. Only the engine knows all the
// locations, including the old tables and pending changes of a running
// migration. Two-stage: tenant must be archived (else
// ErrTenantNotArchived); the operation is audited in ormpp_schema_history.
err = tenants.Purge(ctx, id)

// Restore a backup: the export stream turns tenant X back into tenant X.
// Replace, don't merge — the target must be empty or archived (else
// ErrTenantNotEmpty); an aborted import leaves it visibly incomplete
// (status "importing", ErrImportIncomplete on every write), and repeating
// it reaches the correct end state. Only one import, Purge or MoveTenant runs
// per tenant (else ErrTenantBusy).
err = tenants.Import(ctx, id, r)
err = tenants.Import(ctx, id, r, orm.AllowSchemaDrift())  // foreign schema state
err = tenants.Import(ctx, id, r, orm.AllowUnsigned())     // export without a verifiable signature
```

`orm.SingleTenant` is a tenant created automatically at bootstrap for single-tenant apps.

#### Backup & restore (`Import`)

`Export` is the GDPR access request; together with `Import` it is a backup. The export contains every stored field in plain text, including encrypted ones and those tagged `json:"-"` (under `hidden`) — protect it accordingly. A `string` field that is not valid UTF-8 is additionally stored base64-encoded under `bytes`, so `Import` writes it back unchanged. Events are numbered in `sequence` from 1 within each export. The contract:

| Topic | Guarantee |
|---|---|
| Semantics | **Replace, don't merge.** The target must be `active` and empty (else `ErrTenantNotEmpty`) or `archived` — then the import replaces what is there. An `Archive` during the import stays in effect. |
| Checking | **Before the first change** the import checks the whole stream, for an empty tenant too: signature, header, known models, unique IDs, events of each aggregate together and without gaps, `Apply` and upcasters, readable snapshots, storable values (Section 5.2), `enum`, `unique` and references. Aggregate, row and event IDs must not belong to another tenant in any region; the event IDs are checked once more before the tenant is released. If anything fails, the tenant stays as it was (`ErrInvalidExport`, `ErrInvalidValue`, `ErrUniqueConflict`, `ErrInvalidReference`). The import does not enforce `required`; only an empty required reference with a foreign key is `ErrRequiredField`. |
| Signature | With `orm.Integrity` or `orm.Encryption`, `Export` signs the export in its terminator line. `Import` always refuses an altered export (`ErrInvalidExport`). An export without a signature or with an unknown key, for instance from an older version or from an installation with a different key, is accepted only with `orm.AllowUnsigned()`. After a key rotation `Key(id)` must still supply the old key. An installation without keys neither signs nor verifies. |
| Size | A record (one row, event or snapshot) may be at most 64 MiB, otherwise `ErrInvalidExport`. |
| Temporary file | The pre-check reads the stream twice. An `io.ReadSeeker` (file) is rewound; any other stream is stored encrypted in `os.TempDir()` and removed afterwards. |
| Concurrency | One import, `Purge` or `MoveTenant` runs per tenant, also across instances; the second call gets `ErrTenantBusy`. Of two simultaneous imports with the same IDs, at most the one that finishes first succeeds. If other instances are alive, the import waits about 16.5 s before writing, until none of them considers the tenant writable from its cache. |
| Abort | No silent half state: during the import the tenant sits at `importing` and every write fails with `ErrImportIncomplete`, as does `Export`. If the import has changed nothing yet, the tenant gets its previous status back, otherwise the status stays. Running it again discards the remains and starts over. If the import refuses the stream without changing anything, `Activate` makes a previously archived tenant writable again with its old data. |
| Truncated stream | The export ends with a terminator line (`{"type":"end"}`). Without it the import refuses with `ErrImportIncomplete` — a half-written backup point would otherwise look like a whole one. |
| Encryption | The export carries `encrypted` fields in clear text; the import re-encrypts them with the target database's **current** key. An import is therefore also the path for a key rotation. |
| Geo | The **target's** home region applies, not the export's — the same semantics as `MoveTenant`. With several regions `orm.WithGeo` is mandatory (`ErrNoGeo`). Without a topology it stays `local`. |
| References | Apply within the tenant only (`ErrInvalidReference`). If a target is missing altogether and no foreign key points at it (for instance event-sourced, geo-partitioned or a reference field added later; ORM++ reads this from the database), the import takes over the reference as it was and reports it as a warning in the log. |
| Read models | Read models and snapshots are **not** taken from the stream: the read models come from the imported events, snapshots are created by the worker. |
| Reactors | `OnEvent` reactors receive the events only after the import has ended; while it runs, the region's reactor waits. It skips the remains of an aborted import. |
| Continuing | Events land at the end of the target region's geo sequence. `Append` continues seamlessly; `WaitFor` and projections behave as on grown data. |
| Schema state | The header carries `schema_version` and the model checksum. If either differs or is missing (exports before v1.3.0 carry neither), the import refuses with `ErrExportSchemaMismatch`. `orm.AllowSchemaDrift()` allows it deliberately: event payloads then run through the upcaster chain, rows are matched by field name. The import accepts older event versions if a complete upcaster chain leads to the declared version, also in a new database; other undeclared types ⇒ `ErrUnknownEventType`. |
| Memory | The stream is processed in batches, never read as a whole. |
| Audit | One row in `ormpp_schema_history` (`tenant-import`), as with `Purge`. |

Importing into a **freshly created** tenant (cloning, staging) works the same way — the rows take the target's tenant ID. One limitation: primary keys are unique per table, not per tenant. A clone into the **same** database therefore collides with the original's IDs; staging clones belong in a database of their own (`ErrUniqueConflict`, for aggregate IDs too).


**Tenant rules (not switchable off):**

1. **Insert verification:** every write (`Insert`, `Update`, `Upsert`, `Delete`, `UpdateSet`, `SetGeo`, `Append`) checks the context tenant ID against the registry — unknown or archived ⇒ `orm.ErrUnknownTenant`. Exception: `OnEvent` handlers and `BatchScript`s may write to archived tenants with their context, so that pending events and migrations can finish. Enforced engine-side (an in-memory cache of the registry, invalidated via the event chain) plus an FK constraint where the DB supports it natively; behaviour is identical across all backends. An instance remembers an unknown ID for one second; a tenant newly created elsewhere is known at the latest after that.
2. **Write-once:** `tenant_id` is set at insert and immutable afterwards. The engine never includes the field in an `UPDATE`; there is no API to reassign a record to another tenant (tenant merging would be an explicit, audited admin operation, stage 2).
3. **Scope in every operation — including by ID:** all queries, updates and deletes automatically filter on the context tenant; including `Get`/`Update`/`Delete` by primary key. A record of a foreign tenant addressed by ID behaves exactly as if it didn't exist (`ErrNotFound`). Non-ID filters without a tenant are impossible by construction (fail-closed context).

---

## 5. Declaring models

### 5.1 Registration

```go
func Register[T any](db *DB, mode ModelMode, opts ...ModelOption)

orm.CRUD()            // classic persistence
orm.EventSourced()    // event sourcing (struct must embed orm.Aggregate)
```

Registration happens at startup, before `Migrate`. The registry validates the struct (tags, PK, embedding) and compiles the mapping plan once (no reflection in the hot path). What it cannot deliver, `Migrate` reports as an error:

- an embedded struct with exported fields (other than `orm.Aggregate`): write the fields into the model, keep it as a named field with `orm:"json"`, or exclude it with `orm:"-"`.
- other embedded values (named scalars, `time.Time`, interfaces) and unexported fields with an `orm` tag: write them as a named, exported field.
- a field on an engine column (`geo`; `tenant_id` in tenant-bound models; `geo_replicas` with `GeoFlexible`, also on EventSourced models) or on the search column `<column>_lookup` of a `lookup` field.
- `orm.Unique`/`orm.Index` without fields, with an unknown field, or over an `encrypted` field without `lookup`.
- a very long model name if two of its tables would have the same name on PostgreSQL after clipping to 63 characters.
- models that claim the same table, side tables (`_events`, `_events_archive`, `_snapshots`) and partitions included.
- a model name that is taken: starting with `ormpp_`, `pg_`, `sqlite_`, ending with `_ormppneu`, `_ormppweg`, `_vorgeo`, `_vorglobal`, or the name of an index or primary key of a registered model.
- a field on a system column (`xmin`, `xmax`, `cmin`, `cmax`, `ctid`, `tableoid`, `ybctid`) and two fields on the same column, even if only after clipping to 63 bytes.
- equal JSON names in a struct behind `orm:"json"` or in an event payload. In the model itself, ORM++ carries such fields separately in export, import and snapshot.

All rules with examples: [names of models and fields](/en/guides/names/).

**Scope options:**

| Option | Meaning |
|---|---|
| `orm.TenantFree()` | Model without a tenant column and without a tenant filter — for **technical tables holding no user data** (configuration, lookup values, job state). Operations work even with a context that has no tenant. Tenant-scoped models remain the default; this option is the documented exception. |
| `orm.Verified()` | Check value per row: changes made without ORM++ are detected on read (Section 5.6). |

**Composite indexes & constraints** (model options; field names are Go field names):

```go
orm.Register[Record](db, orm.CRUD(),
    orm.Unique("ProjectID", "Name"),       // unique constraint across several columns
    orm.Index("Status", "CreatedAt"),      // composite secondary index, tenant_id first
)
```

Tenant and geo columns are automatically included in unique constraints (uniqueness applies per tenant, with a topology per region: Section 3). Note for YugabyteDB: secondary indexes are distributed indexes there with corresponding write costs — the registry accepts the declaration unchanged, behaviour is identical; the cost trade-off is documented in the operations chapter.

**Geo modes** (model option, default `GeoScoped`):

| Option | Meaning |
|---|---|
| `orm.GeoScoped()` | Each record lives in exactly one region (the normal case). |
| `orm.GeoGlobal()` | Model present in **all** regions (master data: tenants, users, plans). YB: one unpartitioned table whose replication is determined by the cluster configuration. Writes pay cross-region consensus — unsuitable for write-heavy models (the registry warns). |
| `orm.GeoFlexible()` | **Per record**: the home region. `ReplicateTo`/`ReplicateAll` note further regions; so far these are only entries on the record, there are no read copies, and every instance writes directly to the home region. `orm.WriteForwarding()` and `orm.WriteHomeOnly()` are deprecated and have no effect. |

**Snapshot options** (ES models only, override the global default):

```go
orm.SnapshotEvery(n int)             // every n events per aggregate
orm.SnapshotMaxAge(d time.Duration)  // OR condition: at the latest after d
orm.SnapshotKeepLast(n int)          // retention, default 2
orm.SnapshotDisabled()               // pure logs, never loaded folded
```

### 5.2 Struct tags (CRUD models and read models)

```go
type ProviderAccount struct {
    ID        orm.ID    `orm:"pk"`
    Name      string    `orm:"index"`
    Email     string    `orm:"unique"`
    Labels    []string  `orm:"json"`
    Version   int64     `orm:"version"`      // optimistic locking
    CreatedAt time.Time `orm:"autocreate"`
    UpdatedAt time.Time `orm:"autoupdate"`
    Notes     string    `orm:"deprecated"`   // marked, dropped at finalisation
}
```

| Tag | Meaning |
|---|---|
| `pk` | Primary key (exactly one; `orm.ID` is UUIDv7) |
| `index` | Secondary index; in tenant-bound models `tenant_id` comes first |
| `prefix` | Index for searching by the start of a value (`orm.Prefix`); `string` fields without `json` and `encrypted` only. `OrderBy` on the field then sorts without telling A–Z from a–z, all other characters by their bytes (`Ä` after `z`). `Gt`/`Lt` still compare the value itself: page with `Limit`/`Offset`, not from the last name |
| `unique` | Unique per tenant: index with `tenant_id` first; with a topology per region (Section 3) |
| `json` | Nested values as a JSON(B) column (v1; sub-tables in stage 2) |
| `version` | Column for optimistic locking on `Update` |
| `autocreate`, `autoupdate` | Timestamp maintenance by the engine |
| `ref=Model[,ondelete=…]` | Reference to another model (Section 5.4). The reference column gets its own index without `tenant_id` (deleting the target searches by it alone), unless a key already starts with it |
| `enum=a\|b\|c` | Value set for string fields: native CHECK constraint where supported, engine-checked everywhere — invalid value ⇒ `orm.ErrInvalidValue`, an empty one too if `""` is not in the set and no `default` applies |
| `default=…` | Default value when the field holds the zero value on creation (string, number and bool fields; not combinable with `required`) |
| `encrypted` | Field is stored encrypted (Section 5.5) |
| `lookup` | Blind index for an `encrypted` field: equality queries and `unique` despite encryption (Section 5.5) |
| `immutable` | Write-once: set at insert, immutable afterwards — the engine never includes the field in an `UPDATE` (same behaviour as `tenant_id`) |
| `required` | Must be explicitly set at insert: zero value ⇒ `orm.ErrRequiredField`. `Update`, `UpdateSet` and `Append` must not empty the field either |
| `deprecated` | Field is marked for removal (expand/contract, Section 8) |
| `-` | Field is not persisted |

**Nullability** follows the Go type, not a tag: non-pointer fields are `NOT NULL` (the Go zero value is the default), pointer fields (`*string`, `*time.Time`) allow `NULL`. When a new version adds such a field, existing rows get the `default` value or otherwise the zero value, exactly like an insert with an empty field. `required` tightens this for non-pointer fields: even the zero value is disallowed at insert — the value *must* be deliberately set. If a required field later becomes a pointer or `enum` gets more values, `Migrate` loosens the existing column (Section 8.2).

**Storable values:** these values cannot be stored ⇒ `orm.ErrInvalidValue`:

- times with a year outside 0–9999 (UTC), `NaN`, `±Inf` and `uint64` above `math.MaxInt64` — on writing, in query values and in `default`.
- Text with a NUL byte or invalid UTF-8, also in JSON and event payloads. Older SQLite data may contain such text: it survives `Update`, rebuilds and `Import` as long as it does not change.
- JSON with `\u0000` or nested deeper than 1000 levels.
- Times in JSON and event payloads whose zone offset has seconds (such as local time before 1900): JSON writes whole minutes only, so the instant would shift. Convert to UTC first.
- Duplicate keys in newly written JSON (for instance from `any` or a custom `MarshalJSON`). Already stored ones do not hold up import or rebuild.

`-0.0` is stored as `0.0` in number fields, the same on every backend.

If a stored value does not fit the number type of the field, reading ends with `orm.ErrInvalidValue`, also during export.

**Sizes:** indexed text is limited to 1500 bytes per index on all backends (`string`, `[]byte` and `json` fields in `index`, `unique`, `prefix` and composite indexes; `encrypted` does not count). JSON numbers must fit into `float64` and may have at most 400 digits when written out. Otherwise `orm.ErrInvalidValue`. An existing value above the limit may stay on `Update` and `Upsert` as long as it does not change.

You do **not** declare `tenant_id` or the geo columns — they are implicitly present in every table (except `TenantFree` models) and are controlled exclusively via the context.

### 5.3 Full declaration example

```go
// CRUD, tenant-scoped, one region per record:
orm.Register[ProviderAccount](db, orm.CRUD())

// CRUD master data, present everywhere:
orm.Register[Tenant](db, orm.CRUD(), orm.GeoGlobal())

// CRUD, region selectable per record:
orm.Register[SyncGroup](db, orm.CRUD(),
    orm.GeoFlexible(),
)

// Event-sourced (details in Section 7):
orm.Register[DNSZone](db, orm.EventSourced(),
    orm.Events(
        orm.E[ZoneCreated]("zone.created"),
        orm.E[RecordAdded]("zone.record_added"),
        orm.E[ZoneDeleted]("zone.deleted"),
    ),
    orm.SnapshotEvery(200),
    orm.SnapshotKeepLast(2),
)
```

### 5.4 References between models

Relationships are declared via the `ref` tag and secured with the same double enforcement as tenant: engine check on all backends plus an FK constraint where the DB supports it natively — behaviour identical everywhere.

```go
type Document struct {
    ID        orm.ID `orm:"pk"`
    Title     string `orm:"required"`
    CreatedBy orm.ID `orm:"ref=User,immutable,required"`   // creator: required, immutable
    ProjectID orm.ID `orm:"ref=Project,ondelete=cascade"`  // document dies with the project
    ReviewerID *orm.ID `orm:"ref=User"`                    // optional (pointer ⇒ NULL allowed)
}
```

**Rules:**

1. **Insert/update verification:** the referenced record must exist — otherwise `orm.ErrInvalidReference`. Checked in the same step as tenant verification.
2. **Tenant coupling:** references may only point to records of the **same tenant** (exception: the target model is `TenantFree` or `GeoGlobal` master data). A `TenantFree` model may **not** reference a tenant-scoped model — registration already rejects that, because without a tenant scope the reference couldn't be checked unambiguously.
3. **Delete behaviour** (`ondelete`, default `restrict`): `restrict` — deleting the target fails while references exist (`orm.ErrReferenceInUse`); `cascade` — dependent records are deleted too; `setnull` — the reference field becomes `NULL` (allowed only on pointer fields, otherwise a registration error).
4. **Target types:** references always point at the primary key. The target may also be an ES model — checked against its read model. A delete event (such as `ZoneDeleted`) triggers no `ondelete` rule: the read-model row stays, and the application takes care of references to the aggregate.
5. **Geo:** references across region boundaries are allowed (e.g. `GeoGlobal` master data is always checkable locally); for `GeoScoped` targets in foreign regions the engine checks remotely — with latency, but correctly (the behavioural-equality core principle).
6. **Without a foreign key:** there is none for references to ES models and to geo-partitioned targets, for reference fields in ES read models, and for fields added later to an existing table. During `Migrate` ORM++ reads what the database enforces itself and takes over the target check and `restrict`/`cascade`/`setnull` there — also when the delete rule changes later. Two limits: if the database still has the stricter `RESTRICT`, the result stays `ErrReferenceInUse`. Existing orphaned references are left as they are.
7. **Foreign keys and rebuilds:** `Migrate` does not retrofit foreign keys for new fields. When it rebuilds a table (new topology, `GeoGlobal`), the table only gets back those it had before. When a target switches to `GeoGlobal`, it creates the keys of the child tables where the existing data satisfies them, otherwise it logs a warning.
8. **Reference fields in ES models:** there `ondelete` changes the read model only (`cascade` removes the row, `setnull` clears the field), not the event log. A later event or a rebuild writes what the log says again.

No eager loading in v1 — references are an integrity tool; loading is explicit (`orm.Repo[User](db).Get(ctx, doc.CreatedBy)`). Convenience loading (joins/preload) is stage 2.

### 5.5 Field encryption

Fields with the `encrypted` tag are encrypted by the engine before writing (AES-256-GCM) and transparently decrypted on read — identical on all backends, the DB only ever sees ciphertext (`BYTEA`/`BLOB`).

```go
type ProviderAccount struct {
    ID     orm.ID `orm:"pk"`
    Name   string `orm:"index"`
    APIKey string `orm:"encrypted,required"`
}

db, err := orm.Open(orm.Postgres(dsn),
    orm.Encryption(orm.StaticKey(keyFromKMS)),   // required as soon as a model uses `encrypted`
)
```

**Rules:**

- `orm.Encryption(provider)` is an `Open` option; without it `Migrate` fails for models with `encrypted` fields. `orm.StaticKey([]byte)` (32 bytes) is the simplest provider; the `orm.KeyProvider` interface (current key + lookup by key ID) is rotation-ready from day one — every ciphertext carries the ID of the key used, rotation happens lazily on the next write.
- `encrypted` applies to `string` and `[]byte` fields (also pointers) and is not combinable with `pk`/`index`/`json`/`version`/`default`/`enum`/`ref`; `unique` works only together with `lookup` (below).
- Encrypted fields are **not indexable, filterable or sortable** (`Where`/`OrderBy` on an `encrypted` field ⇒ query error) — the DB cannot meaningfully compare ciphertext. `UpdateSet` encrypts engine-side. Exception: `lookup` fields allow equality (below).
- **Empty cells:** an empty text is stored encrypted, too. An empty blob arises only when a mandatory `encrypted` column is added later or an instance with an older schema creates rows; it reads like `NULL` as the zero value (pointers stay `nil`). `Migrate` fills such cells with an encrypted empty value, pointer fields with `NULL`. With `RequireBound`, an empty blob is `ErrUnboundCiphertext` afterwards: from the first start at least one day after filling, once the migration is completed with `FinalizeMigration` and no instance with an older schema is left in the registry. `NULL` always stays allowed; to detect that as well, use `orm.Verified`.
- **Bound to its place:** the checksum of every value covers table, column, tenant and primary key. If someone with write access to the database copies a value into another row, decryption fails. Replaying an older value of the same cell is not detected. This is why `UpdateSet` on an encrypted field writes row by row.
- **Existing data:** `Migrate` binds older values, repeating this on every start for one day (rolling upgrade). Values that cannot be decrypted are left alone and logged. If an instance that cannot read bound values is still running, `Migrate` waits about a minute and then fails — first bring every instance to a version that reads them. Afterwards you can only go back to a version that reads bound values.
- **Rejecting unbound values:** once a table's existing data is bound, ORM++ stops accepting unbound values there on its own (`ErrUnboundCiphertext`): at the earliest one day after the conversion, once no older instance is left in the registry and no unbound value remains. As long as some remain, `Migrate` warns and they stay readable. If an older instance writes again, or the conversion state is missing (restore), the rejection does not apply. If the same old ciphertext sits in several columns or under several tenants, it stays unbound, and the log asks to set the value again through the application. Someone who can write to the database can lift this automatic rejection.
- **`orm.RequireBound()`:** turns the rejection on for good: `orm.Encryption(keys, orm.RequireBound())`. Turn it on once existing data is converted. If anything is left, `Migrate` returns `ErrUnboundCiphertext`. Only with it are empty cells rejected too (see above); empty cells from columns added later do not block the start.
- **v1 scope:** `encrypted` works on CRUD models. On event-sourced models (snapshots and event payloads, also in nested types; `lookup` likewise) it is currently rejected at `Migrate` and follows in a later version. It is rejected inside an `orm:"json"` field too, because that is stored in plain text in the database: declare a secret as a field of its own or exclude it with `json:"-"`.

**Searchable encryption (`encrypted,lookup`, since v1.4.0):** fields used as a login or search key (email, user name) need equality despite encryption. With the additional `lookup` tag the engine maintains a deterministic index column `<column>_lookup` next to the ciphertext column — a blind index.

```go
type Identity struct {
    ID    orm.ID `orm:"pk"`
    Email string `orm:"encrypted,lookup,unique"`
}

ident, err := orm.Query[Identity](db, ctx).Where(orm.Eq("Email", input)).First()
```

- **Mechanics:** the index is HMAC-SHA-256 over table, column, tenant and the normalised plain text. It uses a random index key of its own, stored in `ormpp_lookup_key` and wrapped with the master key. The DB sees ciphertext plus the index (33 bytes), never the plain text. Deliberate trade-off of a blind index: *equality patterns* within one column of a tenant are visible to the DB (same values → same index), the values are not.
- **Normalisation:** `strings.ToLower` + `TrimSpace` — for stored values and query parameters alike. Equality is therefore case-insensitive and ignores surrounding whitespace. `lookup` exists on `string` fields only.
- **Comparison on read:** the index column is not bound to its row. If an equality search finds a row whose decrypted value does not match, `First`/`All`/`Iter` return an error, and so do `UpdateSet` and `Delete`: they read the hits locked first and compare them in the same transaction. `Count` and `Exists` do not read the value and do not check: never base permissions on them alone.
- **Queries:** the engine translates `Eq`/`Ne`/`In` (and `IsNull`/`NotNull`) to the index column transparently. `Like`, ordering comparisons (`Gt` …) and `OrderBy` stay excluded — the index only knows equality.
- **`unique`** applies to the index column (per tenant, like every unique): equal plain texts in different spelling collide. Model uniques/indexes (`orm.Unique(...)`, `orm.Index(...)`) that name a `lookup` field use the index column too.
- **Empty values** are `NULL` in the index (they never collide); `Eq(field, "")` finds them via `IS NULL`. A search value of whitespace only matches nothing with `Eq`.
- **Rotation:** changing the master key does not change the index: searches and `unique` keep working. ORM++ only re-wraps the index key, at startup or a few seconds after a change at runtime. Until then the `KeyProvider` must still return the old master key. The index key itself stays the same: someone holding the old master key and an old copy of the database could match new index values by trial, but not open new ciphertext.
- **`ormpp_lookup_key` belongs in every backup.** If the row is missing or cannot be opened, `Migrate` fails instead of creating a new key that no index value fits. `tenants.Export` contains the plain text, never the index; `tenants.Import` recomputes it for the target tenant.
- **Converting older databases:** earlier versions derived the index from the master key. `Migrate` converts existing data. While instances of an older version are still running, the new ones write the old format and search both; conversion happens at the first start without them. **After that there is no way back to an older version:** it would not find the new values and would let duplicates in. If it does run again, the next start of the new version converts its rows. Do not change the master key during the transition; if two instances create the same `unique` value at the same moment then, it can end up twice. Values that exist twice despite `unique`, or cannot be read, stay in the old format and are logged.
- **Adding it later:** `Migrate` adds a `lookup` tag on an existing table additively (column + index, `IF NOT EXISTS`) and fills in the missing index values, also for rows written by an older instance without the search field.
- **Duplicates before the index:** if a `unique` rule over a `lookup` field is new to the data and values would be equal after normalisation, `Migrate` aborts before any change and names table and keys.

### 5.6 Check value per row (`orm.Verified`)

```go
orm.Verified(opts ...VerifiedOption) ModelOption
orm.SealOnly() VerifiedOption        // write the check value, do not require it on read yet
orm.Integrity(p KeyProvider) OpenOption  // separate key, otherwise derived from orm.Encryption

func (db *DB) SealExisting(ctx context.Context) (int64, error)
func (db *DB) VerifyIntegrity(ctx context.Context) ([]IntegrityFinding, error)

type IntegrityFinding struct {
    Model, Tenant, ID string
    Err               error
}
```

Every row of the model carries an HMAC-SHA-256 over table, tenant, primary key and all fields in `row_mac`. A change made without ORM++ makes reading fail with `ErrIntegrity`.

- **Key:** `Integrity`, otherwise derived from the `Encryption` key (HKDF-SHA-256). With neither, `Migrate` fails. At least 32 bytes. The check value carries the key ID; after a rotation old rows stay valid as long as `Key(id)` returns the old key. Switching between derived and separate key invalidates all existing check values.
- **Reading:** `Get`, `First`, `All`, `Iter` and `Export` check every row. `Count` and `Exists` do not. A copy of the same row in another region (only possible with a topology on PostgreSQL/YugabyteDB) is reported by `Get`, by writes and by `VerifyIntegrity`, but not by `First`, `All` and `Iter`.
- **Writing:** `Update`, `Upsert` and `UpdateSet` read the existing row and check it before writing a new check value. Outside a `Tx`, `Update` and `Upsert` read without a lock and write only if the check value they read is still there; otherwise they start over with a lock. `UpdateSet` locks, checks every row and writes in batches. `Delete` does not check the deleted row, but it does check rows whose reference it sets to `NULL`.
- **Added and removed fields:** rows from before stay valid. In them, a field added later is only valid with the value `Migrate` fills in (`default`, otherwise `NULL` or empty). `FinalizeMigration` then brings the check values of all valid rows to the current set of fields and the current key; invalid rows stay invalid.
- **Values:** duplicate keys in `json` fields are an error, and so is a fraction in an integer target (`1.0`). Still equivalent are `NULL` and empty for an unencrypted `*[]byte`, `null` for map, slice and interface, and `5` and `5.0` in float and `any` targets.
- **Stored form:** only what ORM++ writes itself is valid, otherwise reading returns `ErrIntegrity`: text, IDs and times as text, times in a fixed width; `[]byte`, search values and ciphertext binary (text in an `encrypted` column only as plain text while it is being converted); a nil pointer to a `json` struct as `NULL`, not as `'null'`; no empty blob in search columns and encrypted `*[]byte`.
- **Converting the stored form:** `Migrate` turns `'null'` into `NULL`, the check value stays valid. The rules on time width, `NULL` instead of `'null'` and empty cells apply only once the respective conversion has run for 24 hours without an older instance.
- **Not detected:** deleted rows, an older state of the same row put back, changes to `geo`, changes made with knowledge of the key. The database evaluates conditions (`Where`, `OrderBy`) on unchecked values: a row can therefore be missing from a result, but it cannot appear in it with changed content.
- **Introducing it on an existing table:** `Verified(SealOnly())` with a higher `SchemaVersion` → update all instances, `FinalizeMigration` → `SealExisting` → remove `SealOnly`. Without `SealExisting`, `Migrate` stops before the first change.
- **`ReplaceModel`:** if the old table is sealed, the rebuild verifies every row it reads, even if the target only carries `SealOnly`. This needs `orm.Integrity` or `orm.Encryption`, otherwise `ErrIntegrity`.
- **`SealExisting`** gives every row without a valid check value a new one and thereby declares its content genuine. Only for models with `SealOnly`, only after a completed migration (otherwise `ErrMigrationPending`), never automatically. Rows in a form ORM++ does not write cannot be sealed: all others get their check value, the call returns `ErrIntegrity` with the count and up to 20 rows, and the model does not count as sealed. If a tenant has a primary key twice, nothing is sealed for that model.
- **`VerifyIntegrity`** checks all `Verified` tables across all tenants and returns every affected row.
- **`Import`** computes the check values anew.
- **Scope:** CRUD models only; rejected on event-sourced models.

---

## 6. CRUD models

### 6.1 Repository

```go
func Repo[T any](h Handle) Repository[T]     // Handle: *DB or Tx
```

```go
type Repository[T any] interface {
    Insert(ctx context.Context, entity *T) error          // fills pk/autocreate
    InsertMany(ctx context.Context, entities []*T, opts ...BatchOption) error
    Get(ctx context.Context, id orm.ID) (*T, error)       // ErrNotFound
    GetForUpdate(ctx context.Context, id orm.ID) (*T, error)  // Tx only (else ErrRequiresTx)
    Update(ctx context.Context, entity *T) error          // ErrVersionConflict with `version` tag
    Upsert(ctx context.Context, entity *T) error          // create or overwrite; ErrUniqueConflict if the ID belongs to another tenant
    Delete(ctx context.Context, id orm.ID) error
    SetGeo(ctx context.Context, id orm.ID, home string, opts ...GeoOption) error  // move; opts GeoFlexible only
    Query(ctx context.Context) QueryBuilder[T]
}
```

**Example:**

```go
accounts := orm.Repo[ProviderAccount](db)

acc := &ProviderAccount{Name: "Cloudflare Prod", Email: "ops@example.org"}
err := accounts.Insert(ctx, acc)          // acc.ID, acc.CreatedAt filled

acc, err = accounts.Get(ctx, acc.ID)
acc.Name = "Cloudflare Production"
err = accounts.Update(ctx, acc)           // version conflict ⇒ ErrVersionConflict
err = accounts.Delete(ctx, acc.ID)
```

**`Upsert`:** creates the row or overwrites the existing one with the values passed, **empty ones included**. `default` and `autocreate` apply only when the row is created. Tag whatever an existing row must always keep as `immutable`, otherwise a field passed empty writes the empty value. Two exceptions: passed empty, `autocreate` fields and `enum` fields whose set lacks `""` keep the stored value. `Upsert` reads version, default and `autocreate` fields back from the stored row into the object.

**Required fields and version:** `Update` refuses an empty `required` field (`ErrRequiredField`). A new row (`Insert`, `Upsert`) starts at version 0; a version you pass in is ignored.

**References and deletion:** `Delete` and the `ondelete` rules are one unit: all or nothing, also inside your own `Tx`, which stays usable.

**Example — GeoFlexible record:**

```go
groups := orm.Repo[SyncGroup](db)

ctx := orm.WithTenant(ctx, tenant)
ctx = orm.WithGeo(ctx, "eu-central", orm.ReplicateTo("us-east", "ap-south"))
err := groups.Insert(ctx, g)              // home EU; US and AP are only noted

// Move later / change the entries (engine-managed):
err = groups.SetGeo(ctx, g.ID, "us-east", orm.ReplicateTo("eu-central"))
```

**Replicas are so far only entries on the record:** ORM++ creates no read copies. Every instance reads and writes directly in the home region.

### 6.1.1 Moving to another region

`SetGeo` moves **one** record, `MoveTenant` a whole tenant across all models:

```go
func (db *DB) MoveTenant(ctx context.Context, tenant orm.ID, toRegion string) error
```

```go
// An organisation relocates to North America — every model at once:
err := db.MoveTenant(ctx, tenant, "na")

// Or a single record / an aggregate:
err = orm.Repo[Zone](db).SetGeo(ctx, zoneID, "na")
```

**Rules:**

- `SetGeo` applies to **every** geo mode except `GeoGlobal` (which is everywhere by definition). Replica options (`ReplicateTo`/`ReplicateAll`) stay reserved for `GeoFlexible`; on `GeoScoped` they are an error.
- On **event-sourced** models `SetGeo` moves the whole aggregate: event log, archive and read model together — otherwise geo pinning would break. Whether the aggregate exists is decided by the event log, not by the (possibly lagging) read model. With `GeoFlexible` the read model carries the replica list (`geo_replicas`) too; `Export` and `Import` do not carry it.
- On partitioned backends the rows move **physically** into the target region's partition. On collapsed backends it stays a column value — same API, same observable behaviour.
- The geo sequence (`seq`) is monotonic per region. Moved events, archived ones included, therefore get fresh `seq` values at the tail of the target region; projections there see them as latecomers and re-apply them (at-least-once, idempotent).
- Before the first change `MoveTenant` checks that no ID of the tenant belongs to another tenant in the target region (`ErrUniqueConflict`).
- `MoveTenant` runs in batches and is **idempotent**: after an abort, calling it again resumes. A batch takes whole aggregates including archive and snapshots, at most 500 events; a larger aggregate moves on its own. Locks are held per batch. `GeoGlobal` and `TenantFree` models stay untouched.
- Whatever appears with the old home during the move, `MoveTenant` picks up in further passes, at most five. If something is still outside the target region then, it returns `ErrRegionHasData`.
- While an import, `Purge` or another move runs for the tenant, `MoveTenant` returns `ErrTenantBusy`.
- While a `ReplaceModel` is open, `MoveTenant` returns `ErrMigrationPending`, and on instances of the new version so does a `SetGeo` that would have to move something — run `FinalizeMigration` first.
- A move runs alongside workers and appends. Switch the home context (`WithGeo`) only after it has returned: until then, access in the target region does not find data that has not moved yet. Whatever is written with the old home after the return stays there — pause writes until you have switched, or call `MoveTenant` again afterwards.

### 6.2 Query builder

```go
type QueryBuilder[T any] interface {
    Where(cond Cond) QueryBuilder[T]
    OrderBy(field string, dir Dir) QueryBuilder[T]     // orm.Asc | orm.Desc
    Limit(n int) QueryBuilder[T]
    Offset(n int) QueryBuilder[T]
    All() ([]*T, error)
    Iter() iter.Seq2[*T, error]                        // streaming: cursor instead of memory
    First() (*T, error)                                 // ErrNotFound
    Count() (int64, error)
    Exists() (bool, error)
    UpdateSet(sets ...Set) (int64, error)              // set-based update (orm.Set(field, v))
    Delete() (int64, error)                            // set-based delete
}
```

**Conditions:**

```go
orm.Eq(field, v)   orm.Ne(field, v)
orm.Gt(field, v)   orm.Gte(field, v)   orm.Lt(field, v)   orm.Lte(field, v)
orm.Like(field, pattern)               orm.In(field, vs...)
orm.Prefix(field, text)
orm.IsNull(field)  orm.NotNull(field)
orm.And(conds...)  orm.Or(conds...)    orm.Not(cond)
```

These conditions behave the same on every backend:

- `And()` without conditions matches every row, `Or()` and `In` without values match none.
- `In` takes at most 65535 values, `Like` and `Prefix` patterns at most 1000 characters (`ErrInvalidValue`).
- A negative `Limit` or `Offset` is an error (`ErrInvalidValue`).
- `Like` is case-insensitive, for non-ASCII letters too. `%` and `_` are wildcards, a preceding `\` takes that away.
- `Prefix` finds values starting with the search text, case-insensitively, for non-ASCII letters too. `%` and `_` are ordinary characters here, an empty text matches every field that is set. `string` fields without `json` and `encrypted` only. With the `prefix` tag an index carries the search, without it the result is the same. If the search text starts with a non-ASCII character, the index only helps with the tenant. Matches in the middle of a value need `Like`.
- `Eq(field, nil)` matches empty fields, `Ne(field, nil)` those that are set; `nil` inside `In` matches empty fields as well. `Ne` with a value does not match empty fields. A pointer field stores the zero time, the zero ID and `nil` bytes as `NULL`, so there `Eq`, `Ne` and `In` treat them like `nil`.
- When sorting, an empty field counts as the largest value: last when ascending, first when descending.
- The database compares times with nanosecond precision.

Field names are the struct's Go field names (the engine maps them to columns). Unknown fields ⇒ error at build time, not at runtime in the DB.

**Example:**

```go
list, err := accounts.Query(ctx).
    Where(orm.And(
        orm.Like("Name", "Cloud%"),
        orm.Gte("CreatedAt", since),
    )).
    OrderBy("CreatedAt", orm.Desc).
    Limit(20).
    All()
```

The tenant filter (and geo scope) is **always** injected automatically — it cannot be switched off and never appears in any query.

### 6.3 Batch & bulk

```go
// Atomic (default): all or nothing — one transaction.
err := accounts.InsertMany(ctx, accs)

// Large volumes: in chunks, each chunk its own transaction.
// The returned error names the number of rows already inserted.
err = accounts.InsertMany(ctx, million, orm.Chunked(10_000))

// Set-based change/delete — one statement, no N×round-trip:
n, err := accounts.Query(ctx).
    Where(orm.Eq("Status", "trial")).
    UpdateSet(orm.Set("Status", "expired"))

n, err = accounts.Query(ctx).Where(orm.Lt("CreatedAt", cutoff)).Delete()
```

**The insert strategy is chosen by the engine, not the caller** (core principle). PostgreSQL and YugabyteDB receive up to 500 rows per statement, SQLite one prepared statement per transaction. Tenant, reference, `enum` and `required` checks apply in every path; references are looked up together per batch. Inside a `Tx`, `InsertMany` belongs to that transaction, even with `orm.Chunked`; if it fails, nothing of it remains and the `Tx` stays usable.

If the model references itself, `InsertMany` writes parents before children; the order in the slice does not matter, and the slice stays unchanged. It rejects circular references, a row pointing to itself included, before the first write (`ErrInvalidReference`). The number of inserted rows in the error (`orm.Chunked`) then counts in the sorted order.

Set-based `UpdateSet`/`Delete` respect tenant/geo scope and trigger `ondelete` rules, all or nothing. `UpdateSet` checks every assignment as an insert does, even if no row matches: the value must fit the field type without loss (else `ErrInvalidValue`), and `required`, `enum` and references apply. `nil` empties a pointer field. A `json` field takes a Go value or JSON text (`string`, `[]byte`, `json.RawMessage`); the text is read into the field type and checked (`ErrInvalidValue`, also for duplicate keys). `"null"` acts like `nil`: a pointer field becomes `NULL`, a required field gives `ErrRequiredField`. `pk` and `immutable` fields cannot be assigned. `UpdateSet` increments the `version` field and sets `autoupdate` fields; the `version` field itself cannot be assigned. `Limit` and `Offset` apply to reads only — with `UpdateSet`/`Delete` they are an error, as are both calls on event-sourced models.

### 6.4 Pessimistic locking

For read-modify-write patterns where optimistic locking (retry) doesn't fit:

```go
err := db.Tx(ctx, func(tx orm.Tx) error {
    acc, err := orm.Repo[Account](tx).GetForUpdate(ctx, id)   // row locked
    if err != nil { return err }
    acc.Balance -= amount
    return orm.Repo[Account](tx).Update(ctx, acc)
})
```

`SELECT ... FOR UPDATE` on Postgres/Yugabyte; SQLite emulates via the serialised write connection — behaviourally identical. Outside a transaction ⇒ `orm.ErrRequiresTx`.

### 6.5 Transactions

```go
func (db *DB) Tx(ctx context.Context, fn func(tx orm.Tx) error) error
```

```go
err := db.Tx(ctx, func(tx orm.Tx) error {
    if err := orm.Repo[ProviderAccount](tx).Insert(ctx, acc); err != nil { return err }
    return orm.Repo[AuditNote](tx).Insert(ctx, note)
})
```

Rollback on error return or panic. There is no nested `Tx`: a `db.Tx` inside the callback opens a second, independent transaction and waits in vain for the write connection on SQLite. The same goes for any write through `db` instead of `tx`. Event appends (Section 7) may sit in the same transaction as CRUD writes.

**Conflicts are retried:** if the database aborts a transaction because of a write
conflict or deadlock (SQLSTATE `40001`/`40P01`, also on commit), `Tx` runs the
callback again up to ten times with growing waits and jitter; a finished context
stops at once. **The callback therefore has to be idempotent** — mails, external
calls or counters in memory belong after the `Tx`, not inside it. ORM++ retries
single write statements outside a transaction (`Insert`, `Update`, `Delete`,
`UpdateSet`) on the same errors too; if all attempts fail, the caller gets the
database error. If a YugabyteDB node does not know a schema change yet, retrying
takes up to 15 seconds.

---

## 7. Event-sourcing models

### 7.1 Declaration

An ES model consists of: the state (a struct embedding `orm.Aggregate`), the event payloads, and exactly one mandatory `Apply` function.

```go
type DNSZone struct {
    orm.Aggregate                       // brings ID/Version/Load/History/… along

    Name    string   `orm:"index,unique"`
    Records []Record `orm:"json"`
    Status  string   `orm:"index"`
}

// Event payloads: pure data structs, only the delta.
type ZoneCreated struct{ Name string }
type RecordAdded struct{ Record Record }
type ZoneDeleted struct{}

// The developer's only duty — pure function, no DB access.
// It is projection, rebuild AND snapshot logic in one.
func (z *DNSZone) Apply(e orm.Event) error {
    switch ev := e.Payload.(type) {
    case ZoneCreated:  z.Name, z.Status = ev.Name, "active"
    case RecordAdded:  z.Records = append(z.Records, ev.Record)
    case ZoneDeleted:  z.Status = "deleted"
    }
    return nil
}
```

Events are named at registration (Section 5.3). The full CloudEvents type is `EventTypePrefix + Name + ".v" + Version`, e.g. `de.techeve.dns.zone.record_added.v1`. Without the option the prefix is the package path of the model.

Once events are stored, the prefix belongs to them: if it no longer matches (another `EventTypePrefix`, model in another Go package), `Migrate` fails with `ErrUnknownEventType` and names the old prefix. `EventTypePrefix` applies to all models. Do not change event names either.

### 7.2 Writing: append

```go
// New aggregate:
zone := orm.New[DNSZone](db)                       // creates ID (UUIDv7)
pos, err := zone.Append(ctx, ZoneCreated{Name: "example.org"})

// Existing aggregate: load, then append.
zone, err := orm.Load[DNSZone](ctx, db, zoneID)
pos, err = zone.Append(ctx, RecordAdded{Record: rec})
```

- `Append` appends one or more events **atomically** (one call = one transaction) and implicitly expects the loaded aggregate version — if someone came in between: `orm.ErrVersionConflict`. Then: `Refresh` + decide + append again. The same applies if the log is now shorter or empty, or the last applied event is no longer the same.
- On writing, `Apply` receives the stored payload, the same as later on reading: fields with `json:"-"` and unexported fields are empty.
- If an `Append` sets or changes a `ref` field, the target must exist in the same tenant, else `ErrInvalidReference` and nothing is written. The target stays locked until the write: whoever deletes it at the same time waits and gets `ErrReferenceInUse`. `RebuildProjection` does not check the reference. `ondelete` affects such fields in the read model only, not the event log (Section 5.4).
- A `unique` value already taken is `ErrUniqueConflict`, as with CRUD.
- `required` applies on the first `Append` and when an `Append` empties the field, `enum` to changed values; values from old events stay as they are.
- Appends without a `Tx` of their own share transactions. If the shared one waits more than one second for a lock (or aborts on a timeout or lack of resources), ORM++ writes the affected append on its own; it waits as long as the context allows.
- If an `Append` fails inside a `Tx` (for example in `Apply`), nothing of it remains and the `Tx` stays usable.
- If the surrounding `Tx` rolls back, its events do not count either: `Watch` never reports them, `Version()` returns to the old value, and the next `Append` restores the state. Until then the object's fields still carry the discarded events.
- An aggregate belongs to the tenant it was loaded under; `Append` under another tenant ⇒ `orm.ErrNotFound`.
- **Geo pinning:** the data geo sticks to the aggregate from its first event. `WithGeo` sets the home region at **creation**; subsequent appends always write to the home partition, regardless of the context geo. Moving is an explicit operation (`SetGeo`, GeoFlexible).
- The return value `pos orm.Position` is the event position (consistency token for `WaitFor`).
- "Deletion" is an event (`ZoneDeleted{}`) — the history stays. Physical deletion (e.g. for GDPR) is an explicit admin operation (stage 2).
- Every `Append` automatically triggers the chain: built-in projection → `OnEvent` reactors → `Watch` streams.

### 7.3 Reading: current state

```go
// From the read model (fast; may lag milliseconds behind the last append):
zone, err := orm.Load[DNSZone](ctx, db, zoneID)

// Read-your-writes: wait until the projection has reached your own write position:
zone, err = orm.Load[DNSZone](ctx, db, zoneID, orm.WaitFor(pos, 2*time.Second))

// Query builder — identical to CRUD, runs against the read model:
active, err := orm.Query[DNSZone](db, ctx).
    Where(orm.Eq("Status", "active")).
    OrderBy("Name", orm.Asc).
    All()
```

`Load` internally loads: last snapshot + remaining events through `Apply` — transparent, the caller notices nothing of it. It never folds across a gap: if an event is missing from the hot log, `Load` reads the archive too; if it is missing there as well, it returns an error instead of a truncated state.

### 7.4 Reading: history & time travel

All these functions exist out of the box through the `orm.Aggregate` embedding and transparently access snapshots and archive partitions:

```go
zone.ID()          zone.Version()          zone.UpdatedAt()

// AtVersion/AtTime return a new object of the model type (statically `any`,
// since Go has no generic methods — cast to *DNSZone if needed):
old, err := zone.AtVersion(ctx, 42)         // state after event 42
old, err  = zone.AtTime(ctx, timestamp)     // state at a point in time
                                            // AtVersion below 1 ⇒ orm.ErrNotFound

// Event stream of an aggregate (audit, drift history) — as CloudEvents:
for ev, err := range zone.History(ctx) {
    fmt.Println(ev.Sequence, ev.Type, ev.Time, ev.Data)
}

err = zone.Refresh(ctx)                                  // reload
err = zone.Refresh(ctx, orm.WaitFor(pos, time.Second))   // with a consistency token
```

**Event stream across all aggregates of a model** (for custom consumers/integrations):

```go
for ev, err := range orm.Stream[DNSZone](ctx, db, orm.From(pos)) { ... }
```

Ordering guarantees: strict per aggregate; monotonic per region. No total order across regions (`orm.Position` is a cursor vector, one per geo).

### 7.5 Triggers: reactors & live streams

**`OnEvent` — the reliable path.** Persistent, at-least-once, checkpointed, lease-coordinated, rebuildable. For derived read views, search indexes, notification fan-out:

```go
orm.OnEvent[DNSZone](db, "zone.*",
    func(ctx context.Context, ce orm.CloudEvent, tx orm.Tx) error {
        return updateZoneDashboardView(ctx, tx, ce)   // runs transactionally
    },
    orm.Named("zone-dashboard"),   // stable name for checkpoint & RebuildView
)
```

Handlers must be **idempotent** (at-least-once) and safe for concurrent calls: with several regions each one delivers its own events, in order only within the region. Pattern: write the event ID into the target view and ignore duplicates. `orm.Named` gives the consumer a stable name (checkpoint key, `RebuildView` reference); without it, model name + pattern is used. `StartWorkers` rejects two consumers with the same name, and also an invalid pattern.

A panic in the handler becomes an error: the checkpoint stays, the process keeps running. Matching reactors also receive event types this instance does not declare (from a newer release, for example); the payload is in `ce.Data`.

A reactor gets several events in one transaction (up to 64 handler calls or about 500 ms), each call with a savepoint of its own. If one fails, the events before it stay delivered and the checkpoint stops before it. Handlers therefore read and write through the `tx` passed to them: otherwise they do not see what earlier events of the same group have written.

**`Watch` — the fast path.** Ephemeral live notification to connected clients (SSE/WebSocket); whoever isn't listening misses nothing permanent. `Watch` reports only events written by **this instance**, and not necessarily in sequence order. It filters tenant and home region before the buffer; a receiver that reads too slowly loses events:

```go
for ce := range orm.Watch[DNSZone](ctx, db, orm.From(pos)) {
    hub.Broadcast(ce)
}
```

**Rebuild** of a projection or view from the event stream:

```go
err := orm.RebuildProjection[DNSZone](ctx, db)
err  = orm.RebuildView(ctx, db, "zone-dashboard")     // named OnEvent consumer
```

`RebuildProjection` folds every aggregate from its first event and replaces its snapshots too — the way to go after a change to `Apply`. An aggregate that cannot be folded does not hold up the others; the call returns the errors collected. Both run alongside workers and appends; read-model rows stay readable throughout. `RebuildView` returns an error if `Migrate` has not run or a region cannot be read; the read cursor then stays where it is.

### 7.6 Event schema versions: upcasters

Events are immutable. When a format changes, a new version is registered and an upcaster transforms old events **on read**:

```go
// Registration: RecordAdded is now v2.
orm.Register[DNSZone](db, orm.EventSourced(),
    orm.Events(
        orm.E[ZoneCreated]("zone.created"),
        orm.E[RecordAdded]("zone.record_added", orm.V(2)),
    ),
)

// v1 → v2 (field renamed); chain v1→v2→v3 is walked automatically:
orm.Upcast(db, "zone.record_added", 1,
    func(old RecordAddedV1) (RecordAdded, error) {
        return RecordAdded{Record: old.Entry}, nil
    },
)
```

Missing an upcaster for an old version present in the DB ⇒ startup error (not only discovered at read time). An upcaster hangs on the event name only: `Migrate` rejects the same version registered twice, so names with upcasters must be unique across all models. `Import` accepts older versions if their chain is complete (Section 4.1).

### 7.7 Snapshots

Snapshots are **not an API concern in the normal case** — they are created automatically per model policy (Section 5.1), asynchronously, never in the write path. A snapshot is the aggregate state folded via `Apply`, serialized; there is no separate snapshot computation function.

Opt-in for special cases (custom serialization — excluding caches, a special format):

```go
func (z *DNSZone) SnapshotMarshal() ([]byte, error)
func (z *DNSZone) SnapshotUnmarshal(b []byte) error
```

The default snapshot and `tenants.Export` also keep the model's fields with `json:"-"`. With your own `SnapshotMarshal` the app is responsible for them. If the default snapshot would lose state (unexported fields, `json:"-"` in nested types, or interface fields such as `any`) and the pair `SnapshotMarshal`/`SnapshotUnmarshal` is missing, no snapshots are taken for the model and nothing is archived; a warning names the fields, and it is loaded from log and archive.

The default snapshot carries a mark of the model's shape. If the shape changes (field added, removed, renamed, another type), ORM++ loads the aggregate from log and archive until a new snapshot is taken. Snapshots up to v1.6.0 carry no mark; they count as long as the model knows all their fields. After a change to `Apply`, `RebuildProjection` remains the way (Section 7.5).

**Steps:** a snapshot or archive run takes at most 200 aggregates and continues at the remembered position. The archive moves in slices of 1000 events, oldest first; very long aggregates are folded with intermediate snapshots every 1000 events.

**Archiving:** events below the second-newest snapshot automatically move into archive tables (a worker, lease-coordinated, never ahead of the projection state). Snapshot and archive runs work in batches, the next run continues. This is invisible to the API: `Load` folds snapshot + hot log; `History`, `AtVersion`/`AtTime`, `Stream` and rebuilds transparently read hot **and** archive.

---

## 8. Schema versions & migration

### 8.1 Declaration

```go
orm.SchemaVersion(db, 3)   // schema version this app build expects

orm.MigrationTo(db, 3,     // steps from 2 to 3; older MigrationTo stay in the code
    orm.ReplaceModel[ZoneV2, DNSZone](func(ctx context.Context, old ZoneV2) (DNSZone, error) {
        return DNSZone{ /* rebuild */ }, nil
    }),
    orm.EncryptFields[User]("PasswordHash", "Email"), // encrypt plain-text columns in place
    orm.BatchScript("normalize-records", func(ctx context.Context, b orm.Batch) error {
        // b yields rows in chunks; the engine manages the checkpoint
        return nil
    }),
)
```

- **Additive changes** (new column/index/model) need no step — auto-diff when `SchemaVersion` is raised; the tags `index`, `unique` and `prefix` do not even need that (index sync), while `orm.Index` and `orm.Unique` do. A new `unique` on an existing table is built by a migration after the backfill: if duplicates remain, `Migrate` ends with `ErrUniqueConflict` and can be continued once they are cleaned up. Without a new version it is built by the sync, and duplicates show up in `Health().Indexes.Err`.
- **Index sync:** After `Migrate`, ORM++ brings the indexes into the declared form (columns, order, uniqueness, region), also without a new `SchemaVersion`. Missing ones are created, differing ones of the same name are replaced without stopping writes and without ever lifting uniqueness. Foreign indexes and those whose declaration was removed stay; if another table already uses the name, the index takes one of its own. PostgreSQL/YugabyteDB build in the background, one instance at a time, and only once no instance with an older ORM++ release is alive; failures are retried, first after a minute, then at growing intervals of up to an hour, `Close` aborts and the next start continues. SQLite syncs within `Migrate`. While a newer `SchemaVersion` is migrating, an older instance leaves the indexes alone. State and last error: `Health().Indexes`. If on PostgreSQL an existing value does not fit into an index entry, the sync gives up that index for this run instead of retrying forever, and names up to ten row keys in `Health().Indexes.Err`; it does not replace indexes of the same name on that table in that pass. If `Migrate` needs the index (`unique`), it ends with `ErrInvalidValue` and names the rows. Shorten the values, then restart.
- **Dropped fields** are marked `deprecated`, never deleted automatically. The column is dropped, together with its search column and indexes, by `FinalizeMigration` of the version in which the field was also removed from the struct.
- **Checked up front:** a `SchemaVersion` below 1, a `MigrationTo` below 1 or a duplicate step makes `Migrate` fail before the first change, and so does a new non-pointer `enum` column without `default` whose set lacks `""` on a table with rows.
- **Drift protection:** models changed without a version bump ⇒ startup error (checksum comparison).
- **`ReplaceModel` conventions:** the Go name of the old struct is the former model name plus a version suffix — `ZoneV2` reads the table of the former model `Zone` (the `V<n>` suffix is stripped for table derivation). Tenant, geo and — unless the transform sets its own — the ID survive the rebuild. `required`, `enum` and references (within the row's tenant) apply during backfill too. If the new model rejects a row (error or panic in the transform, required field, `enum`, reference or another error in its data), the row is set aside: `Migrate` completes and warns, `FinalizeMigration` retries it and returns `ErrMigrationPending` as long as any remain. If the very first ten rows fail, `Migrate` aborts, and it always aborts if a key is missing. The message names table and primary key; if the old model has `encrypted` fields, it names only the kind of error. The target must be a CRUD model (ES rebuilds go via events/upcasters). Until `FinalizeMigration`, moves are blocked (Section 6.1.1).
- **Own IDs:** if the transform sets its own ID, ORM++ remembers the mapping to the old row, so later updates and deletes hit the same row. A `version` value from the transform applies only on creation, after that the version keeps counting. If the target table already holds a row under that ID which did not come from this old row, that is `ErrUniqueConflict` and the row is set aside. If one tenant has the same ID in two regions, both rows share one mapping and one of them can be set aside: clean up such duplicate IDs beforehand. **Limit:** if a migration is already in backfill or dual-write when the library is updated, these checks do not apply to the rows already carried over. With own IDs their mapping is missing, so later changes of the old generation do not reach them. An old pending delete without a tenant that cannot be assigned unambiguously holds up `FinalizeMigration`. Finish such migrations before updating.
- **`BatchScript` checkpoint:** the script works with the normal ORM APIs and saves its progress via `b.Checkpoint(ctx)` / `b.SaveCheckpoint(ctx, key, rowsDone)` — on resumption (crash, restart) it reads the key back and continues there. A successful return marks the step done.
- **`orm.EncryptFields[T](fields…)` (since v1.4.0):** re-encrypts existing plain-text columns in place — no duplicate fields, no migration code of your own. Precondition: at the time of the migration the model already carries the `encrypted` tag on the named fields. The step reads the columns **below** the model layer (plain-text rows would fail in the ciphertext parser) and writes them back with the current key; in the expanding phase the column type changes to `BYTEA` (`ALTER … TYPE BYTEA USING convert_to(…)`, not needed on SQLite). The ciphertext version byte shows which rows have been converted: the step is **idempotent** (valid ciphertext is never encrypted again — no new nonce) and **checkpointed** (after an abort it resumes at the last saved primary key; `BatchSize`/`Throttle` from the `MigrationPlan` apply). It runs over the whole table, so across all tenants including `SingleTenant`. Values stored as text (SQLite) are always plain text. If a value looks like ciphertext and cannot be opened, it counts as plain text in `string` fields if it is valid UTF-8; in `[]byte` fields, without valid UTF-8 or with `RequireBound` the step aborts and names table, key and field. `lookup` fields are carried along: their index column is filled during the conversion, also for rows that already hold ciphertext. **Plain text only during the conversion:** once a column has been converted, another run accepts no plain text there; it aborts and names table, key and field. Set the value again through the application. Finish a step interrupted under an older ORM++ version with that version before updating. During the conversion no old instances should write to the affected columns (the type change needs a maintenance window for these fields anyway). While instances with an older `SchemaVersion` are in the registry, the conversion stays open; a later start without them encrypts the plain text written since, and `FinalizeMigration` fails on a row that cannot be converted. ORM++ indexes on the column are dropped. On SQLite `VACUUM` and `wal_checkpoint(TRUNCATE)` follow so that earlier plain text does not stay in the file; if something is reading, the log warns.

### 8.2 Execution

```go
err := db.Migrate(ctx)                          // normal case

err = db.Migrate(ctx, orm.MigrationPlan{        // cluster fine-tuning (optional)
    WorkersPerGeo: map[string]int{"eu-central": 4, "us-east": 2},
    BatchSize:     5000,
    Throttle:      orm.RowsPerSecond(20000),
})
```

`Migrate` is idempotent and, apart from syncs such as indexes, regions and loosened columns, a no-op at the current version. State machine: `idle → expanding → backfill → dual-write → finalizing → idle`.

- **expanding:** additive DDL and loosened columns, global, one leader (lease).
- **backfill:** geo-parallel; the work unit is the shard `(step, geo, key range)`, leased only to workers **in the same region** (`MigrationRole(MigrationWorker)`). Resumable, throttleable. Rows the new model rejects wait in the dual-write queue (Section 8.1).
- **dual-write:** old instances keep running unchanged and write into the old structure; their changes (insert/update/delete) are continuously carried into the new structure via a trigger tail (a worker applies every entry exactly once). A delete acts like `Repository.Delete`; what the new generation has deleted is not created again by a later update after the backfill. An entry that fails because of its data is set aside, retried with a growing delay (up to 10 minutes) and reported in the log; only later changes of the same row wait. Both app generations coexist. The reverse direction — new instances also writing into the old structure — requires a reverse transform and is planned as an optional `ReplaceModel` extension.
- **finalizing:** explicit —

```go
err := db.FinalizeMigration(ctx, 3)
```

Precondition (checked by ORM++): no live instance with an older schema version in the instance registry, all regions finished backfilling, queue processed. `FinalizeMigration` catches it up, deferred entries included; if entries remain, the call ends with `ErrMigrationPending` (table, key, error) and the phase stays `dual-write`. Then: end dual-write, remove `deprecated` fields and old tables.

**Loosened columns:** If the declaration of an existing column becomes looser (a required field becomes a pointer and `NOT NULL` is dropped, `enum` gets more values or goes away), `Migrate` adjusts the column; like every model change this needs a higher `SchemaVersion`. Nothing is ever tightened: the database accepts the previous and the new values. An older instance does not change the schema, but may read `NULL` or new values afterwards. Plan for locks on large tables: SQLite rebuilds the table in one transaction (write lock, extra space), PostgreSQL checks all rows when an `enum` is widened and locks the table for that time.

---

## 9. Workers & cluster operation

### 9.1 Start workers

```go
err := db.StartWorkers(ctx)
```

Starts this instance's background processing: projections, `OnEvent` reactors, snapshot and archive workers, and migration shards where applicable. Coordination via **leases with fencing** in the DB — per task (projection per model, view, dual-write tail) exactly one instance works cluster-wide, sticky; if it fails (lease TTL or `Close`) another takes over. `ctx` cancellation or `db.Close()` stops the workers cleanly.

### 9.2 Deployment patterns

**One process (SQLite, desktop/demo):**

```go
db, _ := orm.Open(orm.SQLite("./app.db"))
registerModels(db)                 // shared function: Register + Topology + SchemaVersion
db.Migrate(ctx)
db.StartWorkers(ctx)               // trivial: one region, one process
```

**N identical app instances (Postgres/Yugabyte):** identical code to above — each instance calls `Migrate` (only the lease winner works) and `StartWorkers` (leases distribute the work). No special case. While a table is being rebuilt (Section 3), the others wait in `Migrate`.

**Dedicated worker processes:** same binary pattern, the instance only serves background work:

```go
db, _ := orm.Open(orm.Yugabyte(dsn),
    orm.InstanceGeo("eu-central"),
    orm.MigrationRole(orm.MigrationWorker),
)
registerModels(db)
db.Migrate(ctx)
db.StartWorkers(ctx)
<-ctx.Done()                        // no HTTP server — workers only
```

App instances then set `MigrationRole(MigrationNone)` and optionally skip `StartWorkers` if projections should run exclusively on the worker processes.

**Geo-distributed cluster (rollout order during migration):**

1. Roll out the new app version (schema version n+1) region by region — `Migrate` moves to `expanding`, then `backfill` (each region migrates its data with its own workers), then `dual-write`.
2. Retire old instances (the instance registry empties).
3. `FinalizeMigration` — from an ops job or manually.

### 9.3 Failure behaviour

- Worker failure: the lease expires, another instance in the same region takes over at the checkpoint.
- `Append`/CRUD during migration: allowed at any time (online migration); the engine handles dual-write.
- Network split to the DB: operations return pool errors; workers pause and resume at the checkpoint after reconnect.
- A broken aggregate (error or panic in `Apply`/upcaster) does not hold up the others: the projection skips it, reports it in the log and catches it up later.
- Projection, snapshot and archive have a deadline of 10 s per aggregate (not configurable). If it expires, this counts as an error of that aggregate: skipped, reported in the log, retried at growing intervals of up to one hour. The others and the checkpoint move on. Only the instance remembers deferred aggregates; the next worker start catches up with them by reconciliation.

---

## 10. Observability

Observability APIs show the **operator** the physical truth — they are the one place where backends may differ (on SQLite you honestly see a region `local` with one worker).

```go
st, err := db.MigrationStatus(ctx)
// st.Phase                        "backfill"
// st.CurrentVersion / TargetVersion
// st.Deferred                     changes of the old generation set aside
// st.Geo["eu-central"].Percent    87.3
// st.Geo["eu-central"].Workers    4

h, err := db.Health(ctx)
// h.Instances        live instances (geo, role, app/schema version, heartbeat)
// h.Projections      lag per projection/region (events behind the log)
// h.Regions          topology register (status active/removed)
// h.Indexes          index sync: Declared, Pending (names), Err
```

Both return plain data structures — wiring them to logging/metrics/health endpoints is the app's job.

---

## 11. Errors

All errors are sentinel values checkable with `errors.Is`:

| Error | Meaning |
|---|---|
| `orm.ErrNotFound` | Record/aggregate does not exist (within tenant/geo scope) |
| `orm.ErrNoTenant` | Context without tenant (fail-closed) |
| `orm.ErrUnknownTenant` | Tenant ID does not exist in the registry or is archived |
| `orm.ErrRequiredField` | `required` field not set (zero value at insert or first `Append`; empty in `Update`, `UpdateSet` or `Append`; an empty required reference at import) |
| `orm.ErrInvalidReference` | `ref` target does not exist or belongs to another tenant; circular references in `InsertMany` |
| `orm.ErrReferenceInUse` | Delete refused: record still referenced (`ondelete=restrict`) |
| `orm.ErrInvalidValue` | Value outside the `enum` value set, not storable (Section 5.2), not matching the field type in `UpdateSet`; a stored number that does not fit the field type when read; negative `Limit`/`Offset`; text with a NUL byte or invalid UTF-8, above the limits for indexed text, JSON numbers, `In` and patterns |
| `orm.ErrRequiresTx` | Operation (e.g. `GetForUpdate`) outside a transaction |
| `orm.ErrTenantNotArchived` | `Purge` on a non-archived tenant |
| `orm.ErrTenantNotEmpty` | `Import` into an active tenant that still holds data |
| `orm.ErrImportIncomplete` | Tenant from an aborted import (writes, `Export` and `Activate`); stream without terminator |
| `orm.ErrInvalidExport` | Export stream is faulty, altered, without a verifiable signature (without `orm.AllowUnsigned()`), or a record is larger than 64 MiB |
| `orm.ErrTenantBusy` | An `Import`, `Purge` or `MoveTenant` is already running for the tenant (also returned by `Activate`) |
| `orm.ErrExportSchemaMismatch` | Export from a different schema state (without `AllowSchemaDrift`) |
| `orm.ErrUnknownEventType` | Event type not declared here (on import also without a complete upcaster chain); `Migrate` with stored events under another prefix (Section 7.1) |
| `orm.ErrNoGeo` | Multi-region topology, but no data geo in the context |
| `orm.ErrRegionNotActive` | The named region is not part of the topology (`WithGeo`, `ReplicateTo`, `SetGeo`, `MoveTenant`); `RemoveRegion` on an unregistered region |
| `orm.ErrPlacementNotFound` | `Placement(...)` names a tablespace the backend does not have |
| `orm.ErrPlacementMismatch` | A partition is not in the declared tablespace (rebinding is an ops action) |
| `orm.ErrRegionHasData` | `RemoveRegion` on a region that still holds rows; `MoveTenant` when rows remain outside the target after its passes |
| `orm.ErrUniqueConflict` | Unique violated (with a topology per region, Section 3), or the ID belongs to another tenant; in a rebuild also a target row that did not come from the old row |
| `orm.ErrVersionConflict` | Optimistic locking: CRUD `version` or aggregate version stale, also if the event log is shorter or replaced |
| `orm.ErrWaitTimeout` | `WaitFor` deadline elapsed, projection lagged behind |
| `orm.ErrSchemaDrift` | Models changed without a `SchemaVersion` bump |
| `orm.ErrMigrationPending` | Operation requires a completed migration (e.g. `FinalizeMigration` called too early or with open changes, a move during a `ReplaceModel`); an export during which a table was rebuilt |
| `orm.ErrUnboundCiphertext` | Encrypted value without a binding where only bound ones are accepted, or an empty cell under `orm.RequireBound()` (Section 5.5) |
| `orm.ErrIntegrity` | Row of a `Verified` model was changed outside ORM++ or has no valid check value; a primary key exists more than once; rows `SealExisting` cannot seal |
| `orm.ErrReadOnlyReplica` | Deprecated: never returned, there are no read copies |

---

## Appendix: minimal end-to-end example

```go
package main

import (
    "context"
    orm "gitlab.techeve.de/techeve/orm-plus-plus"
)

type Todo struct {
    ID    orm.ID `orm:"pk"`
    Title string `orm:"index"`
    Done  bool
}

func main() {
    ctx := context.Background()

    db, err := orm.Open(orm.SQLite("./todo.db"))
    if err != nil { panic(err) }
    defer db.Close()

    orm.Register[Todo](db, orm.CRUD())
    if err := db.Migrate(ctx); err != nil { panic(err) }
    db.StartWorkers(ctx)

    ctx = orm.WithTenant(ctx, orm.SingleTenant) // default tenant created at bootstrap

    todos := orm.Repo[Todo](db)
    t := &Todo{Title: "ORM++ bauen"}
    _ = todos.Insert(ctx, t)

    open, _ := todos.Query(ctx).Where(orm.Eq("Done", false)).All()
    _ = open
}
```

The same file runs unchanged against `orm.Yugabyte(dsn)` in a geo-partitioned cluster — that's ORM++'s promise.
