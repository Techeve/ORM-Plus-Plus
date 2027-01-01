---
title: Multi-tenancy
description: Tenant in the context, the built-in tenant registry, GDPR export/purge.
sidebar:
  order: 5
---

Tenant and geo are the **mandatory scope of every data operation** and hang off
the `context.Context` — never off function signatures.

```go
ctx = orm.WithTenant(ctx, tenantID)
ctx = orm.WithGeo(ctx, "eu-central")
```

- Missing tenant ⇒ `orm.ErrNoTenant` (fail-closed). Nothing runs tenant-less by
  accident. Single-tenant apps set a constant tenant once at startup
  (`orm.SingleTenant`).
- Every operation — including `Get`/`Update`/`Delete` by ID — filters on the
  context tenant. A foreign tenant by ID behaves like `ErrNotFound`.

## Tenant registry (built in)

Tenants do not come from the app — ORM++ ships them as a system model
(`GeoGlobal`, so every region can validate locally):

```go
tenants := db.Tenants()

t, err := tenants.Create(ctx, orm.TenantInfo{Name: "ACME GmbH"})   // ID: UUIDv7
t, err  = tenants.Get(ctx, id)
list, err := tenants.List(ctx)
err     = tenants.Archive(ctx, id)   // blocks new writes, existing data stays readable
err     = tenants.Activate(ctx, id)  // undoes Archive, the data stays as it is
```

**Tenant rules (not switchable off):**

1. **Insert verification:** every `Insert`/`Append` checks the context tenant ID
   against the registry — unknown or archived ⇒ `orm.ErrUnknownTenant`.
   Several instances share the registry: a tenant created on another instance
   is looked up on first use (throttled, so invented IDs cannot flood the
   database), and one archived or deleted there is blocked here after at most
   15 s. If the database is unreachable by then, the check fails instead of
   guessing.
2. **Write-once:** `tenant_id` is set at insert and immutable afterwards. There
   is no API to reassign a record.
3. **Scope in every operation** — including by primary key.

## GDPR: export & purge

```go
// Full data export of a tenant (JSON Lines, all models incl. events,
// snapshots and archive):
err = tenants.Export(ctx, id, w)

// Right to be forgotten: physical deletion of ALL of the tenant's data,
// also in the tables of a running migration. Two-stage: the tenant must be archived (else ErrTenantNotArchived);
// the operation is audited.
err = tenants.Purge(ctx, id)
```

## Backup: import

`Export` on its own is a data subject access request. Together with `Import`
it is a backup: last night's stream turns tenant X back into tenant X.

```go
// Replace, don't merge: the target must be empty or archived.
err = tenants.Archive(ctx, id)
err = tenants.Import(orm.WithGeo(ctx, "eu-central"), id, r)
```

What you can rely on:

- **Check first, then change.** Before the first change the import checks the
  whole stream, for an empty tenant too. If anything fails, the tenant stays as it
  was. It reads the stream twice for that: an `io.ReadSeeker` is rewound, any
  other stream goes encrypted into a file in `os.TempDir()` that is removed
  afterwards. The import does not enforce `required`.
- **Signed.** With `orm.Integrity` or `orm.Encryption`, `Export` signs the export.
  The import always refuses an altered export (`ErrInvalidExport`). An export
  without a signature or with an unknown key, for instance a backup from an older
  version or from another installation, is accepted only with
  `orm.AllowUnsigned()`. An installation without keys neither signs nor verifies.
- **A record is at most 64 MiB.** The import refuses larger rows, events or
  snapshots.
- **One at a time.** One import, `Purge` or `MoveTenant` runs per tenant, else
  `ErrTenantBusy`. Of two simultaneous imports with the same IDs, at most the
  one that finishes first succeeds. If other instances are running, the import
  waits about 16.5 s before writing.
- **No silent half state.** During the import the tenant sits at
  `importing`; every write and `Export` fail with `ErrImportIncomplete`. If the
  import aborts after it changed something, that status stays — the tenant is
  visibly incomplete. Running the import again discards the remains and reaches
  the correct end state. An `Archive` during the import stays in effect.
- **References stay within the tenant.** If a target is missing altogether and no
  foreign key points at it (for instance event-sourced, geo-partitioned or a
  reference field added later), the reference is taken over as it was and reported as a warning in the log.
- **Reactors wait.** `OnEvent` receives the events only after the import. While
  it runs, the region's reactor waits. It skips the remains of an aborted
  import.
- **Truncated streams are caught.** The export ends with a terminator
  line; without it the import refuses.
- **Secrets are re-encrypted** with the target database's current key,
  which makes an import the path for a key rotation as a side effect.
- **The present wins for geo.** The target's home region applies, not the
  export's; with several regions `orm.WithGeo` is mandatory. Otherwise
  every restore would scatter the data across regions again.
- **Writing continues seamlessly.** Events land at the end of the target
  region's geo sequence; read models are re-projected from them. Snapshots are
  not taken from the stream, the worker creates them.
- **Foreign schema states are rejected**, never silently applied
  (`ErrExportSchemaMismatch`) — allow deliberately with
  `orm.AllowSchemaDrift()`. The import accepts older event versions if a
  complete upcaster chain leads to the declared version.

See also [Geo-partitioning](/en/guides/geo/).
