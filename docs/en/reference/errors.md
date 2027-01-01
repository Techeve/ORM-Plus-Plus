---
title: Errors
description: All sentinel errors, checkable with errors.Is.
sidebar:
  order: 3
---

All errors are sentinel values checkable with `errors.Is`.

| Error | Meaning |
|---|---|
| `orm.ErrNotFound` | Record/aggregate does not exist (within tenant/geo scope) |
| `orm.ErrNoTenant` | Context without tenant (fail-closed) |
| `orm.ErrUnknownTenant` | Tenant ID not in the registry or archived |
| `orm.ErrRequiredField` | required field not set (zero value at insert or first `Append`; empty in `Update`, `UpdateSet` or `Append`; an empty required reference at import) |
| `orm.ErrInvalidReference` | ref target does not exist or belongs to another tenant; circular references in `InsertMany` |
| `orm.ErrReferenceInUse` | Delete refused: record still referenced |
| `orm.ErrInvalidValue` | Value outside the enum set, not storable (year outside 0–9999, `NaN`, `±Inf`, `uint64` above `MaxInt64`), not matching the field type in `UpdateSet`; a stored number that does not fit the field type when read; negative `Limit`/`Offset`; text with a NUL byte or invalid UTF-8, above the limits for indexed text, JSON numbers, `In` and patterns |
| `orm.ErrUniqueConflict` | Unique violated (with a topology [per region](/en/guides/geo/)), or the ID belongs to another tenant; in a rebuild also a target row that did not come from the old row |
| `orm.ErrRequiresTx` | Operation (e.g. GetForUpdate) outside a transaction |
| `orm.ErrTenantNotArchived` | Purge on a non-archived tenant |
| `orm.ErrTenantNotEmpty` | `Import` into an active tenant that still holds data |
| `orm.ErrImportIncomplete` | Tenant from an aborted import (writes, `Export` and `Activate`); stream without terminator |
| `orm.ErrInvalidExport` | Export stream is faulty, altered, without a verifiable signature (without `orm.AllowUnsigned()`), or a record is larger than 64 MiB |
| `orm.ErrTenantBusy` | An `Import`, `Purge` or `MoveTenant` is already running for the tenant (also returned by `Activate`) |
| `orm.ErrExportSchemaMismatch` | Export from a different schema state (without `AllowSchemaDrift`) |
| `orm.ErrUnknownEventType` | Event type not declared here (on import also without a complete upcaster chain); `Migrate` with stored events [under another prefix](/en/guides/event-sourcing/) |
| `orm.ErrNoGeo` | Multi-region topology but no data geo in context |
| `orm.ErrRegionNotActive` | The named region is not part of the topology (`WithGeo`, `ReplicateTo`, `SetGeo`, `MoveTenant`); `RemoveRegion` on an unregistered region |
| `orm.ErrRegionHasData` | `RemoveRegion` on a region that still holds rows; `MoveTenant` when rows remain outside the target after its passes |
| `orm.ErrPlacementNotFound` | `Placement(...)` names a tablespace the backend does not have |
| `orm.ErrPlacementMismatch` | A partition is not in the declared tablespace (rebinding is an ops action) |
| `orm.ErrVersionConflict` | Optimistic locking: CRUD version or aggregate version stale, also if the event log is shorter or replaced |
| `orm.ErrWaitTimeout` | WaitFor deadline elapsed, projection lagged behind |
| `orm.ErrSchemaDrift` | Models changed without a SchemaVersion bump |
| `orm.ErrMigrationPending` | Operation requires a completed migration, also `FinalizeMigration` with open changes and a move during a `ReplaceModel`; an export during which a table was rebuilt |
| `orm.ErrUnboundCiphertext` | Encrypted value without a binding where only [bound ones are accepted](/en/guides/encryption/#values-bound-to-their-row), or an empty cell under `orm.RequireBound()` |
| `orm.ErrIntegrity` | Row of a `Verified` model was changed outside ORM++ or has no valid check value; a primary key exists more than once; rows `SealExisting` cannot seal |
| `orm.ErrReadOnlyReplica` | Deprecated: never returned, there are no read copies |
