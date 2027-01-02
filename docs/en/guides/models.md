---
title: Declaring models
description: Register structs, tags, scope and geo options, references.
sidebar:
  order: 1
---

A model is a Go struct with tags. Registration happens at startup, before
`Migrate`. The registry validates the struct and compiles the mapping plan
once (no reflection in the hot path).

```go
func Register[T any](db *DB, mode ModelMode, opts ...ModelOption)

orm.CRUD()          // classic persistence
orm.EventSourced()  // event sourcing (struct embeds orm.Aggregate)
```

## Struct tags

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
| `prefix` | Index for searching by the start of a value (`orm.Prefix`); `string` fields only |
| `unique` | Unique per tenant: index with `tenant_id` first; with a topology [per region](/en/guides/geo/) |
| `json` | Nested values as a JSON(B) column |
| `version` | Column for optimistic locking on `Update` |
| `autocreate`, `autoupdate` | Timestamp maintenance by the engine |
| `ref=Model[,ondelete=…]` | Reference to another model |
| `enum=a\|b\|c` | Value set for string fields (native CHECK, engine-checked everywhere); empty only with `""` in the set or with `default` |
| `default=…` | Default when the field holds the zero value on creation |
| `encrypted` | Field is stored encrypted |
| `immutable` | Write-once: unchangeable after insert |
| `required` | Must be set at insert (zero value ⇒ `ErrRequiredField`) and must not become empty later either |
| `deprecated` | Field is marked for removal (expand/contract) |
| `-` | Field is not persisted |

**Nullability** follows the Go type: non-pointer fields are `NOT NULL`,
pointer fields (`*string`, `*time.Time`) allow `NULL`. If a required field
later becomes a pointer or `enum` gets more values, [`Migrate` loosens the
column](/en/guides/migration/#declaration). You do **not** declare `tenant_id`
or the geo columns — they are implicitly present in every table and controlled
via the context.

Times with a year outside 0–9999 (UTC), `NaN`, `±Inf` and `uint64` above
`math.MaxInt64` cannot be stored (`ErrInvalidValue`). The same applies to
text with a NUL byte or invalid UTF-8, to JSON with `\u0000` or nested deeper
than 1000 levels, to duplicate keys in newly written JSON, and to times in JSON
whose zone offset has seconds (such as local time before 1900, convert to UTC
first). If a stored value does not fit the number type of the field, reading ends
with `ErrInvalidValue` too.

**Limits:** indexed text holds at most 1500 bytes per index (fields in `index`,
`unique`, `prefix` and composite indexes, `encrypted` does not count). JSON
numbers must fit into `float64` and have at most 400 digits when written out. An
existing value above that may stay as long as it does not change.

## What Migrate rejects

- an embedded struct with exported fields (other than `orm.Aggregate`): write the
  fields into the model, keep it as a named field with `orm:"json"`, or exclude
  it with `orm:"-"`
- other embedded values (`Email`, `time.Time`, an interface) and unexported fields
  with an `orm` tag: write them as a named, exported field
- a field on an engine column (`geo`, `tenant_id`, with `GeoFlexible`
  `geo_replicas`, in ES models too) or on the search column `<column>_lookup` of
  a `lookup` field
- `orm.Unique`/`orm.Index` without fields, with an unknown field, or over an
  `encrypted` field without `lookup`
- models that claim the same table, side tables (`_events`, `_events_archive`,
  `_snapshots`) and partitions included
- names that ORM++ or the database uses itself, and equal JSON names in `json`
  fields and event payloads: [names of models and fields](/en/guides/names/)

## Scope and geo options

```go
orm.TenantFree()   // model without tenant column/filter (technical tables)

orm.GeoScoped()    // each record in exactly one region (default)
orm.GeoGlobal()    // model present in all regions (master data: tenants, users, plans)
orm.GeoFlexible()  // home region per record
```

## Composite constraints

```go
orm.Register[Record](db, orm.CRUD(),
	orm.Unique("ProjectID", "Name"),   // unique across several columns
	orm.Index("Status", "CreatedAt"),  // composite secondary index
)
```

Tenant and geo columns are automatically included in unique constraints —
uniqueness applies per tenant, with a topology [per region](/en/guides/geo/).

## References

```go
type Document struct {
	ID        orm.ID  `orm:"pk"`
	Title     string  `orm:"required"`
	CreatedBy orm.ID  `orm:"ref=User,immutable,required"`  // required, immutable
	ProjectID orm.ID  `orm:"ref=Project,ondelete=cascade"` // dies with the project
	ReviewerID *orm.ID `orm:"ref=User"`                    // optional (pointer ⇒ NULL)
}
```

References may only point to records of the **same tenant** (exception: the
target is `TenantFree` or `GeoGlobal` master data). `ondelete`:
`restrict` (default) · `cascade` · `setnull` (pointer fields only).

When a reference field is added to an existing table later, or its delete rule
changes, ORM++ does not retrofit a foreign key but enforces the target check and
the rule itself. Two limits: if the database still has the stricter `RESTRICT`,
the result stays `ErrReferenceInUse`, and existing orphaned references are left
as they are.

For ES models a delete event triggers no `ondelete` rule. If the reference field
itself sits in an ES model, `ondelete` changes its read model only, not the
event log: a later event or a rebuild writes what the log says again.

## Field encryption

See [Encryption](/en/guides/encryption/).

## Protection against tampering

See [Protect rows against tampering](/en/guides/integrity/).
