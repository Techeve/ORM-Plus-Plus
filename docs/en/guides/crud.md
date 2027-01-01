---
title: CRUD models
description: Repository, query builder, batch/bulk, transactions and locking.
sidebar:
  order: 2
---

## Repository

```go
func Repo[T any](h Handle) Repository[T]   // Handle: *DB or Tx
```

```go
type Repository[T any] interface {
	Insert(ctx, entity *T) error              // fills pk/autocreate
	InsertMany(ctx, entities []*T, opts ...BatchOption) error
	Get(ctx, id orm.ID) (*T, error)           // ErrNotFound
	GetForUpdate(ctx, id orm.ID) (*T, error)  // Tx only (else ErrRequiresTx)
	Update(ctx, entity *T) error              // ErrVersionConflict with `version`
	Upsert(ctx, entity *T) error              // create or overwrite
	Delete(ctx, id orm.ID) error
	Query(ctx) QueryBuilder[T]
}
```

```go
accounts := orm.Repo[ProviderAccount](db)

acc := &ProviderAccount{Name: "Cloudflare Prod", Email: "ops@example.org"}
err := accounts.Insert(ctx, acc)   // acc.ID, acc.CreatedAt filled

acc, err = accounts.Get(ctx, acc.ID)
acc.Name = "Cloudflare Production"
err = accounts.Update(ctx, acc)    // version conflict ⇒ ErrVersionConflict
err = accounts.Delete(ctx, acc.ID)
```

**`Upsert`** creates the row or overwrites the existing one with the values you
pass, **empty ones included**. `default` and `autocreate` apply only when the row
is created. Tag whatever an existing row must always keep as `immutable`. Two
exceptions: `autocreate` fields and `enum` fields whose set lacks `""` keep the
stored value when you pass an empty one. Version, default and `autocreate` fields hold
the stored values in the object afterwards. If the ID belongs to another tenant,
`Upsert` returns `ErrUniqueConflict`.

`Update` requires the `required` fields just like `Insert`. A new row starts at
version 0, a version you pass in is ignored.

`Delete` and the `ondelete` rules apply completely or not at all, also inside
your own `Tx`, which stays usable.

## Query builder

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

Conditions: `Eq`, `Ne`, `Gt`, `Gte`, `Lt`, `Lte`, `Like`, `Prefix`, `In`,
`IsNull`, `NotNull`, `And`, `Or`, `Not`. Field names are the struct's **Go field
names**; unknown fields ⇒ error at build time, not at runtime. The tenant
filter (and geo scope) is **always** injected automatically.

`Eq(field, nil)` matches empty fields, `Ne(field, nil)` those that are set. A
pointer field stores the zero time, the zero ID and `nil` bytes as `NULL`: there
`Eq`, `Ne` and `In` treat such values like `nil`.

`And()` without conditions matches every row, `Or()` and `In` without values
match none. A negative `Limit` or `Offset` is an error (`ErrInvalidValue`).
`In` takes at most 65535 values, `Like` and `Prefix` patterns at most 1000
characters.

For search-as-you-type there is `orm.Prefix("Name", text)`: matches at the start
of a value, case-insensitively. With the `orm:"prefix"` tag an index carries the
search as long as the text starts with an ASCII character. Matches in the middle
stay with `Like`.

More terminators: `All()`, `Iter()` (cursor streaming instead of memory),
`First()`, `Count()`, `Exists()`, `UpdateSet(...)`, `Delete()`.

## Batch & bulk

```go
err := accounts.InsertMany(ctx, accs)                   // atomic (default)
err = accounts.InsertMany(ctx, million, orm.Chunked(10_000)) // chunks, one Tx each

n, err := accounts.Query(ctx).
	Where(orm.Eq("Status", "trial")).
	UpdateSet(orm.Set("Status", "expired"))             // one statement

n, err = accounts.Query(ctx).Where(orm.Lt("CreatedAt", cutoff)).Delete()
```

The **insert strategy is chosen by the engine**, not the caller: PostgreSQL and
YugabyteDB get up to 500 rows per statement, SQLite one prepared statement per
transaction. If `InsertMany` fails inside your own `Tx`, nothing of it remains.
For models that reference themselves ORM++ writes parents before children, so the
order in the slice does not matter; circular references are rejected before the
first write (`ErrInvalidReference`).
`Limit` and `Offset` apply to reads only; with `UpdateSet`/`Delete` they are an
error. Tenant, reference, `enum` and `required` checks apply in every path.

`UpdateSet` and `Delete` change everything or nothing. `UpdateSet` checks every
assignment, even if no row matches: the value must fit the field type without
loss (else `ErrInvalidValue`), and `required`, `enum` and references apply as on
insert. `nil` empties a pointer field. A `json` field also takes JSON text, which
is read into the field type and checked; `"null"` acts like `nil`.

## Pessimistic locking & transactions

```go
err := db.Tx(ctx, func(tx orm.Tx) error {
	acc, err := orm.Repo[Account](tx).GetForUpdate(ctx, id)  // row locked
	if err != nil { return err }
	acc.Balance -= amount
	return orm.Repo[Account](tx).Update(ctx, acc)
})
```

`SELECT ... FOR UPDATE` on Postgres/Yugabyte; SQLite emulates via the
serialised write connection — behaviourally identical. Rollback on error
return or panic; there is no nested `Tx` — always write through
`tx`, not `db`, inside the callback. Event appends may sit in the same
transaction as CRUD writes.

**Conflicts are retried:** If the database aborts a transaction because of a
write conflict or deadlock (SQLSTATE `40001`/`40P01`, also at commit), `Tx`
runs the callback again, up to ten attempts with growing back-off and jitter;
a cancelled context stops immediately. **The callback must therefore be
idempotent** — mails, external calls or in-memory counters belong after the
`Tx`, not inside it. Single write statements outside a transaction (`Insert`,
`Update`, `Delete`, `UpdateSet`) are retried on the same errors; if every
attempt fails, the caller receives the database error. While a YugabyteDB
node does not know a schema change yet, retrying goes on for up to 15 seconds.
