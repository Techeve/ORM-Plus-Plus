---
title: Protect rows against tampering
description: orm.Verified — a check value per row that exposes direct changes to the database.
sidebar:
  order: 7
---

Anyone with write access to the database can change or insert rows without going
through the application. `orm.Verified()` makes that visible: ORM++ stores a
check value with every row (HMAC-SHA-256, column `row_mac`) that only the holder
of the key can compute. If it does not match, reading fails with
`orm.ErrIntegrity`.

```go
db, err := orm.Open(orm.Postgres(dsn),
	orm.Encryption(keys),
)
orm.Register[User](db, orm.CRUD(), orm.Verified())
```

The check value covers table, tenant, primary key and all fields. Every write
path of ORM++ keeps it up to date. The application's calls stay the same.

## The key

By default ORM++ derives the key from the one given to `orm.Encryption`. To use
a separate one, pass `orm.Integrity(keys)`, also an `orm.KeyProvider`, with at
least 32 bytes per key. Keep it out of the database and out of its backups:
whoever has both can create valid check values.

Every check value carries the ID of its key. After a key change, old rows stay
valid as long as `Key(id)` still returns the old key.

You cannot simply switch from the derived key to a separate one (or back): all
existing check values would become invalid. To do so, run `VerifyIntegrity` first,
then add `orm.SealOnly()` again, switch the key, call `SealExisting` and remove
`orm.SealOnly()`.

## What is detected and what is not

| Direct change in the database | Detected |
|---|---|
| Field changed, row inserted or copied | yes |
| Row moved to another tenant | yes |
| Value stored differently (binary instead of text, time written another way, `'null'` instead of `NULL`, `1.0` in an integer field) | yes |
| Check value deleted or taken from another row | yes |
| Row copied to another region (only with a topology) | only by `Get`, on writes and with `VerifyIntegrity` |
| Row deleted | no |
| Older, genuine state of the same row put back | no |
| Region changed (`geo`) | no |
| Change made with knowledge of the key | no |

Equivalent are `NULL` and empty for an unencrypted `*[]byte`, `null` for map,
slice and interface, and `5` and `5.0` in float and `any` fields.

`Get`, `First`, `All`, `Iter` and the tenant export check every row they read.
`Count` and `Exists` read no rows and check nothing: never base permissions on
them alone. The database also evaluates conditions on unchecked values. A row can
therefore be missing from a result, but it cannot appear in it with changed
content.

`Update`, `Upsert` and `UpdateSet` check the existing row before changing it.
Otherwise a tampered row would receive a valid check value the next time it is
saved. `Delete` does not check the row it deletes, so that you can get rid of it.

## Introducing it in an existing application

New tables are protected from the start. In a table that already exists, the old
rows have no check value yet:

1. Add `orm.Verified(orm.SealOnly())` and raise the `SchemaVersion`. ORM++ now
   writes check values but does not require them when reading.
2. Bring every instance to this version and complete the migration with
   `FinalizeMigration`.
3. Call `db.SealExisting(ctx)` once. It gives every old row a check value.
4. Remove `orm.SealOnly()`. The protection is now active. The `SchemaVersion`
   stays the same for this step.

`SealExisting` declares the current content of the table to be genuine. That is
why ORM++ never calls it by itself. If you skip step 3, the next `Migrate`
returns an error before anything is changed.

Rows that are not stored the way ORM++ writes them cannot be sealed. All others
get their check value, `SealExisting` returns `ErrIntegrity` with the count and up
to 20 rows. Correct those rows and call `SealExisting` again.

## Adding and removing fields

This works as usual, existing rows stay valid. `FinalizeMigration` updates their
check values and rewrites the affected rows once.

## Checking all existing data

`VerifyIntegrity` goes through all protected tables, across all tenants, and
does not stop at the first finding:

```go
findings, err := db.VerifyIntegrity(ctx)
if err != nil {
	return err
}
for _, f := range findings {
	log.Printf("%s %s (tenant %s): %v", f.Model, f.ID, f.Tenant, f.Err)
}
```

It works well as a nightly job and after restoring a database backup.

## A row reports `ErrIntegrity`

First find out where the change came from. Then there are two ways forward:
delete the row and create it again, or restore it from a backup. There is no way
to declare a single row valid afterwards.

If the key is lost, the data is not: remove `orm.Verified()` and raise the
`SchemaVersion`, and it can be read again. Switch all instances together, because
older ones reject rows without a check value. Encrypted fields still need their
own key. Then introduce the protection again as described above.

## Cost

`Insert` and `Get` need no extra query. `Update` and `Upsert` first read the row
and take longer by that one query. `UpdateSet` reads and checks all
matching rows and writes them in batches of at most 100, which takes several times as
long for large numbers of rows.
`Verified` makes sense for tables that permissions depend on, such as users,
logins and memberships, not for tables with very many writes.

**Limits:** `Verified` applies to CRUD models. `Register` rejects it on
event-sourced models.
