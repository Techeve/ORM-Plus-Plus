---
title: Field encryption
description: The encrypted tag, key rotation, limits.
sidebar:
  order: 6
---

Fields with the `encrypted` tag are encrypted by the engine before writing
(**AES-256-GCM**) and transparently decrypted on read — identical on all
backends, the DB only ever sees ciphertext (`BYTEA`/`BLOB`).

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

- `orm.Encryption(provider)` is an `Open` option; without it `Migrate` fails
  for models with `encrypted` fields. `orm.StaticKey([]byte)` (32 bytes) is the
  simplest provider; the `orm.KeyProvider` interface (current key + lookup by
  key ID) is **rotation-ready** from day one — every ciphertext carries the ID
  of the key used, rotation happens lazily on the next write.
- `encrypted` applies to `string` and `[]byte` fields (also pointers) and is
  not combinable with `pk`/`index`/`json`/`version`/`default`/`enum`/`ref`.
  `unique` works only together with `lookup` (blind index for equality searches).
- Encrypted fields are **not indexable, filterable or sortable** — the DB
  cannot meaningfully compare ciphertext.
- **v1 scope:** `encrypted` works on CRUD models. On event-sourced models
  (snapshots and event payloads, also in nested types; `lookup` likewise) it is
  currently rejected at `Migrate` and follows in a later version. It is rejected
  inside an `orm:"json"` field too, because that is stored in plain text in the
  database. Declare a secret as a field of its own, or exclude it with
  `json:"-"`.

## Values bound to their row

Every ciphertext is valid only for the table, column, tenant and row it was
written for. If someone with write access to the database copies it elsewhere,
reading fails. Replaying an older value of the same cell is not detected.

The search index of a `lookup` field is specific to table, column and tenant, but
not to the row. Instead, `First`, `All` and
`Iter` compare every hit with the value searched for and return an error if it
does not match. `UpdateSet` and `Delete` do the same: they read the hits locked
first, in the same transaction. `Count` and `Exists` do not: never base
permissions on them alone.

Values written by older ORM++ versions do not have this binding yet. To convert
an existing application:

1. Bring every instance to a version that **reads** bound values.
2. Bring every instance to a version that **writes** them. `Migrate` then binds
   existing data too. From then on you can only go back as far as step 1.

After that ORM++ stops accepting unbound values on its own
(`ErrUnboundCiphertext`): at the earliest one day after the conversion, once no
older instance is running and no unbound value is left. As long as some remain,
`Migrate` warns and they stay readable. If an older instance writes again, the
rejection is suspended for that time. If the same old ciphertext sits in several
columns or under several tenants, it stays unbound; set the value again through
the application. Someone who can write to the database can lift this automatic
rejection; the fixed setting is `orm.RequireBound()`.

`orm.RequireBound()` turns the rejection on for good, no earlier than one day
after step 2:

```go
db, err := orm.Open(orm.Postgres(dsn),
	orm.Encryption(keys, orm.RequireBound()),
)
```

If anything is left then, `Migrate` returns `ErrUnboundCiphertext`.
`orm.EncryptFields` no longer encrypts plain text either; such a step needs
`RequireBound` removed once.

When a mandatory `encrypted` column is added later, its cells are empty at first.
`Migrate` fills them with an encrypted empty value. With `RequireBound`, ORM++
rejects empty cells afterwards: from the first start at least one day later, once
`FinalizeMigration` has run and no instance with an older schema is left. `NULL` in
pointer fields stays allowed.

With a single instance, step 1 can be skipped: stop the old version, start the
new one.

## Encrypting existing plain text

`orm.EncryptFields` encrypts existing columns as a step of a
[migration](/en/guides/migration/). Values stored as text (SQLite) always count
as plain text there. If a value looks like ciphertext and cannot be opened, it
counts as plain text in `string` fields if it is valid UTF-8. In `[]byte` fields,
without valid UTF-8 or with `RequireBound`, the step aborts and names table, key
and field.

The step accepts plain text only while the column is being converted. Once that is
complete, another run aborts on plain text; set the value again through the
application. Finish an interrupted step with the version it started under before
updating ORM++.

While instances with an older `SchemaVersion` are running, the conversion stays
open. A later start without them encrypts the plain text they have written since.
`FinalizeMigration` fails on a row that cannot be converted.

ORM++ drops its indexes on the column. A unique one stays until no older instance
is running: until then it rejects duplicate plain text values. On SQLite `VACUUM` runs afterwards so that
earlier plain text does not stay in the file. If something is reading the database
at that moment, a warning is logged; then run `VACUUM` once by hand. Backups made
before still contain the plain text.

## Search index

The index of a `lookup` field uses a key of its own. It is stored in the table
`ormpp_lookup_key`, wrapped with the master key.

- **Key rotation:** searches and `unique` keep working, nothing is rebuilt. ORM++
  only re-wraps the index key, at startup or a few seconds after a change at
  runtime. Until then the old master key must still be available.
- **Backup:** `ormpp_lookup_key` belongs in it. Without the row the application
  does not start.
- **Updating from an older version:** `Migrate` converts existing values as soon as
  no instance of the old version is running. With a rolling update that is the next
  start afterwards. **From then on there is no way back to the older version**, it
  would not find the new values. Do not change the master key until everything is
  converted.
- **Missing index values** are filled in by `Migrate`, for instance for a new
  `lookup` tag on an existing column or for rows written by older instances.
- **Duplicate values:** if a `unique` rule over a `lookup` field is new to the
  data, and two values would be equal ignoring case and surrounding whitespace,
  `Migrate` aborts before any change and names table and keys.
- **Limit:** the index key stays the same across a rotation. Someone holding the
  old master key and an old copy of the database could match new index values by
  trial. It does not let them open new encrypted values.

## Example: key rotation

`StaticKey` is fine to get started, but it's a single key with no rotation.
For production, implement `orm.KeyProvider` yourself — for example against a
KMS that tracks multiple key versions:

```go
type kmsKeys struct{ kms *kms.Client }

// CurrentKey returns the key used to write NEW ciphertext.
func (k kmsKeys) CurrentKey() (id string, key []byte, err error) {
	return k.kms.CurrentKeyID(), k.kms.Fetch(k.kms.CurrentKeyID()), nil
}

// Key resolves a key ID stored in ciphertext when READING.
func (k kmsKeys) Key(id string) ([]byte, error) {
	return k.kms.Fetch(id), nil
}

db, err := orm.Open(orm.Postgres(dsn),
	orm.Encryption(kmsKeys{kms: kmsClient}),
)
```

Rotation needs no migration step: as soon as the KMS returns a new
`CurrentKeyID()`, every subsequent write encrypts with it. Old rows stay
readable because their ciphertext carries the original key ID and `Key(id)`
resolves it. Search fields still find them ([search index](#search-index)) — old and
new keys coexist until a batch migration script (see
[Migration](/en/guides/migration/)) re-encrypts the existing rows whenever
convenient.
