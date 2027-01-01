---
title: Schema versions & migration
description: Expand/contract with dual-write — zero-downtime migration.
sidebar:
  order: 4
---

## Declaration

```go
orm.SchemaVersion(db, 3)   // schema version this app build expects

orm.MigrationTo(db, 3,     // steps from 2 to 3; older MigrationTo stay in the code
	orm.ReplaceModel[ZoneV2, DNSZone](func(ctx, old ZoneV2) (DNSZone, error) {
		return DNSZone{ /* rebuild */ }, nil
	}),
	orm.BatchScript("normalize-records", func(ctx, b orm.Batch) error {
		// b yields rows in chunks; the engine manages the checkpoint
		return nil
	}),
)
```

- **Additive changes** (new column/index/model) need no step (auto-diff).
- **Loosened columns:** If a required field becomes a pointer, or `enum` gets
  more values or goes away, `Migrate` adjusts the existing column, without a step
  of its own. Nothing is ever tightened: the database accepts the previous and
  the new values. Older instances may read `NULL` or new values afterwards. Plan
  for locks on large tables: SQLite rebuilds the table in one transaction (write
  lock, extra space), PostgreSQL checks all rows when an `enum` is widened and
  locks the table for that time.
- **Indexes** are synced by ORM++ after every start without stopping writes; the tags `index`, `unique` and `prefix` need no new `SchemaVersion`. State: `Health().Indexes`.
- **Dropped fields** are marked `deprecated`, never deleted automatically.
- **Drift protection:** models changed without a version bump ⇒ startup error (checksum).
- **Checked up front:** `SchemaVersion` and `MigrationTo` start at 1. A lower
  version, a duplicate step, or a new non-pointer `enum` column without `default` and without
  `""` in its set on a table with rows makes `Migrate` fail before it changes
  anything.

## Rebuilding with ReplaceModel

The transformation runs in the backfill and for every later change of the old
generation. Tenant and region are kept, and so is the ID unless the
transformation sets one. `required`, `enum` and references (within the row's
tenant) apply.

If the new model rejects a row (error or panic in the transformation, required
field, `enum`, reference or another error in its data), the row is
[set aside](#deferred-changes): `Migrate` completes and warns,
`FinalizeMigration` returns `ErrMigrationPending` as long as any remain. If the
very first ten rows fail, `Migrate` aborts, and it always aborts if a key is
missing. The message names table and primary key; if the old model has
`encrypted` fields, it names only the kind of error.

Until `FinalizeMigration`, moves are blocked: `MoveTenant` and a `SetGeo` that
would have to move something return `ErrMigrationPending`
([Geo-partitioning](/en/guides/geo/#moving-to-another-region)).

If the transformation sets its own ID, ORM++ remembers the mapping to the old
row, so later updates and deletes hit the same row. A `version` value from the
transformation applies only on creation.

If the target table already holds a row under that ID which did not come from
this old row, that is `ErrUniqueConflict` and the row is set aside. If one tenant
has the same ID in two regions, both rows share one mapping and one of them can
be set aside: clean up such duplicate IDs beforehand.

If the old table is sealed with [`orm.Verified`](/en/guides/integrity/), the
rebuild verifies every row it reads. This needs `orm.Integrity` or
`orm.Encryption`.

:::caution
If a migration is already in backfill or dual-write when you update the library,
the new checks do not apply to the rows already carried over. With own IDs their
mapping is missing, so later changes of the old generation do not reach them. An
old pending delete without a tenant that cannot be assigned unambiguously holds
up `FinalizeMigration`. Finish such migrations before updating.
:::

## Execution

```go
err := db.Migrate(ctx)   // normal case, idempotent
```

`Migrate` runs the state machine
`idle → expanding → backfill → dual-write → finalizing → idle`:

- **expanding:** additive DDL, global, one leader (lease).
- **backfill:** geo-parallel; the work unit is the shard `(step, geo, key
  range)`, leased only to workers **in the same region**. Resumable, throttleable.
- **dual-write:** old instances keep running unchanged; their changes are
  continuously carried into the new structure, each exactly once. Both app
  generations coexist. A delete acts like `Repository.Delete`.
- **finalizing:** explicit — ends dual-write, removes `deprecated` fields and
  old tables.

```go
err := db.FinalizeMigration(ctx, 3)
```

Precondition (checked): no live instance with an older schema version in the
register, all regions finished backfilling, all changes carried over.

## Deferred changes

If a change of the old generation fails because of its data, such as an error or
panic in the transformation, it is set aside and retried with a growing delay (up
to 10 minutes). Only later changes of the same row wait, all others continue. The
log reports table, key and error, `MigrationStatus` counts them in `Deferred`.
`FinalizeMigration` retries them right away and returns `ErrMigrationPending` as
long as any remain. Rows already rejected during the
[rebuild](#rebuilding-with-replacemodel) wait the same way.

## Cluster rollout

1. Roll out the new app version (schema version n+1) region by region —
   `Migrate` moves to `expanding`, then `backfill`, then `dual-write`.
2. Retire old instances (the register empties).
3. `FinalizeMigration` — from an ops job or manually.

## Example: batch migration script with its own checkpoint

`BatchScript` itself doesn't prescribe an iteration strategy — the script
uses the normal query and update APIs and manages its own progress. Here's a
normalization that resumes exactly where it left off after a restart:

```go
orm.MigrationTo(db, 4,
	orm.BatchScript("normalize-email", func(ctx context.Context, b orm.Batch) error {
		last, err := b.Checkpoint(ctx) // "" on the very first run
		if err != nil {
			return err
		}

		var processed int64
		for account, err := range orm.Query[ProviderAccount](db, ctx).
			Where(orm.Gt("ID", last)).
			OrderBy("ID", orm.Asc).
			Iter() {
			if err != nil {
				return err
			}
			normalized := strings.ToLower(strings.TrimSpace(account.Email))
			if normalized == account.Email {
				continue
			}
			if _, err := orm.Query[ProviderAccount](db, ctx).
				Where(orm.Eq("ID", account.ID)).
				UpdateSet(orm.Set("Email", normalized)); err != nil {
				return err
			}
			processed++
			if processed%500 == 0 { // checkpoint every 500 rows, not every single one
				if err := b.SaveCheckpoint(ctx, account.ID.String(), processed); err != nil {
					return err
				}
			}
		}
		return nil
	}),
)
```

If the process dies mid-run, the next attempt finds the last saved ID via
`b.Checkpoint(ctx)` and resumes exactly there through the
`Where(orm.Gt("ID", last))` condition — the script only needs to be
idempotent to set up, not recompute the whole backfill.
