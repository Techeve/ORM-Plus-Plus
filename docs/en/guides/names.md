---
title: Names of models and fields
description: How tables and columns are named, which names are taken, and what Migrate rejects.
sidebar:
  order: 2
---

Tables and columns are named after the model and its fields, in lower case with
underscores:

| Go | Database |
|---|---|
| model `ProviderAccount` | table `provider_account` |
| field `ProjectID` | column `project_id` |
| field `APIKey` | column `api_key` |

## SQL words are allowed

`Order`, `User`, `Group`, `Unique`, `Select` or `Table` work as a model and as a
field. ORM++ puts every name in quotes, so the database never reads it as a
command. Only in your own SQL do you have to write the quotes yourself:
`SELECT * FROM "order"`.

## Names that are taken

Other names are already used by ORM++ or by the database. `Migrate` checks this
before any change to the database and stops with a message that gives the name and
the remedy. This is the same on every database: what starts on SQLite does not
fail later on PostgreSQL because of a name.

**Models**

| Not allowed | Example | Why |
|---|---|---|
| starts with `Ormpp` as a separate word | `OrmppTenants` | system tables of ORM++ (`ormpp_…`) |
| starts with `Pg` as a separate word | `PgClass` | system catalog of PostgreSQL (`pg_…`) |
| starts with `Sqlite` as a separate word | `SqliteMaster` | reserved for SQLite itself (`sqlite_…`) |
| ends with `Ormppneu`, `Ormppweg`, `Vorgeo`, `Vorglobal` | `OrderOrmppneu` | temporary tables while `Order` is [rebuilt](/en/guides/geo/) |

**Models next to other models**

Tables, indexes and primary keys share one namespace in the database. Next to a
model `Order`, these names are therefore taken:

| Not allowed next to `Order` | Why |
|---|---|
| `OrderPkey` | primary key of `Order` |
| `IxOrder…`, `UxOrder…`, `PxOrder…` | index of `Order`, if it exists: `IxOrderStatus` when `Status` has `index` |
| `OrderGeoDefault`, `OrderGeo<Region>` | partitions, once a topology is declared |
| `OrderEvents`, `OrderEventsArchive`, `OrderSnapshots`, `OrderEventsGeoDefault` | side tables if `Order` is event-sourced; their keys and indexes as well |
| a second model with the same table | `HTTPLog` and `HttpLog` are both `http_log` |

**Fields**

| Not allowed | Why |
|---|---|
| `Geo`, `TenantID` (not with `TenantFree`), `GeoReplicas` (with `GeoFlexible`), `RowMac` (with `Verified`) | columns of ORM++ |
| `ID`, `AggregateSeq` in event-sourced models | columns of the read model |
| `<Field>Lookup` next to a field with `lookup` | search column of that field |
| `Xmin`, `Xmax`, `Cmin`, `Cmax`, `Ctid`, `Tableoid`, `Ybctid` | system columns of PostgreSQL and YugabyteDB |
| two fields with the same column | `UserID` and `UserId` are both `user_id` |
| two fields whose columns match in the first 63 bytes | PostgreSQL cuts names there |

## Names in JSON

If two fields carry the same JSON name, `encoding/json` leaves them out without
any message:

```go
type Contact struct {
	Private string `json:"mail"`
	Work    string `json:"mail"`
}
```

- **In the model itself**, ORM++ takes care of it: the fields have their own
  columns, and export, import and snapshots carry them separately. The JSON output
  of your application still leaves them out.
- **In a struct behind `orm:"json"` and in event payloads**, the values would be
  lost as soon as they are saved. `Migrate` rejects such structs: change the JSON
  names, or leave a field out on purpose with `json:"-"`. This also applies when a
  field hides one with the same name from an embedded struct.

## Fields without a name of their own

ORM++ stores only exported fields with a name of their own. `Migrate` rejects
embedded values and lower-case fields with an `orm` tag, so that no value and no
rule is missing unnoticed:

```go
type User struct {
	ID    orm.ID `orm:"pk"`
	Email Email  `orm:"unique"` // right: named field
	// Email `orm:"unique"`     // rejected: embedded
	// email string `orm:"unique"` // rejected: not exported
}
```

`orm.Aggregate`, embedded locks such as `sync.Mutex`, and anything with `orm:"-"`
remain allowed.

## When a name is taken

If the table is new, rename the model or field. If it already holds data,
[`ReplaceModel`](/en/guides/migration/#rebuilding-with-replacemodel) moves a CRUD
model into one with a new name; the old struct may still carry the taken name.

The exception are the temporary tables (ending in `_ormppneu`, `_ormppweg`,
`_vorgeo`, `_vorglobal`): a start drops them or takes them over. Rename a table of
your own with such a name by hand first:
`ALTER TABLE "order_vorgeo" RENAME TO "order_notes"`.
