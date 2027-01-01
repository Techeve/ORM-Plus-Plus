---
title: Instantiation & connection
description: Open, options, Close.
sidebar:
  order: 1
---

## Open

```go
func Open(driver Driver, opts ...OpenOption) (*DB, error)
```

Builds the connection pool, validates the instance geo against the topology,
registers the instance in the instance registry (with heartbeat) and loads the
type dictionary. `Open` performs **no** schema changes — that is `Migrate`'s
job.

On PostgreSQL/YugabyteDB `Open` checks whether the backend knows advisory
locks. Only if it rejects them does ORM++ work without them. If the check does
not get through for any other reason, even after several attempts, `Open`
fails.

**Drivers:** `orm.SQLite(path)` · `orm.Postgres(dsn)` · `orm.Yugabyte(dsn)`.

**SQLite in memory:** `orm.SQLite(":memory:")` is meant for tests only.
Reads outside a transaction also see data of a transaction that is still open and
may be rolled back. A database file does not have this limitation.

**SQLite file:** a new database file is created with mode `0600`, existing ones
stay as they are. Deleted content is overwritten (`secure_delete`).

**TLS (Postgres/YugabyteDB):** if neither the DSN (`sslmode`) nor `PGSSLMODE` says
anything about TLS and the connection to another machine may come up unencrypted,
`Open` logs a warning. `sslmode=verify-full` is recommended.

**A database of its own:** ORM++ should ideally have a database of its own. If it
shares one with other roles, those should not have `EXECUTE` on the advisory lock
functions (`pg_advisory_*`, `pg_try_advisory_*`): a foreign lock under the same
key holds ORM++ up.

**Connection pool (Postgres/YugabyteDB):** whoever waits first gets a connection
first. The defaults can be changed in the DSN:

| DSN parameter | Meaning | Default |
|---|---|---|
| `pool_max_conns` | connections per app instance | `30` |
| `pool_max_conn_lifetime` | lifetime of a connection | `10m` |
| `pool_max_conn_idle_time` | idle time before closing | `5m` |
| `connect_timeout` | seconds per server when connecting | `5` |
| `statement_timeout` | milliseconds per statement, enforced by the server | off |

On top of `pool_max_conns`, every instance holds up to two connections for the
tenant registry. Count them in the server's `max_connections`.

**Several servers:** with `orm.Yugabyte`, list all nearby nodes in the DSN. New
connections take turns across them:

```go
orm.Yugabyte("postgres://user@a:5433,b:5433,c:5433/db?statement_timeout=8000")
```

**When a server fails:** if a server stops responding, ORM++ gives up on the
connection after ten seconds. Reads outside a transaction then continue on a new
connection by themselves. A write returns an error, because it is unknown whether
it still arrived.

**Options:**

| Option | Meaning | Default |
|---|---|---|
| `orm.InstanceGeo(geo string)` | Region this process runs in. | `"local"` |
| `orm.MigrationRole(role)` | `MigrationNone` \| `MigrationWorker` | `MigrationNone` |
| `orm.AppVersion(v string)` | Application version (ops view). | `""` |
| `orm.DefaultSnapshotEvery(n int)` | Global snapshot default for ES models. | `100` |
| `orm.EventTypePrefix(p string)` | Prefix for CloudEvents types, for all models. [Do not change it](/en/guides/event-sourcing/) once events are stored. | module-path based |
| `orm.Encryption(p KeyProvider)` | Enable field encryption. | — |
| `orm.Integrity(p KeyProvider)` | Separate key for `orm.Verified()`. | derived from `Encryption` |

```go
db, err := orm.Open(orm.Yugabyte(dsnUSEast),
	orm.InstanceGeo("us-east"),
	orm.MigrationRole(orm.MigrationWorker),
	orm.AppVersion("1.4.2"),
)
```

## Close

```go
func (db *DB) Close() error
```

Deregisters the instance (leases released, workers stopped) and closes the pool.
