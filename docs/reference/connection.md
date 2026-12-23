---
title: Instanziierung & Verbindung
description: Open, Optionen, Close.
sidebar:
  order: 1
---

## Open

```go
func Open(driver Driver, opts ...OpenOption) (*DB, error)
```

Baut den Verbindungspool auf, validiert das Instanz-Geo gegen die Topologie,
registriert die Instanz im Instanzregister (mit Heartbeat) und lädt das
Typ-Wörterbuch. `Open` führt **keine** Schema-Änderungen aus — das macht
`Migrate`.

**Treiber:** `orm.SQLite(path)` · `orm.Postgres(dsn)` · `orm.Yugabyte(dsn)`.

**Verbindungspool (Postgres/YugabyteDB):** höchstens 30 offene und 10
Leerlauf-Verbindungen, Lebensdauer 10 min, Leerlauf 5 min; der Ping beim
Öffnen hat 10 s. Die DSN-Parameter `connect_timeout` (Sekunden, gilt für den
ganzen Verbindungsaufbau) und `statement_timeout` (Millisekunden, gilt für
jede Anweisung jeder Pool-Verbindung) reicht pgx durch — beides sollte für
verteilte Cluster gesetzt sein, damit eine halb tote Region Abfragen nicht
unbegrenzt festhält:

```go
orm.Yugabyte("postgres://user@host:5433/db?connect_timeout=3&statement_timeout=8000")
```


**Optionen:**

| Option | Bedeutung | Default |
|---|---|---|
| `orm.InstanceGeo(geo string)` | Region, in der dieser Prozess läuft. | `"local"` |
| `orm.MigrationRole(role)` | `MigrationNone` \| `MigrationWorker` | `MigrationNone` |
| `orm.AppVersion(v string)` | Version der Anwendung (Betriebs-Sicht). | `""` |
| `orm.DefaultSnapshotEvery(n int)` | Globaler Snapshot-Default für ES-Modelle. | `100` |
| `orm.EventTypePrefix(p string)` | Präfix für CloudEvents-Typen. | modulpfad-basiert |
| `orm.Encryption(p KeyProvider)` | Feld-Verschlüsselung aktivieren. | — |
| `orm.Integrity(p KeyProvider)` | Eigener Schlüssel für `orm.Verified()`. | aus `Encryption` abgeleitet |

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

Meldet die Instanz im Register ab (Leases werden freigegeben, Worker gestoppt)
und schließt den Pool.
