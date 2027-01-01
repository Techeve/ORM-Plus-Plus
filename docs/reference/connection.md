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

Auf PostgreSQL/YugabyteDB prüft `Open`, ob das Backend Advisory-Sperren kennt.
Nur wenn es sie ablehnt, arbeitet ORM++ ohne sie. Kommt die Prüfung aus einem
anderen Grund auch nach mehreren Versuchen nicht durch, schlägt `Open` fehl.

**Treiber:** `orm.SQLite(path)` · `orm.Postgres(dsn)` · `orm.Yugabyte(dsn)`.

**SQLite im Arbeitsspeicher:** `orm.SQLite(":memory:")` ist nur für Tests
gedacht. Lesezugriffe außerhalb einer Transaktion sehen dort auch Daten einer noch
offenen Transaktion, die sie womöglich zurückrollt. Eine Datenbankdatei hat diese
Einschränkung nicht.

**SQLite-Datei:** Eine neue Datenbankdatei entsteht mit den Rechten `0600`,
vorhandene bleiben, wie sie sind. Gelöschte Inhalte werden überschrieben
(`secure_delete`).

**TLS (Postgres/YugabyteDB):** Sagt weder die DSN (`sslmode`) noch `PGSSLMODE`
etwas über TLS und kann die Verbindung zu einem anderen Rechner unverschlüsselt
zustande kommen, warnt `Open` im Log. Empfohlen ist `sslmode=verify-full`.

**Eigene Datenbank:** Am besten bekommt ORM++ eine eigene Datenbank. Teilt es sie
mit anderen Rollen, sollten diese kein `EXECUTE` auf die Advisory-Sperren
(`pg_advisory_*`, `pg_try_advisory_*`) haben: Eine fremde Sperre unter demselben
Schlüssel hält ORM++ auf.

**Verbindungspool (Postgres/YugabyteDB):** Wer zuerst wartet, bekommt zuerst
eine Verbindung. Die Vorgaben lassen sich in der DSN ändern:

| DSN-Parameter | Bedeutung | Vorgabe |
|---|---|---|
| `pool_max_conns` | Verbindungen je App-Instanz | `30` |
| `pool_max_conn_lifetime` | Lebensdauer einer Verbindung | `10m` |
| `pool_max_conn_idle_time` | Leerlauf bis zum Schließen | `5m` |
| `connect_timeout` | Sekunden je Server beim Verbindungsaufbau | `5` |
| `statement_timeout` | Millisekunden je Anweisung, prüft der Server | aus |

Zusätzlich zu `pool_max_conns` hält jede Instanz bis zu zwei Verbindungen für
das Tenant-Register. In `max_connections` des Servers mitrechnen.

**Mehrere Server:** Mit `orm.Yugabyte` gehören alle regional nahen Knoten in die
DSN. Neue Verbindungen verteilen sich reihum auf sie:

```go
orm.Yugabyte("postgres://user@a:5433,b:5433,c:5433/db?statement_timeout=8000")
```

**Ausfall eines Servers:** Antwortet ein Server nicht mehr, gibt ORM++ die
Verbindung nach zehn Sekunden auf. Lesezugriffe außerhalb einer Transaktion
laufen dann von selbst auf einer neuen Verbindung. Ein Schreibzugriff meldet einen
Fehler, denn offen ist, ob er noch ankam.

**Optionen:**

| Option | Bedeutung | Default |
|---|---|---|
| `orm.InstanceGeo(geo string)` | Region, in der dieser Prozess läuft. | `"local"` |
| `orm.MigrationRole(role)` | `MigrationNone` \| `MigrationWorker` | `MigrationNone` |
| `orm.AppVersion(v string)` | Version der Anwendung (Betriebs-Sicht). | `""` |
| `orm.DefaultSnapshotEvery(n int)` | Globaler Snapshot-Default für ES-Modelle. | `100` |
| `orm.EventTypePrefix(p string)` | Präfix für CloudEvents-Typen, für alle Modelle. [Nicht ändern](/guides/event-sourcing/), sobald Ereignisse gespeichert sind. | modulpfad-basiert |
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
