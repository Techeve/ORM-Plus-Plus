---
title: Leistung & Datenbank einrichten
description: Welche Datenbank, welche Einstellungen, welche Muster im Code.
sidebar:
  order: 10
---

## Welche Datenbank

**PostgreSQL** ist je Prozessorkern um ein Vielfaches schneller. In unseren
Messungen mit bis zu 5.000 gleichzeitigen Clients schaffte ein Server mit zwei
Kernen etwa fünfmal so viel wie ein YugabyteDB-Cluster aus fünf solchen Servern
auf demselben Rechner. Die Zahl der Clients ändert daran nichts: Ist der Server
ausgelastet, wächst nur die Wartezeit. Mit einer Sekunde Pause zwischen zwei
Aufrufen bediente PostgreSQL 10.000 Clients (Median 1,4 ms), der Cluster 2.000
(15 ms).

**YugabyteDB** lohnt sich, wenn der Ausfall eines Servers nicht auffallen darf
oder Daten in bestimmten Regionen liegen müssen. Fällt ein Knoten aus, stockt der
Betrieb einige Sekunden und läuft dann weiter. Jede Änderung stimmen dafür drei
Knoten ab. Mehr Durchsatz bringt ein weiterer Knoten nur auf eigener Hardware.

## PostgreSQL

Die Werkseinstellungen passen zu sehr kleinen Rechnern mit Festplatte. Für einen
Server mit 2 GB Arbeitsspeicher und SSD:

```ini
shared_buffers = 512MB          # ein Viertel des Arbeitsspeichers
effective_cache_size = 1400MB   # etwa drei Viertel
random_page_cost = 1.1          # SSD
max_wal_size = 4GB
min_wal_size = 1GB
checkpoint_timeout = 15min
work_mem = 8MB
max_connections = 200           # mindestens Instanzen × (pool_max_conns + 2)
```

Das brachte bei uns 13 % beim Lesen, 14 % beim Einfügen und 36 % beim Ändern.
Größere Rechner bekommen im selben Verhältnis mehr. WAL-Kompression, `io_uring`,
andere Sync-Methoden und XFS statt ext4 änderten nichts Messbares.

- **Gleicher Rechner:** über den Unix-Socket verbinden
  (`host=/var/run/postgresql`). Er braucht kein TLS, und das kostete hier beim
  Lesen ein Drittel des Durchsatzes. Übers Netz bleibt TLS an, dort war es ein
  Fünftel.
- **`synchronous_commit = off`** verdoppelt das Schreiben fast. Bei einem Absturz
  fehlt dann bis zu einer Sekunde bestätigter Änderungen, die Datenbank bleibt
  heil. Nur einschalten, wenn das vertretbar ist.
- **Verbindungen:** Auf zwei Kernen waren rund 60 Verbindungen über alle
  Instanzen am schnellsten, mehr bremst. Der Rest wartet im Pool besser. Je Instanz
  mindestens zwei: Ein Umbau hält eine davon fest. Dazu kommen je Instanz zwei
  Verbindungen für das Tenant-Register.

## YugabyteDB

**Kleine Tabellen zusammenlegen.** Liegen Tabelle, Index und referenzierte
Tabelle in verschiedenen Tablets, wird aus jedem Insert eine verteilte
Transaktion mit rund 50 Netzaufrufen. In einer Datenbank mit Colocation teilen
sich alle Tabellen ein Tablet:

```sql
CREATE DATABASE app WITH COLOCATION = true;
```

Das brachte 37 % mehr Inserts. Auch das Blättern durch ganze Tabellen (Migration,
`SealExisting`, `VerifyIntegrity`) wird schnell: Ohne Colocation ist der
Primärschlüssel nach Hash verteilt, und jede Seite liest die ganze Tabelle.
Colocation lohnt sich nicht für Tabellen, die über einen Knoten hinauswachsen.
Partitionen mit `orm.Placement` legt ORM++ immer getrennt an, damit sie in ihrer
Region bleiben.

**Einstellungen.** Wer `yb-tserver` und `yb-master` selbst startet statt mit
`yugabyted`, muss setzen, was `yugabyted` von allein einschaltet:

```
--use_memory_defaults_optimized_for_ysql=true
--ysql_pg_conf_csv=yb_enable_cbo=on
--ysql_enable_auto_analyze=true
--yb_enable_read_committed_isolation=true
```

Dazu empfiehlt der Hersteller Transparent Huge Pages (`always`) und für das
Datenverzeichnis XFS mit `noatime`. Bei einzelnen kurzen Zugriffen machten die
Schalter und Huge Pages keinen messbaren Unterschied; der Optimierer zählt bei
Abfragen über mehrere Tabellen.

**Alle Kopien an einem Standort?** Dann in `yb-tserver` und `yb-master` auch
`--durable_wal_write=true` setzen. Ab Werk bestätigt YugabyteDB eine Änderung,
bevor sie auf der Platte liegt, und holt das bis zu eine Sekunde später nach. Fällt
der Strom für alle Kopien zugleich aus, können sonst bestätigte Änderungen fehlen.
Das betrifft einen Cluster in einem Rechenzentrum und jede Region mit
`orm.Placement`, deren Kopien in einer Zone liegen. Bei uns kostete der Schalter
rund 30 % des Durchsatzes, ein einzelner Insert dauerte 23 statt 7 ms.

- **Alle Knoten in die DSN**, sonst bedient einer allein sämtliche Verbindungen.
- **Verteilte Tabellen starten mit einem Tablet** und teilen sich erst ab 128 MB.
  Vorher arbeitet nur ein Knoten daran.
- **Der eingebaute Connection Manager** kostet eine Zwischenstation (rund 10 %).
  Er hilft erst, wenn sehr viele Prozesse je eigene Verbindungen halten.

## Indizes

ORM++ stellt den Tenant in jedem Index voran, denn jede Abfrage fragt zuerst nach
ihm. Verweisspalten (`ref`) bekommen einen eigenen Index, sonst liest das Löschen
des Ziels die ganze Tabelle.

| Abfrage | Vorher | Nachher |
|---|---|---|
| Liste eines Tenants, PostgreSQL, 1 Mio. Zeilen | 48 ms | 2,8 ms |
| Liste eines Tenants, YugabyteDB, 200.000 Zeilen | 101 ms | 8,9 ms |
| Ziel mit `ondelete=cascade` löschen, PostgreSQL | 34 ms | 0,1 ms |

- **`index` und `orm.Index`** nur für Felder, nach denen gefiltert oder sortiert
  wird: Jeder Index macht das Schreiben teurer, auf YugabyteDB um bis zu 20 %.
- **Reihenfolge:** erst die Felder mit `Eq`, dann das Feld, nach dem sortiert wird.
- **Suche beim Tippen:** `prefix` und `orm.Prefix`. Auf YugabyteDB dauerte sie bei
  200.000 Zeilen 3 statt 236 ms mit `Like`.

**Umbau im Betrieb.** Ändert sich die Form eines Index, baut ORM++ ihn nach dem
Start im Hintergrund neu, sobald keine ältere Ausgabe mehr läuft. PostgreSQL
brauchte für drei Indizes auf einer Million Zeilen drei Sekunden, ohne messbare
Wirkung auf laufende Anfragen. YugabyteDB brauchte für vier Indizes einer nach
Regionen geteilten Tabelle mit 100.000 Zeilen gut eine Minute; einzelne Anfragen
dauerten dabei bis zu einer Sekunde. Lange Transaktionen halten den Umbau dort
auf. Den Stand zeigt `Health().Indexes`.

## Im Code

| Statt | Besser | Gewinn |
|---|---|---|
| `Insert` in einer Schleife | `InsertMany` | 30-fach |
| `Get` und `Update` je Zeile | `Query(ctx).Where(…).UpdateSet(…)` | eine Anweisung |
| `Get` in einer Schleife | `Where(orm.In("ID", ids...))` | eine Anweisung |
| Liste ohne Grenze | `Limit` und ein Index auf Filter und Sortierung | — |

`orm.Verified` kostet bei `Update` und `Upsert` eine zusätzliche Abfrage, bei
`Insert` und `Get` keine.

## Selbst messen

`examples/load` lässt Tausende Clients gleichzeitig lesen und schreiben,
`examples/bench` misst einzelne Vorgänge. Beides gehört auf einen eigenen Rechner,
nicht auf den der Datenbank.
