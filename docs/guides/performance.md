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
ausgelastet, wächst nur die Wartezeit.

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
max_connections = 200           # mindestens Instanzen × pool_max_conns
```

Das brachte bei uns 13 % beim Lesen, 14 % beim Einfügen und 36 % beim Ändern.
Größere Rechner bekommen im selben Verhältnis mehr. WAL-Kompression, `io_uring`
und andere Sync-Methoden änderten nichts Messbares.

- **Gleicher Rechner:** über den Unix-Socket verbinden
  (`host=/var/run/postgresql`). Er braucht kein TLS, und das kostete hier beim
  Lesen ein Drittel des Durchsatzes. Übers Netz bleibt TLS an, dort war es ein
  Fünftel.
- **`synchronous_commit = off`** verdoppelt das Schreiben fast. Bei einem Absturz
  fehlt dann bis zu einer Sekunde bestätigter Änderungen, die Datenbank bleibt
  heil. Nur einschalten, wenn das vertretbar ist.
- **Verbindungen:** Auf zwei Kernen waren rund 60 Verbindungen über alle
  Instanzen am schnellsten, mehr bremst. Der Rest wartet im Pool besser.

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

Dazu empfiehlt der Hersteller Transparent Huge Pages (`always`) und XFS für das
Datenverzeichnis. Für einzelne kurze Zugriffe machten diese Einstellungen keinen
messbaren Unterschied; der Optimierer zählt bei Abfragen über mehrere Tabellen.

- **Alle Knoten in die DSN**, sonst bedient einer allein sämtliche Verbindungen.
- **Verteilte Tabellen starten mit einem Tablet** und teilen sich erst ab 128 MB.
  Vorher arbeitet nur ein Knoten daran.
- **Der eingebaute Connection Manager** kostet eine Zwischenstation (rund 10 %).
  Er hilft erst, wenn sehr viele Prozesse je eigene Verbindungen halten.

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
