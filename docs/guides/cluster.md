---
title: Worker & Clusterbetrieb
description: StartWorkers, Deployment-Muster, Verhalten im Fehlerfall.
sidebar:
  order: 9
---

## Worker starten

```go
err := db.StartWorkers(ctx)
```

Startet die Hintergrund-Verarbeitung dieser Instanz: Projektionen,
`OnEvent`-Reaktoren, Snapshot- und Archiv-Worker, ggf. Migrations-Shards.
Koordination über **Leases mit Fencing** in der DB — pro Aufgabe arbeitet
clusterweit genau eine Instanz, sticky; fällt sie aus (Lease-TTL bzw. `Close`),
übernimmt eine andere. `ctx`-Abbruch oder `db.Close()` stoppt die Worker sauber.

**Eine tote Region hält die übrigen nicht auf.** Auf Postgres/YugabyteDB hat jede
deklarierte Region einen eigenen Worker für Projektion, Reaktoren, Snapshots und
Archiv, der nur ihre Partitionen liest. Scheitert oder hängt eine Region, pausiert
nur ihre Aufgabe: Frist 30 s, danach 10 s Pause und eine Warnung über `log/slog`.
Die übrigen laufen ohne Verzögerung weiter, die ausgefallene holt nach ihrer
Rückkehr alles nach. Die Worker belegen zusammen höchstens die Hälfte des
Verbindungspools; mit weniger als vier Verbindungen (`pool_max_conns`) arbeiten
sie nacheinander und warten doch aufeinander. Events von vor der Topologie
(`geo = 'local'`) bearbeitet nur, wer auch `orm.Region("local")` deklariert. Die Regionen kommen aus der deklarierten
Topologie, nicht aus einer Abfrage über alle Partitionen. Der Herzschlag der
Instanz läuft in einer eigenen Schleife und steht auch bei hängender Arbeit nicht.

Eine einmalige Wartezeit bleibt auf YugabyteDB möglich: Die Tabellen der Engine
(`ormpp_*`) sind über alle Regionen repliziert. Lag die führende Kopie von einer in
der ausgefallenen Region, warten Zugriffe, bis eine andere übernimmt (gemessen 13
bis 15 s). Wer das vermeiden will, hält die Leader mit
`yb-admin set_preferred_zones` in der Region, die am wenigsten ausfallen darf.

## Deployment-Muster

**Ein Prozess (SQLite, Desktop/Demo):**

```go
db, _ := orm.Open(orm.SQLite("./app.db"))
registerModels(db)          // Register + Topology + SchemaVersion
db.Migrate(ctx)
db.StartWorkers(ctx)        // trivial: eine Region, ein Prozess
```

**N gleichartige App-Instanzen (Postgres/Yugabyte):** identischer Code — jede
Instanz ruft `Migrate` (nur der Lease-Gewinner arbeitet) und `StartWorkers`
(Leases verteilen die Arbeit). Kein Sonderfall. Wird gerade eine Tabelle
[umgebaut](/guides/geo/#umbau-einer-tabelle), warten die übrigen in `Migrate`.

**Dedizierte Worker-Prozesse:** gleiches Binary, die Instanz bedient nur
Hintergrund-Arbeit:

```go
db, _ := orm.Open(orm.Yugabyte(dsn),
	orm.InstanceGeo("eu-central"),
	orm.MigrationRole(orm.MigrationWorker),
)
registerModels(db)
db.Migrate(ctx)
db.StartWorkers(ctx)
<-ctx.Done()                // kein HTTP-Server — nur Worker
```

## Verhalten im Fehlerfall

- **Worker-Ausfall:** Lease läuft ab, andere Instanz derselben Region übernimmt
  am Checkpoint.
- **`Append`/CRUD während Migration:** jederzeit erlaubt (Online-Migration);
  Dual-Write übernimmt die Engine.
- **Defektes Aggregat** (Fehler oder Panik in `Apply`/Upcaster, oder länger als
  10 s): Die übrigen laufen weiter. Die Projektion überspringt es, meldet es im
  Log und holt es nach.
- **Netzsplit zur DB:** Operationen liefern Fehler des Pools; Worker pausieren
  und nehmen nach Reconnect am Checkpoint wieder auf.
