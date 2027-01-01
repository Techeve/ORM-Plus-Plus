---
title: Geo-Partitionierung
description: Topologie, Geo-Modi und Heimatregion je Datensatz.
sidebar:
  order: 8
---

Die Topologie beschreibt, **welche Regionen der Cluster hat**. Sie ist
Cluster-Zustand, keine Instanz-Konfiguration: jede Instanz deklariert dieselbe
Topologie (gleiches Binary).

```go
orm.Topology(db,
	orm.Region("eu-central",   orm.Placement("ts_eu_central")),
	orm.Region("eu-southwest", orm.Placement("ts_eu_southwest")),
	orm.Region("na",           orm.Placement("ts_na")),
)
```

**Regeln:**

- Keine `Topology`-Deklaration ⇒ implizite Region `local`. Der einfachste Fall
  braucht null Geo-Code.
- **Region hinzufügen** = zusätzliche `orm.Region(...)`-Zeile + Rollout.
  Additiv, kein Sondermodus. `Migrate` gleicht die Partitionen bei **jedem**
  Lauf gegen die Topologie ab, auch ohne neue Schema-Version. Zeilen der neuen
  Region aus der DEFAULT-Partition ziehen mit um, auch nebenher geschriebene;
  ein abgebrochener Lauf setzt fort. Während dieser Übernahme wartet das
  Schreiben, auf YugabyteDB fehlen die Zeilen der Region so lange beim Lesen.
  Ein sehr großes Aggregat zieht in einer Transaktion um. Eine Instanz mit
  älterer `SchemaVersion` legt keine neuen Regionen an.
- **Region entfernen** = aus der Deklaration nehmen, ausrollen, dann
  `db.RemoveRegion(ctx, name)`. Der Name muss registriert sein, sonst
  `ErrRegionNotActive`. Hält die Region noch Daten, schlägt der Aufruf mit
  `ErrRegionHasData` fehl und nennt die Tabellen.
- Auf SQLite/Single-Region-Postgres kollabieren alle Regionen auf eine — die
  Deklaration bleibt gültig (Grundprinzip Verhaltensgleichheit).

## Geo-Partitionierung ist Kernfähigkeit

Sobald eine Topologie deklariert ist, partitioniert ORM++ auf PG/YB
**sämtliche** Tabellen eines Nicht-GeoGlobal-Models nach `geo` — CRUD-Tabellen,
ES-Read-Models, Event-Logs, Archive und Snapshots. Die API ändert sich dadurch
nicht. Bestehende Installationen mit unpartitionierten Tabellen überführt
`Migrate` selbsttätig. Den ersten `Migrate` nach dem Upgrade in eine ruhige
Phase legen, denn die Tabellen werden [umgebaut](#umbau-einer-tabelle).

### Zugriffe bleiben in der Heimatregion

In einem Kontext mit `orm.WithTenant` **und** `orm.WithGeo` fasst jeder Zugriff
auf ein tenant-gebundenes Model nur die Zeilen dieser Heimatregion an: `Get`,
`GetForUpdate`, `Update`, `Upsert`, `Delete`, Query-Builder (`All`, `First`,
`Count`, `Exists`, `Iter`, `UpdateSet`, `Delete`), Referenz-, restrict- und
Unique-Prüfungen sowie bei Event-Sourcing `Load`, `Refresh`, `AtVersion`,
`History`, `Stream`/`Watch` und `Append`. Die Abfrage trägt `geo = '<Heimat>'`;
Postgres/YugabyteDB lesen dann nur diese Partition. Fällt eine fremde Region
aus, antworten die Abfragen des Tenants unverändert schnell — ohne die
Beschneidung liefe jede Abfrage ohne Regionsfilter in den Timeout. Auch eine
Sperre auf der Partition einer fremden Region, etwa bei Wartungsarbeiten, hält
sie nicht auf.

Folge: **die Zeilen eines Tenants gehören in die Heimatregion des Kontexts.**
Liegt ein Datensatz woanders (per `SetGeo` oder weil er unter einem anderen
`WithGeo` geschrieben wurde), sieht ihn ein Kontext mit anderer Heimat nicht
mehr. Ein `Upsert` aus diesem Kontext legt ihn dort ein zweites Mal an (SQLite:
`ErrUniqueConflict`). `MoveTenant` bleibt der Weg, einen Mandanten samt aller
Zeilen umzuziehen; danach muss der Kontext die neue Heimat tragen.

Nicht beschnitten wird:

- Kontexte ohne `WithGeo` und Topologien ohne Regionen,
- `orm.SingleTenant` und `TenantFree`-Modelle (deren Zeilen können in jeder
  Region liegen),
- `GeoFlexible`-Modelle (die Heimat steht je Datensatz fest, der Kontext kennt
  sie nicht; Replikate sind noch reine Metadaten),
- `GeoGlobal`-Modelle (nicht partitioniert),
- Export, Import, `MoveTenant`, `SetGeo` und `RebuildProjection`: sie lesen
  bewusst über alle Partitionen. Die Worker lesen dagegen je Region nur deren
  Partition.

Die Regel hängt an der Topologie, nicht am Backend: SQLite beschneidet
genauso (Verhaltensgleichheit).

Zwei Dinge übernimmt dabei die Engine, weil sie auf partitionierten Tabellen
kein natives Pendant haben:

- **Referenzen auf partitionierte Ziele**: Existenz- und Tenant-Prüfung beim
  Schreiben, `restrict` vor dem Löschen, `setnull`/`cascade` als Emulation in
  der Lösch-Transaktion. Hat die Datenbank noch einen Fremdschlüssel, obwohl
  ORM++ die Regel durchsetzt, weil `ondelete` nachträglich geändert wurde,
  prüft `restrict` alle Regionen.
- **Unique-Constraints**: Eindeutigkeit gilt je Region. In der Heimatregion
  meldet ORM++ einen doppelten Wert mit `orm.ErrUniqueConflict`, derselbe Wert
  in einer anderen Region bleibt unbemerkt. Eine Prüfung über alle Regionen
  würde beim Ausfall einer Region jedes Schreiben aufhalten.
  - Ohne Heimatregion (Liste oben) prüfen `Insert`, `InsertMany`, `Update` und
    `Upsert` alle Regionen. `Insert`, `Update` und `Upsert` sperren die Werte
    dabei bis zum Ende der Transaktion, sodass sich zeitgleiche Schreibzugriffe
    nicht verpassen. Keine Sperre nehmen `InsertMany`, `Import` und YugabyteDB
    bis 2024.2, das keine Advisory-Sperren kennt.
  - `UpdateSet` und `Append` prüfen nur die Region der Zeile.
- **Primärschlüssel:** Ohne Heimatregion prüfen `Insert`, `InsertMany` und
  `Upsert` eine selbst vorgegebene ID über alle Regionen und Tenants
  (`ErrUniqueConflict`). Zwei gleichzeitige Einfügungen derselben ID in
  verschiedenen Regionen können sich verpassen; im Heimat-Kontext ist eine ID nur
  je Region eindeutig. Liegt eine ID in mehreren Regionen, meldet `Get`
  `ErrIntegrity`, und `Update`/`Delete` ohne Heimatregion treffen beide Zeilen.
  - Muss ein Wert über alle Regionen eindeutig sein, etwa ein Anmeldename,
    gehört er in ein `GeoGlobal`-Modell.
  - SQLite hält alle Regionen in einer Tabelle und lehnt den doppelten Wert
    deshalb immer ab. Verlass dich in Tests auf SQLite nicht darauf.

## Placement: aus dem Etikett wird physische Residenz

Ohne `Placement` ist die Region ein Spaltenwert — die Zeilen liegen dort, wo
die Datenbank sie hinlegt. `orm.Placement("ts_eu_central")` benennt einen
**vorhandenen** Tablespace, an den ORM++ die Partitionen der Region bindet.

ORM++ legt keine Tablespaces an: Replikatzahl und Placement-Blöcke sind eine
Betriebsentscheidung. Existiert der benannte Tablespace nicht, bricht `Migrate`
mit `ErrPlacementNotFound` ab, bevor irgendeine DDL läuft.

```sql
-- Betriebsaufgabe, einmal je Region (YugabyteDB):
CREATE TABLESPACE ts_eu_central WITH (replica_placement='{
  "num_replicas": 3,
  "placement_blocks": [
    {"cloud":"cloud1","region":"eu-central","zone":"eu-central-1a","min_num_replicas":3}
  ]}');
```

Liegen wie hier alle Kopien einer Region in einer Zone, gehört
[`--durable_wal_write=true`](/guides/performance/#yugabytedb) dazu. Sonst kann ein
Stromausfall dort bestätigte Änderungen kosten.

Nachgemessen auf einem Drei-Knoten-Cluster mit je einem Knoten pro Region —
`yb_local_tablets` je Knoten, gezählt für die Partitionen einer CRUD-Tabelle
(für Event-Logs, Archive und Snapshots gilt dasselbe Muster):

| Partition | eu-central | eu-southwest | na |
|---|---|---|---|
| `geo_firma_geo_eu-central` | 1 | 0 | 0 |
| `geo_firma_geo_eu-southwest` | 0 | 1 | 0 |
| `geo_firma_geo_na` | 0 | 0 | 1 |
| `geo_firma_geo_default` (ungebunden) | 3 | 0 | 0 |

:::caution[ALTER TABLE … SET TABLESPACE bindet nicht um]
Die Bindung entsteht ausschließlich beim `CREATE TABLE` der Partition.
YugabyteDB nimmt `ALTER TABLE … SET TABLESPACE` zwar an, meldet
„data movement successfully initiated“ und schreibt den Katalog um — ohne
`ysql_beta_feature_tablespace_alteration` bewegen sich die Tablets aber nicht.
Der Katalog behauptete dann eine Platzierung, die es nicht gibt. ORM++
verwendet das deshalb nicht: liegt eine bestehende Partition nicht im
deklarierten Tablespace, meldet `Migrate` `ErrPlacementMismatch`, statt eine
Umbindung vorzutäuschen.
:::

## Umbau einer Tabelle

Muss `Migrate` eine Tabelle neu aufbauen, etwa um sie zu partitionieren oder auf
`GeoGlobal` umzustellen, baut ORM++ sie unter vorläufigem Namen
(`<tabelle>_ormppneu`), füllt sie und tauscht erst am Schluss. Unter dem echten
Namen steht immer der vollständige Stand. Die abgelöste Tabelle
(`<tabelle>_ormppweg`) wird danach gelöscht.

- **Schreiben wartet** auf PostgreSQL, bis der Umbau fertig ist. Lesen läuft
  weiter. Scheitert der erste Tausch an laufenden Lesezugriffen, wartet beim
  nächsten Versuch auch das Lesen.
- **YugabyteDB** weist Schreibzugriffe während des Umbaus mit SQLSTATE `40001`
  ab. ORM++ wiederholt sie wie andere Schreibkonflikte; dauert es länger, erhält
  der Aufrufer den Datenbankfehler. Zwischen den beiden Umbenennungen fehlt die
  Tabelle für einen Augenblick (`relation does not exist`). Fällt die bauende
  Instanz aus, endet die Schreibsperre nach 30 s.
- **Abbruch:** Der alte Stand bleibt in Betrieb, der nächste `Migrate` baut neu.
- **Dubletten:** Verletzen Zeilen eine Eindeutigkeit, bricht `Migrate` ab und
  nennt Tabelle und Spalten. In der Tabelle selbst bereinigen (je Wert eine Zeile
  behalten) und `Migrate` erneut starten.
- **Sperren:** Auf eine Sperre für die Schemaänderung wartet ORM++ in kurzen
  Anläufen, höchstens fünf Minuten, und warnt nach einer Minute.
- **Export:** Wird während eines Exports eine Tabelle umgebaut, endet er mit
  `ErrMigrationPending`; danach erneut exportieren. Ein laufender Export hält das
  Aufräumen auf. Nach fünf Minuten scheitert `Migrate`, der nächste Start setzt
  fort.
- **Weitere Instanzen** warten in `Migrate`, bis der Umbau fertig ist, und
  übernehmen, wenn die bauende Instanz ausfällt. Eine Instanz mit älterer
  `SchemaVersion` ändert am Aufbau nichts.

## Umstellung eines partitionierten Modells auf GeoGlobal

Wechselt ein bisher geo-partitioniertes CRUD-Modell auf `orm.GeoGlobal()`, baut
`Migrate` die Tabelle [um](#umbau-einer-tabelle): Sie entsteht unpartitioniert in
der Standardplatzierung, die Zeilen behalten ihr Geo-Etikett. Die Fremdschlüssel
der Kindtabellen auf das nun unpartitionierte Ziel legt `Migrate` an, wo der
Bestand sie erfüllt; sonst steht eine Warnung im Log, und ORM++ setzt die
Löschregel selbst durch.

Die Zeilen werden in Stapeln zu 5000 kopiert (nach Schlüsselbereich, jeder
Stapel ein eigener kurzer Befehl). Ein `statement_timeout` in der DSN reißt die
Umstellung deshalb auch bei Millionen Zeilen nicht ab. Regionen, die nicht mehr
deklariert sind, stören nicht.

Eindeutigkeit gilt danach über alle Regionen. Dubletten über Regionen hinweg vor
der Umstellung bereinigen, sonst bricht `Migrate` ab.

**Event-sourced Modelle** baut ORM++ nicht um: `Migrate` meldet mit Tabellennamen
und Vorgehen, dass Read-Model, Archiv und Snapshots von Hand als normale
Tabellen neu angelegt werden müssen (`CREATE TABLE`, `INSERT … SELECT`,
`DROP TABLE`, `RENAME`), oder dass das Modell ohne `GeoGlobal` bleiben soll.

## Umzug in eine andere Region

```go
// Eine Organisation zieht nach Nordamerika — alle Modelle auf einmal:
err := db.MoveTenant(ctx, tenant, "na")

// Oder gezielt ein Datensatz bzw. ein ganzes Aggregat:
err = orm.Repo[Zone](db).SetGeo(ctx, zoneID, "na")
```

- `SetGeo` gilt für alle Geo-Modi außer `GeoGlobal`. Replikat-Optionen bleiben
  `GeoFlexible` vorbehalten.
- Auf event-sourced Modellen zieht `SetGeo` das ganze Aggregat um — Event-Log,
  Archiv und Read-Model gemeinsam, sonst risse das Geo-Pinning.
- Die Replikat-Liste (`geo_replicas`) eines `GeoFlexible`-Datensatzes oder
  -Aggregats tragen `Export` und `Import` nicht mit.
- Auf partitionierten Backends wandern die Zeilen dabei **physisch** in die
  Partition der Zielregion.
- Umgezogene Events, auch archivierte, bekommen neue `seq`-Werte am Ende der
  Zielregion (die Geo-Sequenz ist pro Region monoton). Projektionen dort wenden
  sie als Nachzügler erneut an — at-least-once, idempotent.
- Vor der ersten Änderung prüft `MoveTenant`, dass in der Zielregion keine ID
  des Mandanten einem anderen Mandanten gehört (`ErrUniqueConflict`).
- `MoveTenant` läuft stapelweise und ist idempotent: nach einem Abbruch setzt
  ein erneuter Aufruf ihn fort. Ein Stapel nimmt ganze Aggregate samt Archiv und
  Snapshots mit, höchstens 500 Events; ein größeres Aggregat zieht allein um.
  Gesperrt wird je Stapel.
- Was während des Umzugs mit der alten Heimat entsteht, holt `MoveTenant` in
  weiteren Durchgängen nach, höchstens fünf. Liegt dann noch etwas außerhalb der
  Zielregion, liefert es `ErrRegionHasData`.
- Solange für den Tenant ein Import, `Purge` oder anderer Umzug läuft, liefert
  `MoveTenant` `ErrTenantBusy`.
- Während eines offenen `ReplaceModel` liefert `MoveTenant`
  `ErrMigrationPending`, auf Instanzen der neuen Version auch ein `SetGeo`, das
  etwas verlegen müsste — erst `FinalizeMigration`.
- Der Umzug läuft neben Workern und Appends. Den Heimat-Kontext (`WithGeo`)
  erst umstellen, wenn er zurück ist: Vorher findet ein Zugriff in der
  Zielregion noch nicht verlegte Daten nicht. Was nach der Rückkehr noch mit der
  alten Heimat geschrieben wird, bleibt dort liegen — Schreibzugriffe bis zum
  Umstellen anhalten oder `MoveTenant` danach erneut aufrufen.

## Geo-Modi je Modell

| Option | Bedeutung |
|---|---|
| `orm.GeoScoped()` | Jeder Datensatz liegt in genau einer Region (Normalfall). |
| `orm.GeoGlobal()` | Model ist in **allen** Regionen vorhanden (Stammdaten). Schreiben zahlt Cross-Region-Konsens. |
| `orm.GeoFlexible()` | **Pro Datensatz** wählbar: die Heimatregion; weitere Regionen lassen sich vermerken. |

## Geo im Context & Replikate

```go
ctx = orm.WithGeo(ctx, "eu-central", orm.ReplicateTo("us-east", "ap-south"))
err := groups.Insert(ctx, g)   // Heimat EU; US und AP sind nur vermerkt

// Später umziehen / die Angaben ändern:
err = groups.SetGeo(ctx, g.ID, "us-east", orm.ReplicateTo("eu-central"))
```

`WithGeo` bestimmt das **Daten-Geo** (wohin ein Datensatz gehört) — unabhängig
vom Instanz-Geo. Eine EU-Instanz darf einen US-Datensatz schreiben; er landet
korrekt in der US-Partition (mit Latenz).

**Replikate sind bisher nur Angaben am Datensatz:** ORM++ legt keine lesenden
Kopien an. Jede Instanz liest und schreibt direkt in der Heimatregion.
`orm.WriteForwarding()` und `orm.WriteHomeOnly()` sind veraltet und ohne Wirkung.

Nennt `WithGeo` eine Region, die nicht zur Topologie gehört, liefern Lese- wie
Schreibzugriffe `ErrRegionNotActive`, auch bei `SingleTenant`, `TenantFree` und
`GeoGlobal`; `Watch` schließt den Kanal. Ohne Topologie gibt es nur `local`:
`Insert`, `InsertMany`, `Upsert`, `Append` und `Import` lehnen eine andere Region
ab, alle übrigen Zugriffe beachten `WithGeo` nicht.

**Geo-Pinning (ES):** Das Daten-Geo klebt ab dem ersten Event am Aggregat.
`WithGeo` bestimmt die Heimatregion bei der Entstehung; Folge-Appends schreiben
immer in die Heimat-Partition.
