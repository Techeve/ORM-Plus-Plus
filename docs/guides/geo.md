---
title: Geo-Partitionierung
description: Topologie, Geo-Modi, Replikate, lokal-bevorzugtes Lesen.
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
  ein abgebrochener Lauf setzt fort.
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
nicht. Bestehende Installationen mit unpartitionierten
Tabellen überführt `Migrate` selbsttätig (wiederaufnehmbar; den ersten
`Migrate` nach dem Upgrade in eine ruhige Phase legen). Verletzen doppelte Werte
dabei eine Eindeutigkeit, bricht `Migrate` ab und nennt Tabelle und Spalten; die
Alt-Tabelle bleibt stehen, nach dem Bereinigen setzt der nächste Lauf fort.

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
  der Lösch-Transaktion.
- **Unique-Constraints**: Eindeutigkeit gilt je Region. In der Heimatregion
  meldet ORM++ einen doppelten Wert mit `orm.ErrUniqueConflict`, derselbe Wert
  in einer anderen Region bleibt unbemerkt. Eine Prüfung über alle Regionen
  würde beim Ausfall einer Region jedes Schreiben aufhalten.
  - Ohne Heimatregion (Liste oben) prüfen `Insert`, `InsertMany`, `Update` und
    `Upsert` alle Regionen. Zwei zeitgleiche Schreibzugriffe in verschiedenen
    Regionen können sich dabei verpassen.
  - `UpdateSet` und `Append` prüfen immer nur die Region der Zeile.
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

## Umstellung eines partitionierten Modells auf GeoGlobal

Wechselt ein bisher geo-partitioniertes CRUD-Modell auf `orm.GeoGlobal()`,
baut `Migrate` die Tabelle um: Indizes und Tabelle werden beiseite benannt
(`<tabelle>_vorglobal`), die Tabelle entsteht unpartitioniert in der
Standardplatzierung, die Zeilen werden kopiert (mit ihrem Geo-Etikett), und die
Alt-Tabelle fällt weg. Die Fremdschlüssel der Kindtabellen auf das nun
unpartitionierte Ziel legt `Migrate` an, wo der Bestand sie erfüllt; sonst steht
eine Warnung im Log, und ORM++ setzt die Löschregel selbst durch. Der Umbau ist
wiederaufnehmbar; er läuft beim nächsten `Migrate` an der Marke weiter.

Die Zeilen werden in Stapeln zu 5000 kopiert (nach Schlüsselbereich, jeder
Stapel ein eigener kurzer Befehl). Ein `statement_timeout` in der DSN reißt die
Umstellung deshalb auch bei Millionen Zeilen nicht ab, und ein Abbruch mitten
im Kopieren verliert nichts: die Alt-Tabelle bleibt, der nächste `Migrate`
überspringt bereits Kopiertes und macht weiter. Gemessen: 1,5 Mio. Zeilen
unter `statement_timeout=8000` in rund zwei Minuten (PostgreSQL 16). Schreiben
auf das Modell während der Umstellung ist nicht vorgesehen — Instanzen vorher
stoppen oder das Modell in einem Wartungsfenster umstellen. Regionen, die nicht
mehr deklariert sind, stören nicht: die Zeilen behalten ihr Geo-Etikett.

Eindeutigkeit gilt danach über alle Regionen. Stehen in der Alt-Tabelle
Dubletten über Regionen hinweg (etwa nach einem Wettlauf zweier Knoten),
bricht `Migrate` mit dem Namen der verletzten Eindeutigkeit ab. Dubletten in
`<tabelle>_vorglobal` bereinigen (je Wert eine Zeile behalten), `Migrate`
erneut starten.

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
- Auf partitionierten Backends wandern die Zeilen dabei **physisch** in die
  Partition der Zielregion.
- Umgezogene Events, auch archivierte, bekommen neue `seq`-Werte am Ende der
  Zielregion (die Geo-Sequenz ist pro Region monoton). Projektionen dort wenden
  sie als Nachzügler erneut an — at-least-once, idempotent.
- `MoveTenant` läuft stapelweise und ist idempotent: nach einem Abbruch setzt
  ein erneuter Aufruf ihn fort. Ein Stapel nimmt ganze Aggregate samt Archiv und
  Snapshots mit.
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
| `orm.GeoFlexible(opts...)` | **Pro Datensatz** wählbar: Heimatregion + lesende Replikate. |

## Geo im Context & Replikate

```go
ctx = orm.WithGeo(ctx, "eu-central", orm.ReplicateTo("us-east", "ap-south"))
err := groups.Insert(ctx, g)   // Heimat EU, lesende Kopien US + AP

// Später umziehen / Replikate ändern:
err = groups.SetGeo(ctx, g.ID, "us-east", orm.ReplicateTo("eu-central"))
```

`WithGeo` bestimmt das **Daten-Geo** (wohin ein Datensatz gehört) — unabhängig
vom Instanz-Geo. Eine EU-Instanz darf einen US-Datensatz schreiben; er landet
korrekt in der US-Partition (mit Latenz). Lesen ist **lokal-bevorzugt**:
existiert in der Region der lesenden Instanz eine Kopie, kommt sie von dort;
sonst antwortet die Heimatregion.

Nennt `WithGeo` eine Region, die nicht zur Topologie gehört, liefern Lese- wie
Schreibzugriffe `ErrRegionNotActive`, auch bei `SingleTenant`, `TenantFree` und
`GeoGlobal`; `Watch` schließt den Kanal. Ohne Topologie gibt es nur `local`:
`Insert`, `InsertMany`, `Upsert`, `Append` und `Import` lehnen eine andere Region
ab, alle übrigen Zugriffe beachten `WithGeo` nicht.

**Geo-Pinning (ES):** Das Daten-Geo klebt ab dem ersten Event am Aggregat.
`WithGeo` bestimmt die Heimatregion bei der Entstehung; Folge-Appends schreiben
immer in die Heimat-Partition.

## Beispiel: Konfigurationsdaten mit lokal-bevorzugtem Lesen

Ein Model, das häufig gelesen, aber selten geschrieben wird — etwa
Mandanten-Einstellungen — profitiert von `GeoFlexible`: jede Region bekommt
eine lesende Kopie, Schreibzugriffe laufen zur Heimatregion durch:

```go
type TenantSettings struct {
	ID    orm.ID `orm:"pk"`
	Key   string `orm:"unique"`
	Value string
}

orm.Register[TenantSettings](db, orm.CRUD(),
	orm.GeoFlexible(orm.WriteForwarding()), // Schreiben auf Replikat -> zur Heimat weitergeleitet
)

settings := orm.Repo[TenantSettings](db)

// Heimat EU, Replikate in US und AP direkt beim Anlegen:
ctx = orm.WithGeo(ctx, "eu-central", orm.ReplicateTo("us-east", "ap-south"))
_ = settings.Insert(ctx, &TenantSettings{Key: "theme", Value: "dark"})

// Eine Instanz in us-east liest anschließend lokal, ohne Cross-Region-Latenz —
// ganz ohne dass App-Code das explizit anfordert.
```

Ohne `orm.WriteForwarding()` würde derselbe Schreibversuch auf einer
us-east-Instanz mit einem Fehler abgelehnt (`orm.WriteHomeOnly()`, der
Default) — Replikate sind dann strikt lesend.
