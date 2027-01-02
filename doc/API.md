# ORM++ — API-Referenz (Design)

Verbindliche Spezifikation der öffentlichen Go-API von ORM++. Dieses Dokument ist der Vertrag, gegen den implementiert wird; Abweichungen in der Implementierung sind Fehler oder müssen hier nachgezogen werden. Architektur-Hintergründe und physisches Schema: siehe [ROADMAP.md](ROADMAP.md).

**Status:** Vollständig implementiert (Phasen 1–5) — die gesamte hier spezifizierte API läuft verhaltensgleich auf SQLite, PostgreSQL und YugabyteDB (identische Testsuite, CI-Matrix). Import-Pfad:

```go
import orm "gitlab.techeve.de/techeve/orm-plus-plus"
```

---

## Inhalt

1. [Grundprinzip](#1-grundprinzip)
2. [Instanziierung & Verbindung](#2-instanziierung--verbindung)
3. [Topologie (Geo-Regionen)](#3-topologie-geo-regionen)
4. [Kontext: Tenant & Geo](#4-kontext-tenant--geo)
5. [Modelle deklarieren](#5-modelle-deklarieren)
6. [CRUD-Modelle: Schreiben, Lesen, Queries, Transaktionen](#6-crud-modelle)
7. [Event-Sourcing-Modelle](#7-event-sourcing-modelle)
8. [Schema-Versionen & Migration](#8-schema-versionen--migration)
9. [Worker & Clusterbetrieb](#9-worker--clusterbetrieb)
10. [Observability](#10-observability)
11. [Fehler](#11-fehler)

---

## 1. Grundprinzip

**Verhaltensgleichheit über allen Backends.** Für die konsumierende Anwendung ist irrelevant, welche Datenbank darunter liegt (SQLite, PostgreSQL, YugabyteDB). Jede Deklaration wird auf jedem Backend akzeptiert und semantisch erfüllt — nativ, wo die DB es kann; emuliert oder kollabiert, wo nicht. App-Code verzweigt **nie** nach dem Backend; dieselbe Anwendung läuft byte-identisch auf allen dreien.

Konsequenzen für die API:

- Es gibt keine Funktion, die das Backend preisgibt (kein `db.Kind()`). Einzige Ausnahme: Observability-APIs (Abschnitt 10) zeigen dem *Betreiber* die physische Wahrheit.
- Eine Topologie mit fünf Regionen auf SQLite ist gültig — SQLite hat implizit die eine Region `local`, alle deklarierten Regionen mappen darauf. Antworten der Verhaltens-API bleiben semantisch korrekt.
- Die Anwendung schreibt **kein SQL** und kennt keine Tabellen-, Treiber- oder Dialektdetails.

---

## 2. Instanziierung & Verbindung

### 2.1 Open

```go
func Open(driver Driver, opts ...OpenOption) (*DB, error)
```

Baut den Verbindungspool auf, validiert das Instanz-Geo gegen die Topologie, registriert die Instanz im Instanzregister (mit Heartbeat) und lädt das Typ-Wörterbuch. `Open` führt **keine** Schema-Änderungen aus — das macht `Migrate` (Abschnitt 8).

Auf PostgreSQL/YugabyteDB prüft `Open`, ob das Backend Advisory-Sperren kennt. Nur wenn es sie ablehnt, arbeitet ORM++ ohne sie. Kommt die Prüfung aus einem anderen Grund auch nach mehreren Versuchen nicht durch, schlägt `Open` fehl.

**Treiber:**

```go
orm.SQLite(path string)      // eingebettet; Demo/Desktop/Tests. WAL-Modus, eine Schreib-Connection.
orm.Postgres(dsn string)     // Server, On-Prem (pgx-Pool)
orm.Yugabyte(dsn string)     // verteilt; DSN sollte die regional nahen Endpunkte enthalten
```

**SQLite im Arbeitsspeicher:** `orm.SQLite(":memory:")` ist nur für Tests gedacht. Lesezugriffe außerhalb einer Transaktion sehen dort auch Daten einer noch offenen Transaktion, die sie womöglich zurückrollt. Eine Datenbankdatei hat diese Einschränkung nicht.

**SQLite-Datei:** Eine neue Datenbankdatei entsteht mit den Rechten `0600`, vorhandene bleiben, wie sie sind. Gelöschte Inhalte werden überschrieben (`secure_delete`).

**TLS (Postgres/YugabyteDB):** Sagt weder die DSN (`sslmode`) noch `PGSSLMODE` etwas über TLS und kann die Verbindung zu einem anderen Rechner unverschlüsselt zustande kommen, warnt `Open` im Log. Empfohlen ist `sslmode=verify-full`.

**Eigene Datenbank:** Am besten bekommt ORM++ eine eigene Datenbank. Teilt es sie mit anderen Rollen, sollten diese kein `EXECUTE` auf die Advisory-Sperren (`pg_advisory_*`, `pg_try_advisory_*`) haben: Eine fremde Sperre unter demselben Schlüssel hält ORM++ auf.

**Optionen:**

| Option | Bedeutung | Default |
|---|---|---|
| `orm.InstanceGeo(geo string)` | Region, in der dieser Prozess läuft. Bestimmt, welche Hintergrund-Arbeit (Projektions-/Migrations-Shards) die Instanz übernehmen darf. | `"local"` |
| `orm.MigrationRole(role)` | `orm.MigrationNone` \| `orm.MigrationWorker` — darf diese Instanz Backfill-Shards übernehmen? | `MigrationNone` |
| `orm.AppVersion(v string)` | Version der Anwendung, landet im Instanzregister (Betriebs-Sicht). | `""` |
| `orm.DefaultSnapshotEvery(n int)` | Globaler Snapshot-Default für alle ES-Modelle. | `100` |
| `orm.EventTypePrefix(p string)` | Präfix für CloudEvents-Typen, z. B. `"de.techeve.dns"`; gilt für alle Modelle (Abschnitt 7.1). | Modulpfad-basiert |
| `orm.Integrity(p KeyProvider)` | Eigener Schlüssel für `orm.Verified()`. | aus `Encryption` abgeleitet |

**Beispiel — kleinste sinnvolle App (SQLite, kein Geo, kein Tenant-Multibetrieb):**

```go
db, err := orm.Open(orm.SQLite("./app.db"))
if err != nil { ... }
defer db.Close()
```

**Beispiel — Cluster-Instanz (Yugabyte, Region US-Ost, darf migrieren):**

```go
db, err := orm.Open(orm.Yugabyte(dsnUSEast),
    orm.InstanceGeo("us-east"),
    orm.MigrationRole(orm.MigrationWorker),
    orm.AppVersion("1.4.2"),
)
```

### 2.2 Close

```go
func (db *DB) Close() error
```

Meldet die Instanz im Register ab (Leases werden freigegeben, Worker gestoppt) und schließt den Pool.

---

## 3. Topologie (Geo-Regionen)

Die Topologie beschreibt, **welche Regionen der Cluster hat**. Sie ist Cluster-Zustand (Tabelle `ormpp_geo_regions`), keine Instanz-Konfiguration: Jede Instanz deklariert dieselbe Topologie (gleiches Binary); wer beim `Migrate` die Bootstrap-Lease gewinnt, wendet Differenzen an. Es gibt keine besondere „erste Instanz".

```go
func Topology(db *DB, regions ...RegionDecl)
func Region(name string, opts ...RegionOption) RegionDecl

orm.Placement(tablespace string)   // PG/YB: Name eines VORHANDENEN Tablespace

func (db *DB) RemoveRegion(ctx context.Context, name string) error
```

**Beispiel:**

```go
orm.Topology(db,
    orm.Region("eu-central",   orm.Placement("ts_eu_central")),
    orm.Region("eu-southwest", orm.Placement("ts_eu_southwest")),
    orm.Region("na",           orm.Placement("ts_na")),
)
```

**Regeln:**

- Keine `Topology`-Deklaration ⇒ implizite Region `local`. Der einfachste Fall braucht null Geo-Code.
- **Region hinzufügen** = zusätzliche `orm.Region(...)`-Zeile + Rollout. Additiv, kein Sondermodus. `Migrate` gleicht die Partitionen bei **jedem** Lauf gegen die Topologie ab — auch wenn die Schema-Version gleich bleibt. Zeilen der neuen Region, die bis dahin in der DEFAULT-Partition lagen, ziehen dabei mit um, auch nebenher geschriebene. Ein abgebrochener Lauf setzt beim nächsten `Migrate` fort; stehen dabei doppelte Werte im Weg, nennt `Migrate` die Tabelle. Während der Übernahme wartet das Schreiben, auf YugabyteDB fehlen die Zeilen der Region so lange beim Lesen; ein sehr großes Aggregat zieht in einer Transaktion um. Eine Instanz mit älterer `SchemaVersion` legt keine neuen Regionen an.
- **Region entfernen** = aus der Deklaration nehmen, ausrollen, dann `db.RemoveRegion(ctx, name)`. Der Name muss registriert sein, sonst `ErrRegionNotActive`. Hält die Region noch Daten, schlägt der Aufruf mit `ErrRegionHasData` fehl und nennt die betroffenen Tabellen — umziehen ist Sache von `MoveTenant`/`SetGeo`. Ein bloßes Weglassen aus `Topology` entfernt nichts: alte Instanzen im Rollout dürfen die Region noch kennen.
- Auf SQLite/Single-Region-Postgres kollabieren alle Regionen auf eine — die Deklaration bleibt gültig (Grundprinzip).

**Geo-Partitionierung ist Kernfähigkeit — sie gilt für alle Tabellen:**

Sobald eine Topologie deklariert ist, sind auf PG/YB **sämtliche** Tabellen eines Nicht-GeoGlobal-Models nach `geo` LIST-partitioniert: CRUD-Tabellen, ES-Read-Models, Event-Logs, Archive und Snapshots. Der Primärschlüssel enthält physisch den Partitionsschlüssel (`(pk, geo)` bzw. `(aggregate_id, aggregate_seq, geo)`); die API ändert sich dadurch nicht. Im Heimat-Kontext (`WithTenant` ≠ `SingleTenant` plus `WithGeo`, tenant-gebundenes Model, nicht GeoFlexible/GeoGlobal) beschneiden alle Zugriffe auf `geo = <Heimat>`; ohne `WithGeo`, für `SingleTenant`, `TenantFree`, Export/Import/`MoveTenant` lesen sie über alle Regionen; die Worker lesen je Region nur deren Partition. Bestehende Installationen mit unpartitionierten Tabellen überführt `Migrate` selbsttätig; den Umbau in eine ruhige Phase legen. GeoGlobal-Modelle bleiben unpartitioniert: sie sind per Definition in allen Regionen.

**Umbau einer Tabelle:** Für die Partitionierung und für den Wechsel eines CRUD-Models auf `GeoGlobal` baut `Migrate` die Tabelle unter vorläufigem Namen (`<tabelle>_ormppneu`), füllt sie, vergleicht die Zeilenzahl und tauscht erst am Schluss. Unter dem echten Namen steht immer der vollständige Stand; die abgelöste Tabelle (`<tabelle>_ormppweg`) wird danach gelöscht.

- PostgreSQL: Schreiben wartet, Lesen läuft weiter. Scheitert der erste Tausch an Lesezugriffen, wartet beim nächsten Versuch auch das Lesen.
- YugabyteDB: Schreibzugriffe werden mit SQLSTATE `40001` abgewiesen und wie andere Schreibkonflikte wiederholt. Die Sperre endet 30 s, nachdem ihr Halter ausgefallen ist. Zwischen den zwei Umbenennungen fehlt die Tabelle für einen Augenblick. Einen dort abgebrochenen Tausch führt der nächste `Migrate` zu Ende.
- Bricht der Umbau ab, bleibt der alte Stand in Betrieb; der nächste Lauf baut neu. Verletzen Zeilen eine Eindeutigkeit, nennt `Migrate` Tabelle und Spalten; bereinigt wird in der Tabelle selbst.
- Sperren für die Schemaänderung erwartet ORM++ in kurzen Anläufen (PostgreSQL: `lock_timeout` 3 s, 1 s Pause), Warnung nach einer Minute, Abbruch nach fünf.
- Ein Export, während dessen umgebaut wird, endet mit `ErrMigrationPending`. Ein laufender Export hält das Aufräumen auf; nach 5 Minuten scheitert `Migrate`, der nächste Start setzt fort.
- Weitere Instanzen warten in `Migrate` und übernehmen, wenn der Umbauende ausfällt. Eine Instanz mit älterer `SchemaVersion` ändert am Aufbau nichts.

Weil ein Unique auf einer partitionierten Tabelle den Partitionsschlüssel enthalten muss, sind zwei Dinge nicht mehr nativ darstellbar und wandern in die Engine — **topologie-, nicht backend-gebunden**, damit SQLite sich gleich verhält (eine Ausnahme beim Unique, siehe unten):

- **FKs auf partitionierte Ziele** entfallen in der DDL. Die Engine prüft weiter: Referenzziel bei jedem Schreiben (`ErrInvalidReference`), restrict vor dem Löschen (`ErrReferenceInUse`), `ondelete=setnull/cascade` als Emulation in der Lösch-Transaktion (rekursiv, restrict-Schutz auf jeder Ebene). Hat die Datenbank noch einen Fremdschlüssel, obwohl die Engine die Regel durchsetzt, weil `ondelete` nachträglich geändert wurde, prüft restrict alle Regionen. FKs, die möglich bleiben (auf `ormpp_tenants`, auf GeoGlobal-Ziele), bleiben in der DDL. Wo sonst noch ein Fremdschlüssel fehlt, steht in Abschnitt 5.4.
- **Unique-Constraints** gelten je Region, der Index enthält das Geo. Im Heimat-Kontext prüfen auch `Insert`, `InsertMany`, `Update` und `Upsert` nur die Heimatregion; derselbe Wert in einer anderen Region bleibt unbemerkt. Eine Prüfung über alle Regionen würde beim Ausfall einer Region jedes Schreiben aufhalten. Außerhalb des Heimat-Kontexts prüfen diese vier Aufrufe alle Regionen. `Insert`, `Update` und `Upsert` sperren die Werte dabei bis zum Ende der Transaktion (Advisory-Sperren), sodass sich zeitgleiche Schreibzugriffe nicht verpassen. Keine Sperre nehmen `InsertMany`, `Import` und YugabyteDB bis 2024.2 ohne Advisory-Sperren. `UpdateSet` und `Append` prüfen nur die Region der Zeile. Muss ein Wert über alle Regionen eindeutig sein, gehört er in ein `GeoGlobal`-Model. **SQLite** hält alle Regionen in einer Tabelle und lehnt den doppelten Wert deshalb immer ab.

`Upsert` läuft auf Geo-Modellen zweistufig: UPDATE nach pk, sonst INSERT. Außerhalb des Heimat-Kontexts findet das UPDATE den Datensatz in jeder Region. Im Heimat-Kontext sucht es nur dort: Liegt der Datensatz nach einem `SetGeo` in einer anderen Region, legt `Upsert` ihn in der Heimatregion ein zweites Mal an (SQLite: `ErrUniqueConflict`). Nach einem Umzug deshalb mit der neuen Region im Context schreiben.

**Primärschlüssel über Regionen:** Außerhalb des Heimat-Kontexts prüfen `Insert`, `InsertMany` und `Upsert` eine selbst vorgegebene ID auf Geo-Modellen mit mehreren Regionen über alle Regionen und Tenants (`ErrUniqueConflict`); selbst erzeugte IDs brauchen das nicht. Zwei gleichzeitige Einfügungen derselben ID in verschiedenen Regionen können sich verpassen. Im Heimat-Kontext ist eine ID nur je Region eindeutig. Liegt eine ID schon in mehreren Regionen, meldet `Get` `ErrIntegrity`, und `Update`/`Delete` außerhalb der Heimat treffen beide Zeilen.

**Placement — physische Residenz:**

`orm.Placement("ts_eu_central")` benennt einen **vorhandenen** Tablespace. ORM++ legt keine Tablespaces an: Replikatzahl und Placement-Blöcke sind eine Betriebsentscheidung, keine ORM-Entscheidung. Existiert der Tablespace nicht, bricht `Migrate` mit `ErrPlacementNotFound` ab, bevor irgendeine DDL läuft.

```sql
-- Betriebsaufgabe, einmal je Region (YugabyteDB):
CREATE TABLESPACE ts_eu_central WITH (replica_placement='{
  "num_replicas": 3,
  "placement_blocks": [
    {"cloud":"cloud1","region":"eu-central","zone":"eu-central-1a","min_num_replicas":3}
  ]}');
```

Die Bindung passiert ausschließlich beim `CREATE TABLE` der Partition:

```sql
CREATE TABLE "zone_events_geo_eu-central" PARTITION OF "zone_events"
  FOR VALUES IN ('eu-central') TABLESPACE "ts_eu_central";
```

Auf YugabyteDB steht vor `TABLESPACE` noch `WITH (COLOCATION = false)`: In einer Datenbank mit Colocation bliebe der Tablespace sonst ohne Fehler wirkungslos.

`ALTER TABLE … SET TABLESPACE` ist **kein Ersatz** und wird von ORM++ nicht verwendet: YugabyteDB meldet „data movement successfully initiated“ und schreibt `reltablespace` um, bewegt die Tablets ohne `ysql_beta_feature_tablespace_alteration` aber nicht — der Katalog behauptete dann eine Platzierung, die es nicht gibt. Liegt eine bestehende Partition deshalb nicht im deklarierten Tablespace, meldet `Migrate` das mit `ErrPlacementMismatch`, statt eine Umbindung vorzutäuschen. Eine echte Neubindung heißt `DETACH` → Neuanlage mit Tablespace → Kopie → `ATTACH` und bleibt eine bewusste Betriebsaktion.

---

## 4. Kontext: Tenant & Geo

Tenant und Geo sind **Pflicht-Scope jeder Datenoperation** und hängen am `context.Context` — nie an Funktionssignaturen.

```go
func WithTenant(ctx context.Context, tenant uuid.UUID) context.Context
func WithGeo(ctx context.Context, home string, opts ...GeoOption) context.Context

orm.ReplicateTo(regions ...string)   // weitere Regionen am Datensatz vermerken (nur GeoFlexible)
orm.ReplicateAll()                   // alle Regionen vermerken, auch künftige
```

**Regeln:**

- Fehlender Tenant ⇒ `orm.ErrNoTenant` (fail-closed). Nichts läuft versehentlich tenant-los. Single-Tenant-Apps setzen einmal beim Start einen konstanten Tenant.
- Fehlendes Geo ⇒ Default-Region der Topologie (`local`, wenn keine Topologie deklariert ist); bei Mehr-Regionen-Topologie ohne Default ⇒ `orm.ErrNoGeo`.
- `WithGeo` bestimmt das **Daten-Geo** (wohin ein Datensatz gehört) — unabhängig vom Instanz-Geo. Eine EU-Instanz darf einen US-Datensatz schreiben; er landet korrekt in der US-Partition (mit Latenz).
- `WithGeo` mit einer Region, die nicht zur Topologie gehört ⇒ `orm.ErrRegionNotActive`, beim Lesen wie beim Schreiben, auch bei `SingleTenant`, `TenantFree` und `GeoGlobal`; `Watch` schließt dann den Kanal.
- Ohne Topologie gibt es nur `local`: `Insert`, `InsertMany`, `Upsert`, `Append` und `Import` lehnen eine andere Region mit demselben Fehler ab, alle übrigen Zugriffe beachten `WithGeo` nicht.

**Beispiel — typischer Request-Handler:**

```go
func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
    ctx := orm.WithTenant(r.Context(), tenantFromAuth(r))
    ctx = orm.WithGeo(ctx, regionFromUser(r))
    // ... alle ORM-Aufrufe mit diesem ctx
}
```

### 4.1 Tenant-Registry (eingebaut)

Tenants kommen nicht aus der App — ORM++ bringt sie als System-Model mit (`ormpp_tenants`, beim Bootstrap angelegt, `GeoGlobal`, damit jede Region lokal validieren kann):

```go
tenants := db.Tenants()

t, err := tenants.Create(ctx, orm.TenantInfo{Name: "ACME GmbH"})   // ID: UUIDv7
t, err  = tenants.Get(ctx, id)
list, err := tenants.List(ctx)
err     = tenants.Archive(ctx, id)   // kein Hard-Delete: blockiert neue Schreib-
                                     // vorgänge, Bestandsdaten bleiben lesbar
err     = tenants.Activate(ctx, id)  // hebt Archive auf, die Daten bleiben;
                                     // ErrImportIncomplete nach abgebrochenem Import

// DSGVO: vollständiger Datenauszug eines Tenants (JSON Lines, alle Modelle
// inkl. Events, Snapshots und Archiv):
err = tenants.Export(ctx, id, w)

// Recht auf Vergessenwerden: physisches Löschen ALLER Daten des Tenants über
// alle Tabellen, Events, Snapshots und Archive hinweg. Nur die Engine kennt
// alle Orte, auch die Alt-Tabellen und vorgemerkten Änderungen einer
// laufenden Migration. Zweistufig: Tenant muss archiviert sein (sonst
// ErrTenantNotArchived); Vorgang wird in ormpp_schema_history auditiert.
err = tenants.Purge(ctx, id)

// Sicherung zurückspielen: aus dem Export wird ein Backup. Ersetzen, nicht
// mischen — der Tenant muss leer oder archiviert sein (sonst
// ErrTenantNotEmpty); ein abgebrochener Import laesst ihn erkennbar
// unvollständig zurück (Status "importing", ErrImportIncomplete bei jedem
// Schreibzugriff), Wiederholen führt zum korrekten Endstand. Je Tenant läuft
// nur ein Import, Purge oder MoveTenant (sonst ErrTenantBusy).
err = tenants.Import(ctx, id, r)
err = tenants.Import(ctx, id, r, orm.AllowSchemaDrift())  // fremder Schemastand
err = tenants.Import(ctx, id, r, orm.AllowUnsigned())     // Auszug ohne prüfbare Unterschrift
```

`orm.SingleTenant` ist ein beim Bootstrap automatisch angelegter Tenant für Single-Tenant-Apps.

#### Sicherung & Wiederherstellung (`Import`)

`Export` ist die DSGVO-Auskunft; zusammen mit `Import` ist es eine Sicherung. Der Auszug enthält alle gespeicherten Felder im Klartext, auch verschlüsselte und solche mit `json:"-"` (unter `hidden`) — entsprechend schützen. Ereignisse zählt `sequence` je Auszug ab 1. Der Vertrag:

| Thema | Zusage |
|---|---|
| Semantik | **Ersetzen, nicht mischen.** Ziel muss `active` und leer sein (sonst `ErrTenantNotEmpty`) oder `archived` — dann ersetzt der Import den Bestand. Ein `Archive` während des Imports bleibt gültig. |
| Prüfung | **Vor der ersten Änderung** prüft der Import den ganzen Strom, auch für einen leeren Tenant: Unterschrift, Kopfzeile, bekannte Modelle, eindeutige IDs, Ereignisse je Aggregat beieinander und lückenlos, `Apply` und Upcaster, lesbare Snapshots, speicherbare Werte (Abschnitt 5.2), `enum`, `unique` und Verweise. Aggregat-, Zeilen- und Ereignis-IDs dürfen in keiner Region einem anderen Tenant gehören; die Ereignis-IDs prüft er vor dem Freigeben des Tenants noch einmal. Scheitert etwas, bleibt der Tenant, wie er war (`ErrInvalidExport`, `ErrInvalidValue`, `ErrUniqueConflict`, `ErrInvalidReference`). `required` erzwingt der Import nicht; nur ein leerer Pflichtverweis mit Fremdschlüssel ist `ErrRequiredField`. |
| Unterschrift | Mit `orm.Integrity` oder `orm.Encryption` unterschreibt `Export` den Auszug in der Schlusszeile. Einen veränderten Auszug lehnt `Import` immer ab (`ErrInvalidExport`). Einen ohne Unterschrift oder mit unbekanntem Schlüssel, etwa aus einer älteren Version oder einer Anlage mit anderem Schlüssel, nimmt er nur mit `orm.AllowUnsigned()`. Nach einem Schlüsselwechsel muss `Key(id)` den alten Schlüssel noch liefern. Eine Anlage ohne Schlüssel unterschreibt und prüft nicht. |
| Größe | Ein Satz (eine Zeile, ein Event oder ein Snapshot) darf höchstens 64 MiB groß sein, sonst `ErrInvalidExport`. |
| Zwischendatei | Für die Vorprüfung liest der Import den Strom zweimal. Ein `io.ReadSeeker` (Datei) wird zurückgespult, jeden anderen Strom legt der Import verschlüsselt in `os.TempDir()` ab und löscht ihn danach. |
| Gleichzeitigkeit | Je Tenant läuft ein Import, `Purge` oder `MoveTenant`, auch über Instanzen hinweg; der zweite Aufruf bekommt `ErrTenantBusy`. Von zwei gleichzeitigen Importen mit denselben IDs gelingt höchstens der zuerst fertige. Leben andere Instanzen, wartet der Import vor dem Schreiben rund 16,5 s, bis keine mehr den Tenant aus ihrem Cache für schreibbar hält. |
| Abbruch | Kein stiller Halb-Zustand: der Tenant steht während des Imports auf `importing`, jeder Schreibzugriff scheitert mit `ErrImportIncomplete`, ebenso `Export`. Hat der Import noch nichts verändert, bekommt der Tenant seinen alten Status zurück, sonst bleibt er stehen. Ein erneuter Import verwirft den Rest und läuft von vorn. Lehnt der Import den Strom ab, ohne etwas zu verändern, macht `Activate` einen vorher archivierten Tenant mit seinen alten Daten wieder schreibbar. |
| Abgeschnittener Strom | Der Export endet mit einer Schlusszeile (`{"type":"end"}`). Fehlt sie, lehnt der Import mit `ErrImportIncomplete` ab — ein halb geschriebener Sicherungspunkt sieht sonst aus wie ein ganzer. |
| Verschlüsselung | Der Export enthält `encrypted`-Felder im Klartext; der Import verschlüsselt sie mit dem **aktuellen** Schlüssel der Zieldatenbank neu. Damit ist ein Import nebenbei der Weg für einen Schlüsselwechsel. |
| Geo | Es gilt die Heimatregion des **Ziels**, nicht die des Exports — dieselbe Semantik wie `MoveTenant`. Bei mehreren Regionen ist `orm.WithGeo` Pflicht (`ErrNoGeo`). Ohne Topologie unverändert `local`. |
| Verweise | Gelten nur innerhalb des Tenants (`ErrInvalidReference`). Fehlt ein Ziel ganz, auf das kein Fremdschlüssel zeigt (etwa event-sourced, geo-partitioniert oder ein nachträglich ergänztes Referenzfeld; ORM++ liest das aus der Datenbank), übernimmt der Import den Verweis wie im Bestand und meldet ihn als Warnung im Log. |
| Read-Models | Read-Models und Snapshots werden **nicht** aus dem Strom übernommen: Die Read-Models entstehen aus den importierten Events, Snapshots legt der Worker an. |
| Reaktoren | `OnEvent`-Reaktoren bekommen die Events erst nach dem Ende des Imports; solange er läuft, wartet der Reaktor der Region. Reste eines abgebrochenen Imports überspringt er. |
| Weiterschreiben | Events landen am Ende der Geo-Sequenz der Zielregion. `Append` setzt nahtlos fort, `WaitFor` und Projektionen arbeiten wie auf gewachsenem Bestand. |
| Schemastand | Die Kopfzeile trägt `schema_version` und die Modell-Prüfsumme. Weicht eines davon ab oder fehlt es (Exporte vor v1.3.0 tragen beides nicht), lehnt der Import mit `ErrExportSchemaMismatch` ab. `orm.AllowSchemaDrift()` lässt es bewusst zu: Event-Payloads laufen dann durch die Upcaster-Kette, Zeilen werden über Feldnamen zugeordnet. Ältere Ereignisversionen nimmt der Import an, wenn eine vollständige Upcaster-Kette zur deklarierten Version führt, auch in einer neuen Datenbank; andere Typen ohne Deklaration ⇒ `ErrUnknownEventType`. |
| Speicher | Der Strom wird in Stapeln verarbeitet, nie ganz gelesen. |
| Audit | Eine Zeile in `ormpp_schema_history` (`tenant-import`), wie bei `Purge`. |

Der Import in einen **frisch angelegten** Tenant (Klonen, Staging) funktioniert genauso — die Zeilen bekommen die Tenant-ID des Ziels. Eine Einschränkung: Primärschlüssel sind pro Tabelle eindeutig, nicht pro Tenant. Ein Klon in **dieselbe** Datenbank scheitert daher an den IDs des Originals (`ErrUniqueConflict`, auch für Aggregat-IDs); Staging-Klone gehören in eine eigene Datenbank.


**Tenant-Regeln (nicht abschaltbar):**

1. **Insert-Verifikation:** Jeder Schreibzugriff (`Insert`, `Update`, `Upsert`, `Delete`, `UpdateSet`, `SetGeo`, `Append`) prüft die Context-Tenant-ID gegen das Register — unbekannt oder archiviert ⇒ `orm.ErrUnknownTenant`. Ausnahme: `OnEvent`-Handler und `BatchScript`s dürfen mit ihrem Context auch in archivierte Tenants schreiben, damit offene Events und Migrationen zu Ende laufen. Durchsetzung engine-seitig (In-Memory-Cache des Registers, Invalidierung über die Event-Kette) plus FK-Constraint, wo die DB das nativ kann; das Verhalten ist auf allen Backends identisch. Eine unbekannte ID merkt sich eine Instanz eine Sekunde lang; ein anderswo neu angelegter Tenant ist spätestens dann bekannt.
2. **Write-once:** `tenant_id` wird beim Insert gesetzt und ist danach unveränderlich. Die Engine nimmt das Feld in kein `UPDATE` auf; es existiert keine API, einen Datensatz einem anderen Tenant zuzuordnen (Mandanten-Fusion wäre eine explizite, auditierte Verwaltungsoperation, Stufe 2).
3. **Scope in jeder Operation — auch per ID:** Alle Queries, Updates und Deletes filtern automatisch auf den Context-Tenant; auch `Get`/`Update`/`Delete` per Primärschlüssel. Ein per ID angesprochener Datensatz eines fremden Tenants verhält sich exakt wie nicht existent (`ErrNotFound`). Nicht-ID-Filter ohne Tenant sind konstruktionsbedingt unmöglich (fail-closed Context).

---

## 5. Modelle deklarieren

### 5.1 Registrierung

```go
func Register[T any](db *DB, mode ModelMode, opts ...ModelOption)

orm.CRUD()            // klassische Persistenz
orm.EventSourced()    // Event-Sourcing (Struct muss orm.Aggregate einbetten)
```

Registrierung passiert beim Start, vor `Migrate`. Die Registry validiert das Struct (Tags, PK, Einbettung) und kompiliert den Mapping-Plan einmalig (keine Reflection im Hot Path). Was sie nicht einlösen kann, meldet `Migrate` als Fehler:

- ein eingebettetes Struct mit exportierten Feldern (außer `orm.Aggregate`): Die Felder direkt ins Model schreiben, als benanntes Feld mit `orm:"json"` führen oder mit `orm:"-"` ausnehmen.
- andere eingebettete Werte (benannte Skalare, `time.Time`, Interfaces) und nicht exportierte Felder mit `orm`-Tag: als benanntes, exportiertes Feld schreiben.
- ein Feld, das auf eine Spalte der Engine fällt (`geo`; `tenant_id` in tenant-gebundenen Modellen; `geo_replicas` bei `GeoFlexible`, auch auf EventSourced-Modellen) oder auf die Suchspalte `<spalte>_lookup` eines `lookup`-Felds.
- `orm.Unique`/`orm.Index` ohne Felder, mit unbekanntem Feld oder über ein `encrypted`-Feld ohne `lookup`.
- ein sehr langer Modellname, wenn zwei seiner Tabellen auf PostgreSQL nach dem Kürzen auf 63 Zeichen gleich hießen.
- Modelle, die dieselbe Tabelle beanspruchen, auch über Nebentabellen (`_events`, `_events_archive`, `_snapshots`) und Partitionen.
- ein Modellname, der vergeben ist: Anfang `ormpp_`, `pg_`, `sqlite_`, Ende `_ormppneu`, `_ormppweg`, `_vorgeo`, `_vorglobal`, oder der Name eines Index oder Primärschlüssels eines registrierten Models.
- ein Feld auf einer Systemspalte (`xmin`, `xmax`, `cmin`, `cmax`, `ctid`, `tableoid`, `ybctid`) und zwei Felder auf derselben Spalte, auch erst nach dem Kürzen auf 63 Byte.
- gleiche JSON-Namen in einem Struct hinter `orm:"json"` oder in einem Event-Payload. Im Model selbst trägt ORM++ solche Felder in Export, Import und Snapshot gesondert.

**Scope-Optionen:**

| Option | Bedeutung |
|---|---|
| `orm.TenantFree()` | Model ohne Tenant-Spalte und ohne Tenant-Filter — für **technische Tabellen ohne Nutzerdaten** (Konfiguration, Lookup-Werte, Job-Zustände). Operationen funktionieren auch mit Context ohne Tenant. Tenant-gebundene Modelle bleiben der Default; die Option ist die dokumentierte Ausnahme. |
| `orm.Verified()` | Prüfwert je Zeile: Änderungen an ORM++ vorbei fallen beim Lesen auf (Abschnitt 5.6). |

**Zusammengesetzte Indizes & Constraints** (Model-Optionen; Feldnamen sind Go-Feldnamen):

```go
orm.Register[Record](db, orm.CRUD(),
    orm.Unique("ProjectID", "Name"),       // Unique-Constraint über mehrere Spalten
    orm.Index("Status", "CreatedAt"),      // zusammengesetzter Sekundärindex, tenant_id steht vorn
)
```

Tenant- und Geo-Spalten werden automatisch in Unique-Constraints einbezogen (Eindeutigkeit gilt pro Tenant, mit Topologie je Region: Abschnitt 3). Hinweis für YugabyteDB: Sekundärindizes sind dort verteilte Indizes mit entsprechenden Schreibkosten — die Registry übernimmt die Deklaration unverändert, das Verhalten ist identisch; die Kostenabwägung dokumentiert das Betriebs-Kapitel.

**Geo-Modi** (Model-Option, Default `GeoScoped`):

| Option | Bedeutung |
|---|---|
| `orm.GeoScoped()` | Jeder Datensatz liegt in genau einer Region (Normalfall). |
| `orm.GeoGlobal()` | Model ist in **allen** Regionen vorhanden (Stammdaten: Tenants, Nutzer, Pläne). YB: eine unpartitionierte Tabelle, deren Replikation die Cluster-Konfiguration bestimmt. Schreiben zahlt Cross-Region-Konsens — für schreibintensive Modelle ungeeignet (Registry warnt). |
| `orm.GeoFlexible()` | **Pro Datensatz** wählbar: die Heimatregion. Mit `ReplicateTo`/`ReplicateAll` lassen sich weitere Regionen vermerken; das sind bisher nur Angaben am Datensatz, lesende Kopien gibt es nicht, und jede Instanz schreibt direkt in die Heimatregion. `orm.WriteForwarding()` und `orm.WriteHomeOnly()` sind veraltet und ohne Wirkung. |

**Snapshot-Optionen** (nur ES-Modelle, überschreiben den globalen Default):

```go
orm.SnapshotEvery(n int)             // alle n Events pro Aggregat
orm.SnapshotMaxAge(d time.Duration)  // ODER-Bedingung: spätestens nach d
orm.SnapshotKeepLast(n int)          // Aufbewahrung, Default 2
orm.SnapshotDisabled()               // reine Logs, werden nie gefaltet geladen
```

### 5.2 Struct-Tags (CRUD-Modelle und Read-Models)

```go
type ProviderAccount struct {
    ID        orm.ID    `orm:"pk"`
    Name      string    `orm:"index"`
    Email     string    `orm:"unique"`
    Labels    []string  `orm:"json"`
    Version   int64     `orm:"version"`      // optimistisches Locking
    CreatedAt time.Time `orm:"autocreate"`
    UpdatedAt time.Time `orm:"autoupdate"`
    Notes     string    `orm:"deprecated"`   // markiert, fällt bei Finalisierung
}
```

| Tag | Bedeutung |
|---|---|
| `pk` | Primärschlüssel (genau einer; `orm.ID` ist UUIDv7) |
| `index` | Sekundärindex; in tenant-gebundenen Models steht `tenant_id` vorn |
| `prefix` | Index für die Suche nach Wortanfang (`orm.Prefix`); nur `string`-Felder ohne `json` und `encrypted`. `OrderBy` auf dem Feld sortiert dann ohne Unterscheidung von A–Z und a–z, alle übrigen Zeichen nach ihren Bytes (`Ä` hinter `z`). `Gt`/`Lt` vergleichen weiter den Wert selbst: seitenweise mit `Limit`/`Offset` blättern, nicht ab dem letzten Namen |
| `unique` | Eindeutig pro Tenant: Index mit `tenant_id` vorn; mit Topologie je Region (Abschnitt 3) |
| `json` | Verschachtelte Werte als JSON(B)-Spalte (v1; Untertabellen in Stufe 2) |
| `version` | Spalte für optimistisches Locking bei `Update` |
| `autocreate`, `autoupdate` | Zeitstempel-Pflege durch die Engine |
| `ref=Model[,ondelete=…]` | Referenz auf ein anderes Model (Abschnitt 5.4). Die Verweisspalte bekommt einen eigenen Index ohne `tenant_id` (das Löschen des Ziels sucht nur nach ihr), außer ein Schlüssel beginnt schon mit ihr |
| `enum=a\|b\|c` | Wertemenge für String-Felder: CHECK-Constraint wo nativ, engine-seitig geprüft überall — ungültiger Wert ⇒ `orm.ErrInvalidValue`, auch ein leerer, wenn `""` nicht in der Menge steht und kein `default` greift |
| `default=…` | Default-Wert, wenn das Feld beim Anlegen den Zero-Value hat (String-, Zahl- und Bool-Felder; nicht kombinierbar mit `required`) |
| `encrypted` | Feld wird verschlüsselt gespeichert (Abschnitt 5.5) |
| `lookup` | Blind-Index zu einem `encrypted`-Feld: Gleichheits-Queries und `unique` trotz Verschlüsselung (Abschnitt 5.5) |
| `immutable` | Write-once: wird beim Insert gesetzt, danach unveränderlich — die Engine nimmt das Feld in kein `UPDATE` auf (gleiches Verhalten wie `tenant_id`) |
| `required` | Muss beim Insert explizit gesetzt sein: Zero-Value ⇒ `orm.ErrRequiredField`. Auch `Update`, `UpdateSet` und `Append` dürfen das Feld nicht leeren |
| `deprecated` | Feld ist zur Entfernung markiert (Expand/Contract, Abschnitt 8) |
| `-` | Feld wird nicht persistiert |

**NULL-Fähigkeit** ergibt sich aus dem Go-Typ, nicht aus einem Tag: Nicht-Pointer-Felder sind `NOT NULL` (der Go-Zero-Value ist der Default), Pointer-Felder (`*string`, `*time.Time`) erlauben `NULL`. Ergänzt eine neue Version so ein Feld, erhalten Bestandszeilen den `default`-Wert oder sonst den Zero-Value, genau wie ein Insert mit leerem Feld. `required` verschärft das für Nicht-Pointer-Felder: Auch der Zero-Value ist beim Insert unzulässig — der Wert *muss* bewusst gesetzt werden. Wird aus einem Pflichtfeld später ein Zeiger oder bekommt `enum` weitere Werte, lockert `Migrate` die vorhandene Spalte (Abschnitt 8.2).

**Speicherbare Werte:** Diese Werte lassen sich nicht speichern ⇒ `orm.ErrInvalidValue`:

- Zeiten mit einem Jahr außerhalb 0–9999 (UTC), `NaN`, `±Inf` und `uint64` über `math.MaxInt64` — beim Schreiben, in Query-Werten und in `default`.
- Text mit NUL-Byte oder ungültigem UTF-8, auch in JSON und Event-Payloads. Ältere SQLite-Bestände können solchen Text enthalten: Er bleibt bei `Update`, Umbau und `Import` stehen, solange er sich nicht ändert.
- JSON mit `\u0000` oder tiefer als 1000 Ebenen.
- Doppelte Schlüssel in neu geschriebenem JSON (etwa aus `any` oder eigenem `MarshalJSON`). Schon gespeicherte halten Import und Umbau nicht auf.

`-0.0` wird in Zahlenfeldern als `0.0` gespeichert, auf jedem Backend gleich.

Passt ein gespeicherter Wert nicht in den Zahlentyp des Feldes, endet das Lesen mit `orm.ErrInvalidValue`, auch beim Export.

**Größen:** Indexierter Text ist auf allen Backends auf 1500 Byte je Index begrenzt (`string`-, `[]byte`- und `json`-Felder in `index`, `unique`, `prefix` und zusammengesetzten Indizes; `encrypted` zählt nicht). JSON-Zahlen müssen in `float64` passen und dürfen ausgeschrieben höchstens 400 Stellen haben. Beides sonst `orm.ErrInvalidValue`. Ein vorhandener Wert über der Grenze darf bei `Update` und `Upsert` stehen bleiben, solange er sich nicht ändert.

`tenant_id` und die Geo-Spalten deklariert man **nicht** — sie sind implizit in jeder Tabelle vorhanden (außer bei `TenantFree`-Modellen) und werden ausschließlich über den Context gesteuert.

### 5.3 Vollständiges Deklarationsbeispiel

```go
// CRUD, tenant-scoped, eine Region pro Datensatz:
orm.Register[ProviderAccount](db, orm.CRUD())

// CRUD-Stammdaten, überall vorhanden:
orm.Register[Tenant](db, orm.CRUD(), orm.GeoGlobal())

// CRUD, Regionen pro Datensatz wählbar:
orm.Register[SyncGroup](db, orm.CRUD(),
    orm.GeoFlexible(),
)

// Event-sourced (Details Abschnitt 7):
orm.Register[DNSZone](db, orm.EventSourced(),
    orm.Events(
        orm.E[ZoneCreated]("zone.created"),
        orm.E[RecordAdded]("zone.record_added"),
        orm.E[ZoneDeleted]("zone.deleted"),
    ),
    orm.SnapshotEvery(200),
    orm.SnapshotKeepLast(2),
)
```

### 5.4 Referenzen zwischen Modellen

Beziehungen werden per `ref`-Tag deklariert und mit derselben Doppel-Durchsetzung abgesichert wie der Tenant: Engine-Prüfung auf allen Backends plus FK-Constraint, wo die DB das nativ kann — Verhalten überall identisch.

```go
type Document struct {
    ID        orm.ID `orm:"pk"`
    Title     string `orm:"required"`
    CreatedBy orm.ID `orm:"ref=User,immutable,required"`   // Ersteller: Pflicht, unveränderlich
    ProjectID orm.ID `orm:"ref=Project,ondelete=cascade"`  // Dokument stirbt mit dem Projekt
    ReviewerID *orm.ID `orm:"ref=User"`                    // optional (Pointer ⇒ NULL erlaubt)
}
```

**Regeln:**

1. **Insert/Update-Verifikation:** Der referenzierte Datensatz muss existieren — sonst `orm.ErrInvalidReference`. Geprüft im selben Schritt wie die Tenant-Verifikation.
2. **Tenant-Kopplung:** Referenzen dürfen nur auf Datensätze **desselben Tenants** zeigen (Ausnahme: das Ziel-Model ist `TenantFree` oder `GeoGlobal`-Stammdaten). Ein `TenantFree`-Model darf **nicht** auf ein tenant-gebundenes Model verweisen — das lehnt bereits die Registrierung ab, denn ohne Tenant-Scope wäre die Referenz nicht eindeutig prüfbar.
3. **Löschverhalten** (`ondelete`, Default `restrict`): `restrict` — Löschen des Ziels schlägt fehl, solange Verweise existieren (`orm.ErrReferenceInUse`); `cascade` — abhängige Datensätze werden mitgelöscht; `setnull` — Referenzfeld wird `NULL` (nur bei Pointer-Feldern zulässig, sonst Registrierungsfehler).
4. **Ziel-Typen:** Referenzen zeigen immer auf den Primärschlüssel. Ziel darf auch ein ES-Model sein — geprüft wird gegen dessen Read-Model. Ein Lösch-Ereignis (etwa `ZoneDeleted`) löst keine `ondelete`-Regel aus: Die Read-Model-Zeile bleibt, um Verweise auf das Aggregat kümmert sich die Anwendung.
5. **Geo:** Referenzen über Regionsgrenzen sind erlaubt (z. B. auf `GeoGlobal`-Stammdaten immer lokal prüfbar); bei `GeoScoped`-Zielen in fremden Regionen prüft die Engine remote — mit Latenz, aber korrekt (Grundprinzip Verhaltensgleichheit).
6. **Ohne Fremdschlüssel:** Keinen Fremdschlüssel haben Verweise auf ES-Models und auf geo-partitionierte Ziele, Referenzfelder in ES-Read-Models und Felder, die nachträglich zu einer bestehenden Tabelle kommen. ORM++ liest beim `Migrate`, was die Datenbank selbst durchsetzt, und übernimmt dort die Zielprüfung und `restrict`/`cascade`/`setnull` — ebenso, wenn sich die Löschregel nachträglich ändert. Zwei Grenzen: Steht in der Datenbank noch das strengere `RESTRICT`, bleibt es bei `ErrReferenceInUse`. Vorhandene verwaiste Verweise bleiben liegen.
7. **Fremdschlüssel und Umbau:** `Migrate` rüstet für neue Felder keine Fremdschlüssel nach. Baut es eine Tabelle um (neue Topologie, `GeoGlobal`), bekommt sie nur die wieder, die sie vorher hatte. Wechselt ein Ziel auf `GeoGlobal`, legt es die Schlüssel der Kindtabellen an, wo der Bestand sie erfüllt, sonst steht eine Warnung im Log.
8. **Referenzfelder in ES-Models:** `ondelete` ändert dort nur das Read-Model (`cascade` entfernt die Zeile, `setnull` leert das Feld), nicht das Event-Log. Ein späteres Ereignis oder ein Rebuild schreibt wieder, was im Log steht.

Kein Eager-Loading in v1 — Referenzen sind Integritätswerkzeug; geladen wird explizit (`orm.Repo[User](db).Get(ctx, doc.CreatedBy)`). Komfort-Loading (Joins/Preload) ist Stufe 2.

### 5.5 Feld-Verschlüsselung

Felder mit dem Tag `encrypted` werden von der Engine vor dem Schreiben verschlüsselt (AES-256-GCM) und beim Lesen transparent entschlüsselt — auf allen Backends identisch, die DB sieht nur Ciphertext (`BYTEA`/`BLOB`).

```go
type ProviderAccount struct {
    ID     orm.ID `orm:"pk"`
    Name   string `orm:"index"`
    APIKey string `orm:"encrypted,required"`
}

db, err := orm.Open(orm.Postgres(dsn),
    orm.Encryption(orm.StaticKey(keyFromKMS)),   // Pflicht, sobald ein Model `encrypted` nutzt
)
```

**Regeln:**

- `orm.Encryption(provider)` ist eine `Open`-Option; ohne sie schlägt `Migrate` bei Modellen mit `encrypted`-Feldern fehl. `orm.StaticKey([]byte)` (32 Bytes) ist der einfachste Provider; das `orm.KeyProvider`-Interface (aktueller Schlüssel + Lookup per Key-ID) ist von Tag 1 rotationsfähig — jeder Ciphertext trägt die ID des benutzten Schlüssels, Rotation erfolgt lazy beim nächsten Schreiben.
- `encrypted` gilt für `string`- und `[]byte`-Felder (auch Pointer) und ist nicht kombinierbar mit `pk`/`index`/`json`/`version`/`default`/`enum`/`ref`; `unique` geht nur zusammen mit `lookup` (unten).
- Verschlüsselte Felder sind **nicht indizierbar, nicht filterbar und nicht sortierbar** (`Where`/`OrderBy` auf ein `encrypted`-Feld ⇒ Query-Fehler) — die DB kann Ciphertext nicht sinnvoll vergleichen. `UpdateSet` verschlüsselt engine-seitig. Ausnahme: `lookup`-Felder erlauben Gleichheit (unten).
- **Leere Zellen:** Auch ein leerer Text wird verschlüsselt gespeichert. Ein leerer Blob entsteht nur, wenn eine `encrypted`-Pflichtspalte nachträglich dazukommt oder eine Instanz mit älterem Schema Zeilen anlegt; gelesen wird er wie `NULL` als Zero-Value (Pointer bleiben `nil`). `Migrate` füllt solche Zellen mit einem verschlüsselten Leerwert, bei Pointer-Feldern mit `NULL`. Mit `RequireBound` ist ein leerer Blob danach `ErrUnboundCiphertext`: ab dem ersten Start, der mindestens einen Tag nach dem Füllen liegt, wenn die Migration mit `FinalizeMigration` abgeschlossen ist und keine Instanz mit älterem Schema mehr im Register steht. `NULL` bleibt immer erlaubt; wer auch das erkennen will, nimmt `orm.Verified`.
- **An die Stelle gebunden:** Die Prüfsumme jedes Werts schließt Tabelle, Spalte, Tenant und Primärschlüssel ein. Kopiert jemand mit Schreibzugriff auf die Datenbank einen Wert in eine andere Zeile, schlägt das Entschlüsseln fehl. Nicht erkannt wird, wenn ein älterer Wert derselben Zelle zurückgespielt wird. `UpdateSet` auf ein verschlüsseltes Feld schreibt deshalb zeilenweise.
- **Bestand:** `Migrate` bindet ältere Werte nachträglich, einen Tag lang bei jedem Start erneut (rollendes Upgrade). Nicht entschlüsselbare Werte bleiben liegen und stehen im Log. Läuft noch eine Instanz, die gebundene Werte nicht lesen kann, wartet `Migrate` rund eine Minute und bricht dann ab — zuerst alle Instanzen auf eine Version bringen, die sie liest. Zurück geht es danach nur noch auf eine Version, die gebundene Werte liest.
- **Ungebundene Werte ablehnen:** Ist der Bestand einer Tabelle gebunden, nimmt ORM++ ungebundene Werte dort von selbst nicht mehr an (`ErrUnboundCiphertext`): frühestens einen Tag nach der Umstellung, wenn keine ältere Instanz mehr im Register steht und kein ungebundener Wert mehr da ist. Solange welche bleiben, warnt `Migrate`, und sie bleiben lesbar. Schreibt wieder eine ältere Instanz, oder fehlt der Stand der Umstellung (Rückspielen), gilt die Ablehnung nicht. Steht derselbe alte Ciphertext in mehreren Spalten oder bei mehreren Tenants, bleibt er ungebunden, und das Log bittet, den Wert über die Anwendung neu zu setzen. Wer in die Datenbank schreiben kann, kann diese selbsttätige Ablehnung aufheben.
- **`orm.RequireBound()`:** schaltet die Ablehnung fest ein: `orm.Encryption(keys, orm.RequireBound())`. Einschalten, sobald der Bestand umgestellt ist. Fehlt noch etwas, meldet `Migrate` `ErrUnboundCiphertext`. Nur damit werden auch leere Zellen abgelehnt (siehe oben); leere Zellen aus nachträglichen Spalten halten den Start nicht auf.
- **v1-Umfang:** `encrypted` wirkt auf CRUD-Modellen. Auf EventSourced-Modellen (Snapshots und Event-Payloads, auch in verschachtelten Typen; ebenso `lookup`) wird es aktuell bei `Migrate` abgelehnt und folgt in einer späteren Version. Abgelehnt wird es auch in einem `orm:"json"`-Feld, denn das steht im Klartext in der Datenbank: ein Geheimnis als eigenes Feld ins Model schreiben oder mit `json:"-"` ausschließen.

**Lookup-fähige Verschlüsselung (`encrypted,lookup`, seit v1.4.0):** Felder, die als Login- oder Suchschlüssel dienen (E-Mail, Benutzername), brauchen Gleichheit trotz Verschlüsselung. Mit dem Zusatz-Tag `lookup` pflegt die Engine neben der Ciphertext-Spalte eine deterministische Index-Spalte `<spalte>_lookup` — einen Blind-Index.

```go
type Identity struct {
    ID    orm.ID `orm:"pk"`
    Email string `orm:"encrypted,lookup,unique"`
}

ident, err := orm.Query[Identity](db, ctx).Where(orm.Eq("Email", eingabe)).First()
```

- **Mechanik:** Der Index ist HMAC-SHA-256 über Tabelle, Spalte, Tenant und den normalisierten Klartext. Gerechnet wird mit einem eigenen, zufälligen Indexschlüssel; er liegt in `ormpp_lookup_key`, verpackt mit dem Hauptschlüssel. Die DB sieht Ciphertext plus Index (33 Bytes), nie den Klartext. Bewusster Trade-off eines Blind-Index: *Gleichheits-Muster* sind der DB innerhalb einer Spalte eines Tenants sichtbar (gleiche Werte → gleicher Index), die Werte nicht.
- **Normalisierung:** `strings.ToLower` + `TrimSpace` — für gespeicherte Werte wie für Query-Parameter. Gleichheit gilt also case-insensitiv und ohne Randleerraum. `lookup` gibt es nur auf `string`-Feldern.
- **Abgleich beim Lesen:** Die Index-Spalte ist nicht an ihre Zeile gebunden. Findet eine Gleichheits-Suche eine Zeile, deren entschlüsselter Wert nicht zum gesuchten passt, liefern `First`/`All`/`Iter` einen Fehler, ebenso `UpdateSet` und `Delete`: Sie lesen die Treffer vorher gesperrt und gleichen sie in derselben Transaktion ab. `Count` und `Exists` lesen den Wert nicht und prüfen das nicht: Rechte nie allein auf sie stützen.
- **Queries:** `Eq`/`Ne`/`In` (und `IsNull`/`NotNull`) übersetzt die Engine transparent auf die Index-Spalte. `Like`, Ordnungsvergleiche (`Gt` …) und `OrderBy` bleiben ausgeschlossen — der Index kennt nur Gleichheit.
- **`unique`** wirkt auf der Index-Spalte (pro Tenant, wie jeder Unique): gleiche Klartexte in unterschiedlicher Schreibweise kollidieren. Auch Model-Uniques/-Indizes (`orm.Unique(...)`, `orm.Index(...)`), die ein `lookup`-Feld nennen, laufen über die Index-Spalte.
- **Leere Werte** liegen als `NULL` im Index (kollidieren nie); `Eq(feld, "")` findet sie über `IS NULL`. Ein Suchwert nur aus Leerraum trifft mit `Eq` nichts.
- **Rotation:** Ein Wechsel des Hauptschlüssels ändert den Index nicht: Suche und `unique` wirken weiter. ORM++ verpackt nur den Indexschlüssel neu, beim Start oder wenige Sekunden nach dem Wechsel im Betrieb. Bis dahin muss der `KeyProvider` den alten Hauptschlüssel noch liefern. Der Indexschlüssel selbst bleibt derselbe: Wer den alten Hauptschlüssel und eine alte Kopie der Datenbank hat, könnte auch neue Suchwerte durch Ausprobieren zuordnen, neuen Ciphertext aber nicht öffnen.
- **`ormpp_lookup_key` gehört in jede Sicherung.** Fehlt die Zeile oder lässt sie sich nicht öffnen, bricht `Migrate` ab, statt einen neuen Schlüssel zu erzeugen, zu dem kein Suchwert passt. `tenants.Export` enthält den Klartext, nie den Index; `tenants.Import` rechnet ihn für den Ziel-Tenant neu.
- **Umstellung älterer Datenbanken:** Frühere Versionen leiteten den Index aus dem Hauptschlüssel ab. `Migrate` stellt den Bestand um. Solange noch Instanzen einer älteren Version laufen, schreiben die neuen das alte Format und suchen in beiden; umgestellt wird beim ersten Start ohne sie. **Danach gibt es kein Zurück auf eine ältere Version:** Sie fände die neuen Werte nicht und ließe Doppelte zu. Läuft sie doch noch einmal, stellt der nächste Start der neuen Version ihre Zeilen um. In der Übergangszeit den Hauptschlüssel nicht wechseln; legen dann zwei Instanzen im selben Moment denselben `unique`-Wert an, kann er doppelt entstehen. Werte, die trotz `unique` doppelt vorhanden oder nicht lesbar sind, bleiben im alten Format und stehen im Log.
- **Nachrüsten:** Ein `lookup`-Tag auf einer Bestandstabelle ergänzt `Migrate` additiv (Spalte + Index, `IF NOT EXISTS`) und trägt die fehlenden Suchwerte nach, auch für Zeilen, die eine ältere Instanz ohne Suchfeld geschrieben hat.
- **Doppelte Werte vor dem Index:** Kommt eine `unique`-Regel über ein `lookup`-Feld neu auf den Bestand und wären Werte normalisiert gleich, bricht `Migrate` vor jeder Änderung ab und nennt Tabelle und Schlüssel.

### 5.6 Prüfwert je Zeile (`orm.Verified`)

```go
orm.Verified(opts ...VerifiedOption) ModelOption
orm.SealOnly() VerifiedOption        // Prüfwert schreiben, beim Lesen noch nicht verlangen
orm.Integrity(p KeyProvider) OpenOption  // eigener Schlüssel, sonst aus orm.Encryption abgeleitet

func (db *DB) SealExisting(ctx context.Context) (int64, error)
func (db *DB) VerifyIntegrity(ctx context.Context) ([]IntegrityFinding, error)

type IntegrityFinding struct {
    Model, Tenant, ID string
    Err               error
}
```

Jede Zeile des Models trägt in `row_mac` einen HMAC-SHA-256 über Tabelle, Tenant, Primärschlüssel und alle Felder. Eine Änderung an ORM++ vorbei führt beim Lesen zu `ErrIntegrity`.

- **Schlüssel:** `Integrity`, sonst aus dem Schlüssel von `Encryption` abgeleitet (HKDF-SHA-256). Fehlt beides, schlägt `Migrate` fehl. Mindestens 32 Bytes. Der Prüfwert trägt die Key-ID, alte Zeilen bleiben nach einer Rotation gültig, solange `Key(id)` den alten Schlüssel liefert. Ein Wechsel zwischen abgeleitetem und eigenem Schlüssel macht alle vorhandenen Prüfwerte ungültig.
- **Lesen:** `Get`, `First`, `All`, `Iter` und `Export` prüfen jede Zeile. `Count` und `Exists` prüfen nicht. Eine Kopie derselben Zeile in einer anderen Region (nur mit Topologie auf PostgreSQL/YugabyteDB möglich) melden `Get`, das Schreiben und `VerifyIntegrity`, nicht aber `First`, `All` und `Iter`.
- **Schreiben:** `Update`, `Upsert` und `UpdateSet` lesen die vorhandene Zeile und prüfen sie, bevor sie einen neuen Prüfwert schreiben. `Update` und `Upsert` lesen außerhalb einer `Tx` ungesperrt und schreiben nur, wenn dort noch der gelesene Prüfwert steht; sonst beginnen sie gesperrt von vorn. `UpdateSet` sperrt, prüft jede Zeile und schreibt in Stapeln. `Delete` prüft die gelöschte Zeile nicht, wohl aber Zeilen, deren Verweis es auf `NULL` setzt.
- **Neue und entfernte Felder:** Zeilen aus der Zeit davor bleiben gültig. Ein nachträglich ergänztes Feld gilt in ihnen nur mit dem Wert, den `Migrate` einträgt (`default`, sonst `NULL` oder leer). `FinalizeMigration` bringt danach die Prüfwerte aller gültigen Zeilen auf den aktuellen Feldsatz und Schlüssel; ungültige bleiben ungültig.
- **Werte:** In `json`-Feldern sind doppelte Schlüssel ein Fehler, ebenso eine Bruchzahl in einem Ganzzahl-Ziel (`1.0`). Gleichwertig bleiben `NULL` und leer bei unverschlüsseltem `*[]byte`, `null` bei Map, Slice und Interface sowie `5` und `5.0` in float- und `any`-Zielen.
- **Speicherform:** Es gilt nur, was ORM++ selbst schreibt, sonst meldet das Lesen `ErrIntegrity`: Text, IDs und Zeiten als Text, Zeiten in fester Breite; `[]byte`, Suchwerte und Chiffrat binär (Text in einer `encrypted`-Spalte nur als Klartext während ihrer Umstellung); ein leerer Zeiger auf ein `json`-Struct als `NULL`, nicht als `'null'`; in Suchspalten und verschlüsselten `*[]byte` kein leerer Blob.
- **Umstellung der Speicherform:** `Migrate` wandelt `'null'` in `NULL` um, der Prüfwert bleibt gültig. Die Regeln zur Zeitbreite, zu `NULL` statt `'null'` und zu leeren Zellen gelten erst, wenn die jeweilige Umstellung 24 Stunden ohne ältere Instanz gelaufen ist.
- **Nicht erkannt:** gelöschte Zeilen, ein zurückgespielter älterer Stand derselben Zeile, Änderungen an `geo`, Eingriffe mit Kenntnis des Schlüssels. Bedingungen (`Where`, `OrderBy`) wertet die Datenbank auf ungeprüften Werten aus: Eine Zeile kann dadurch in einem Ergebnis fehlen, aber nicht verändert darin stehen.
- **Einführung bei bestehender Tabelle:** `Verified(SealOnly())` mit höherer `SchemaVersion` → alle Instanzen aktualisieren, `FinalizeMigration` → `SealExisting` → `SealOnly` entfernen. Ohne `SealExisting` bricht `Migrate` vor der ersten Änderung ab.
- **`ReplaceModel`:** Ist die Alt-Tabelle versiegelt, prüft der Umbau jede Zeile beim Lesen, auch wenn das Ziel nur `SealOnly` trägt. Dafür braucht er `orm.Integrity` oder `orm.Encryption`, sonst `ErrIntegrity`.
- **`SealExisting`** versieht alle Zeilen ohne gültigen Prüfwert mit einem neuen und erklärt damit ihren Inhalt für echt. Nur für Modelle mit `SealOnly`, nur nach abgeschlossener Migration (sonst `ErrMigrationPending`), nie automatisch. Zeilen in einer Form, die ORM++ nicht schreibt, lassen sich nicht versiegeln: Alle anderen bekommen ihren Prüfwert, der Aufruf meldet `ErrIntegrity` mit der Anzahl und bis zu 20 Zeilen, und das Model gilt nicht als versiegelt. Hat ein Tenant einen Primärschlüssel doppelt, wird für dieses Model nichts versiegelt.
- **`VerifyIntegrity`** prüft alle `Verified`-Tabellen über alle Tenants und liefert jede betroffene Zeile.
- **`Import`** berechnet die Prüfwerte neu.
- **Umfang:** nur CRUD-Modelle; auf EventSourced-Modellen abgelehnt.

---

## 6. CRUD-Modelle

### 6.1 Repository

```go
func Repo[T any](h Handle) Repository[T]     // Handle: *DB oder Tx
```

```go
type Repository[T any] interface {
    Insert(ctx context.Context, entity *T) error          // füllt pk/autocreate
    InsertMany(ctx context.Context, entities []*T, opts ...BatchOption) error
    Get(ctx context.Context, id orm.ID) (*T, error)       // ErrNotFound
    GetForUpdate(ctx context.Context, id orm.ID) (*T, error)  // nur in Tx (sonst ErrRequiresTx)
    Update(ctx context.Context, entity *T) error          // ErrVersionConflict bei `version`-Tag
    Upsert(ctx context.Context, entity *T) error          // anlegen oder überschreiben; ErrUniqueConflict, wenn die ID einem anderen Tenant gehört
    Delete(ctx context.Context, id orm.ID) error
    SetGeo(ctx context.Context, id orm.ID, home string, opts ...GeoOption) error  // Umzug; opts nur GeoFlexible
    Query(ctx context.Context) QueryBuilder[T]
}
```

**Beispiel:**

```go
accounts := orm.Repo[ProviderAccount](db)

acc := &ProviderAccount{Name: "Cloudflare Prod", Email: "ops@example.org"}
err := accounts.Insert(ctx, acc)          // acc.ID, acc.CreatedAt gefüllt

acc, err = accounts.Get(ctx, acc.ID)
acc.Name = "Cloudflare Production"
err = accounts.Update(ctx, acc)           // Versionskonflikt ⇒ ErrVersionConflict
err = accounts.Delete(ctx, acc.ID)
```

**`Upsert`:** Legt die Zeile an oder überschreibt die vorhandene mit den übergebenen Werten, **auch mit leeren**. `default` und `autocreate` gelten nur beim Anlegen. Was eine vorhandene Zeile in jedem Fall behalten soll, bekommt das Tag `immutable`, sonst schreibt ein leer übergebenes Feld den leeren Wert. Zwei Ausnahmen: Leer übergeben behalten `autocreate`-Felder und `enum`-Felder, deren Menge `""` nicht enthält, den gespeicherten Wert. Version, Vorgabe- und `autocreate`-Felder liest `Upsert` aus der gespeicherten Zeile ins Objekt zurück.

**Pflichtfelder und Version:** `Update` lehnt ein leeres `required`-Feld ab (`ErrRequiredField`). Eine neue Zeile (`Insert`, `Upsert`) beginnt mit Version 0; ein mitgegebener Wert wird nicht übernommen.

**Verweise und Löschen:** `Delete` und die `ondelete`-Regeln sind eine Einheit: alles oder nichts, auch innerhalb einer eigenen `Tx`, die danach nutzbar bleibt.

**Beispiel — GeoFlexible-Datensatz:**

```go
groups := orm.Repo[SyncGroup](db)

ctx := orm.WithTenant(ctx, tenant)
ctx = orm.WithGeo(ctx, "eu-central", orm.ReplicateTo("us-east", "ap-south"))
err := groups.Insert(ctx, g)              // Heimat EU; US und AP sind nur vermerkt

// Später umziehen / die Angaben ändern (engine-geführt):
err = groups.SetGeo(ctx, g.ID, "us-east", orm.ReplicateTo("eu-central"))
```

**Replikate sind bisher nur Angaben am Datensatz:** ORM++ legt keine lesenden Kopien an. Jede Instanz liest und schreibt direkt in der Heimatregion.

### 6.1.1 Umzug in eine andere Region

`SetGeo` verlegt **einen** Datensatz, `MoveTenant` einen ganzen Mandanten über alle Modelle:

```go
func (db *DB) MoveTenant(ctx context.Context, tenant orm.ID, toRegion string) error
```

```go
// Eine Organisation zieht nach Nordamerika um — alle Modelle auf einmal:
err := db.MoveTenant(ctx, tenant, "na")

// Oder gezielt ein Datensatz bzw. ein Aggregat:
err = orm.Repo[Zone](db).SetGeo(ctx, zoneID, "na")
```

**Regeln:**

- `SetGeo` gilt für **alle** Geo-Modi außer `GeoGlobal` (das ist per Definition überall). Replikat-Optionen (`ReplicateTo`/`ReplicateAll`) bleiben `GeoFlexible` vorbehalten; auf `GeoScoped` sind sie ein Fehler.
- Auf **event-sourced** Modellen zieht `SetGeo` das ganze Aggregat um: Event-Log, Archiv und Read-Model gemeinsam — sonst risse das Geo-Pinning. Ob das Aggregat existiert, entscheidet der Event-Log, nicht das (womöglich hinterherhinkende) Read-Model. Bei `GeoFlexible` führt auch das Read-Model die Replikat-Liste (`geo_replicas`); `Export` und `Import` tragen sie nicht mit.
- Auf partitionierten Backends wandern die Zeilen dabei **physisch** in die Partition der Zielregion. Auf kollabierten Backends bleibt es beim Spaltenwert — dieselbe API, dasselbe beobachtbare Verhalten.
- Die Geo-Sequenz (`seq`) ist pro Region monoton. Umgezogene Events, auch archivierte, bekommen deshalb neue `seq`-Werte am Ende der Zielregion; Projektionen dort sehen sie als Nachzügler und wenden sie erneut an (at-least-once, idempotent).
- Vor der ersten Änderung prüft `MoveTenant`, dass in der Zielregion keine ID des Tenants einem anderen Tenant gehört (`ErrUniqueConflict`).
- `MoveTenant` läuft stapelweise und ist **idempotent**: nach einem Abbruch setzt ein erneuter Aufruf ihn fort. Ein Stapel nimmt ganze Aggregate samt Archiv und Snapshots mit, höchstens 500 Events; ein größeres Aggregat zieht allein um. Gesperrt wird je Stapel. `GeoGlobal`- und `TenantFree`-Modelle bleiben unberührt.
- Was während des Umzugs mit der alten Heimat entsteht, holt `MoveTenant` in weiteren Durchgängen nach, höchstens fünf. Liegt dann noch etwas außerhalb der Zielregion, liefert es `ErrRegionHasData`.
- Solange für den Tenant ein Import, `Purge` oder anderer Umzug läuft, liefert `MoveTenant` `ErrTenantBusy`.
- Während eines offenen `ReplaceModel` liefert `MoveTenant` `ErrMigrationPending`, auf Instanzen der neuen Version auch ein `SetGeo`, das etwas verlegen müsste — erst `FinalizeMigration`.
- Der Umzug läuft neben Workern und Appends. Den Heimat-Kontext (`WithGeo`) erst umstellen, wenn er zurück ist: Vorher findet ein Zugriff in der Zielregion noch nicht verlegte Daten nicht. Was nach der Rückkehr noch mit der alten Heimat geschrieben wird, bleibt dort liegen — Schreibzugriffe bis zum Umstellen anhalten oder `MoveTenant` danach erneut aufrufen.

### 6.2 Query-Builder

```go
type QueryBuilder[T any] interface {
    Where(cond Cond) QueryBuilder[T]
    OrderBy(field string, dir Dir) QueryBuilder[T]     // orm.Asc | orm.Desc
    Limit(n int) QueryBuilder[T]
    Offset(n int) QueryBuilder[T]
    All() ([]*T, error)
    Iter() iter.Seq2[*T, error]                        // Streaming: Cursor statt Speicher
    First() (*T, error)                                 // ErrNotFound
    Count() (int64, error)
    Exists() (bool, error)
    UpdateSet(sets ...Set) (int64, error)              // mengenbasiertes Update (orm.Set(field, v))
    Delete() (int64, error)                            // mengenbasiertes Löschen
}
```

**Bedingungen:**

```go
orm.Eq(field, v)   orm.Ne(field, v)
orm.Gt(field, v)   orm.Gte(field, v)   orm.Lt(field, v)   orm.Lte(field, v)
orm.Like(field, pattern)               orm.In(field, vs...)
orm.Prefix(field, text)
orm.IsNull(field)  orm.NotNull(field)
orm.And(conds...)  orm.Or(conds...)    orm.Not(cond)
```

Diese Bedingungen verhalten sich auf allen Backends gleich:

- `And()` ohne Bedingung trifft alle Zeilen, `Or()` und `In` ohne Werte treffen keine.
- `In` nimmt höchstens 65535 Werte, `Like`- und `Prefix`-Muster höchstens 1000 Zeichen (`ErrInvalidValue`).
- Ein negatives `Limit` oder `Offset` ist ein Fehler (`ErrInvalidValue`).
- `Like` unterscheidet Groß- und Kleinschreibung nicht, auch nicht bei Umlauten. `%` und `_` sind Platzhalter, ein `\` davor hebt sie auf.
- `Prefix` findet Werte, die mit dem Suchtext beginnen, ohne Groß- und Kleinschreibung zu unterscheiden, auch nicht bei Umlauten. `%` und `_` sind hier gewöhnliche Zeichen, ein leerer Text trifft alle belegten Felder. Nur auf `string`-Feldern ohne `json` und `encrypted`. Mit dem Tag `prefix` trägt ein Index die Suche, ohne Tag ist das Ergebnis dasselbe. Beginnt der Suchtext mit einem Nicht-ASCII-Zeichen, hilft der Index nur beim Tenant. Treffer mitten im Wert findet nur `Like`.
- `Eq(feld, nil)` trifft leere Felder, `Ne(feld, nil)` belegte; `nil` in `In` trifft leere Felder mit. `Ne` mit einem Wert trifft leere Felder nicht. Die leere Zeit, die leere ID und `nil`-Bytes sind in einem Zeigerfeld als `NULL` gespeichert und zählen dort in `Eq`, `Ne` und `In` wie `nil`.
- Beim Sortieren zählt ein leeres Feld als größter Wert: aufsteigend am Ende, absteigend am Anfang.
- Zeiten vergleicht die Datenbank auf die Nanosekunde genau.

Feldnamen sind die Go-Feldnamen des Structs (die Engine mappt auf Spalten). Unbekannte Felder ⇒ Fehler beim Bauen, nicht zur Laufzeit in der DB.

**Beispiel:**

```go
list, err := accounts.Query(ctx).
    Where(orm.And(
        orm.Like("Name", "Cloud%"),
        orm.Gte("CreatedAt", since),
    )).
    OrderBy("CreatedAt", orm.Desc).
    Limit(20).
    All()
```

Der Tenant-Filter (und Geo-Scope) wird **immer** automatisch injiziert — er ist nicht abschaltbar und taucht in keiner Query auf.

### 6.3 Batch & Bulk

```go
// Atomar (Default): alle oder keiner — eine Transaktion.
err := accounts.InsertMany(ctx, accs)

// Große Volumina: in Chunks, jeder Chunk eine eigene Transaktion.
// Rückgabefehler nennt die Zahl der bereits eingefügten Zeilen.
err = accounts.InsertMany(ctx, million, orm.Chunked(10_000))

// Mengenbasiert ändern/löschen — ein Statement, kein N×Roundtrip:
n, err := accounts.Query(ctx).
    Where(orm.Eq("Status", "trial")).
    UpdateSet(orm.Set("Status", "expired"))

n, err = accounts.Query(ctx).Where(orm.Lt("CreatedAt", cutoff)).Delete()
```

**Die Einfüge-Strategie wählt die Engine, nicht der Aufrufer** (Grundprinzip). PostgreSQL und YugabyteDB bekommen bis zu 500 Zeilen je Anweisung, SQLite ein Prepared Statement je Transaktion. Tenant-, Referenz-, `enum`- und `required`-Prüfungen gelten in jedem Pfad; Verweise schlägt die Engine je Stapel gesammelt nach. Innerhalb einer `Tx` gehört `InsertMany` zu dieser Transaktion, auch mit `orm.Chunked`; scheitert es, bleibt nichts davon zurück und die `Tx` bleibt nutzbar.

Verweist das Model auf sich selbst, schreibt `InsertMany` Eltern vor Kindern; die Reihenfolge im Slice ist egal, und das Slice bleibt unverändert. Verweise im Kreis, auch eine Zeile auf sich selbst, lehnt es vor dem ersten Schreiben ab (`ErrInvalidReference`). Die Zahl der eingefügten Zeilen im Fehler (`orm.Chunked`) zählt dann in der sortierten Reihenfolge.

Mengenbasierte `UpdateSet`/`Delete` respektieren Tenant-/Geo-Scope und lösen `ondelete`-Regeln aus, alles oder nichts. `UpdateSet` prüft jede Zuweisung wie beim Insert, auch wenn keine Zeile passt: Der Wert muss ohne Verlust in den Feldtyp passen (sonst `ErrInvalidValue`), `required`, `enum` und Verweise gelten. `nil` leert ein Zeigerfeld. Ein `json`-Feld nimmt einen Go-Wert oder JSON-Text (`string`, `[]byte`, `json.RawMessage`); der Text wird in den Feldtyp gelesen und geprüft (`ErrInvalidValue`, auch bei doppelten Schlüsseln). `"null"` wirkt wie `nil`: Ein Zeigerfeld wird `NULL`, ein Pflichtfeld ergibt `ErrRequiredField`. `pk`- und `immutable`-Felder lassen sich nicht zuweisen. `UpdateSet` erhöht das `version`-Feld und setzt `autoupdate`-Felder; das `version`-Feld selbst lässt sich nicht zuweisen. `Limit` und `Offset` gelten nur beim Lesen — mit `UpdateSet`/`Delete` sind sie ein Fehler, ebenso beide Aufrufe auf event-sourced Modellen.

### 6.4 Pessimistisches Sperren

Für Read-Modify-Write-Muster, bei denen optimistisches Locking (Retry) nicht passt:

```go
err := db.Tx(ctx, func(tx orm.Tx) error {
    acc, err := orm.Repo[Account](tx).GetForUpdate(ctx, id)   // Zeile gesperrt
    if err != nil { return err }
    acc.Balance -= amount
    return orm.Repo[Account](tx).Update(ctx, acc)
})
```

`SELECT ... FOR UPDATE` auf Postgres/Yugabyte; SQLite emuliert über die serialisierte Schreib-Connection — verhaltensgleich. Außerhalb einer Transaktion ⇒ `orm.ErrRequiresTx`.

### 6.5 Transaktionen

```go
func (db *DB) Tx(ctx context.Context, fn func(tx orm.Tx) error) error
```

```go
err := db.Tx(ctx, func(tx orm.Tx) error {
    if err := orm.Repo[ProviderAccount](tx).Insert(ctx, acc); err != nil { return err }
    return orm.Repo[AuditNote](tx).Insert(ctx, note)
})
```

Rollback bei Fehler-Rückgabe oder Panic. Verschachtelte `Tx` gibt es nicht: ein `db.Tx` im Rückruf öffnet eine zweite, unabhängige Transaktion und wartet auf SQLite vergeblich auf die Schreibverbindung. Dasselbe gilt für jeden Schreibzugriff über `db` statt `tx`. Event-Appends (Abschnitt 7) dürfen in derselben Transaktion mit CRUD-Schreibvorgängen stehen.

**Konflikte werden wiederholt:** Bricht die Datenbank eine Transaktion wegen
eines Schreibkonflikts oder Deadlocks ab (SQLSTATE `40001`/`40P01`, auch beim
Commit), führt `Tx` den Rückruf bis zu zehnmal mit wachsender Wartezeit und
Jitter erneut aus; ein beendeter Kontext bricht sofort ab. **Der Rückruf muss
deshalb idempotent sein** — Mails, externe Aufrufe oder Zähler im Speicher
gehören hinter das `Tx`, nicht hinein. Einzelne Schreibanweisungen außerhalb
einer Transaktion (`Insert`, `Update`, `Delete`, `UpdateSet`) wiederholt
ORM++ bei denselben Fehlern ebenso; scheitern alle Versuche, erhält der
Aufrufer den Datenbankfehler. Kennt ein YugabyteDB-Knoten eine
Schemaänderung noch nicht, dauert die Wiederholung bis zu 15 Sekunden.

---

## 7. Event-Sourcing-Modelle

### 7.1 Deklaration

Ein ES-Model besteht aus: dem Zustand (Struct mit eingebettetem `orm.Aggregate`), den Event-Payloads und genau einer Pflichtfunktion `Apply`.

```go
type DNSZone struct {
    orm.Aggregate                       // bringt ID/Version/Laden/History/… mit

    Name    string   `orm:"index,unique"`
    Records []Record `orm:"json"`
    Status  string   `orm:"index"`
}

// Event-Payloads: reine Daten-Structs, nur das Delta.
type ZoneCreated struct{ Name string }
type RecordAdded struct{ Record Record }
type ZoneDeleted struct{}

// Die einzige Pflicht des Entwicklers — pure Funktion, keine DB-Berührung.
// Sie ist zugleich Projektions-, Rebuild- UND Snapshot-Logik.
func (z *DNSZone) Apply(e orm.Event) error {
    switch ev := e.Payload.(type) {
    case ZoneCreated:  z.Name, z.Status = ev.Name, "active"
    case RecordAdded:  z.Records = append(z.Records, ev.Record)
    case ZoneDeleted:  z.Status = "deleted"
    }
    return nil
}
```

Events werden bei der Registrierung benannt (Abschnitt 5.3). Der volle CloudEvents-Typ ergibt sich aus `EventTypePrefix + Name + ".v" + Version`, z. B. `de.techeve.dns.zone.record_added.v1`. Ohne die Option ist das Präfix der Paketpfad des Models.

Sobald Ereignisse gespeichert sind, gehört das Präfix zu ihnen: Passt es nicht mehr (andere `EventTypePrefix`, Model in anderem Go-Paket), scheitert `Migrate` mit `ErrUnknownEventType` und nennt das alte Präfix. `EventTypePrefix` gilt für alle Modelle. Auch Ereignisnamen nicht ändern.

### 7.2 Schreiben: Append

```go
// Neues Aggregat:
zone := orm.New[DNSZone](db)                       // erzeugt ID (UUIDv7)
pos, err := zone.Append(ctx, ZoneCreated{Name: "example.org"})

// Bestehendes Aggregat: laden, dann anhängen.
zone, err := orm.Load[DNSZone](ctx, db, zoneID)
pos, err = zone.Append(ctx, RecordAdded{Record: rec})
```

- `Append` hängt ein oder mehrere Events **atomar** an (ein Aufruf = eine Transaktion) und erwartet implizit die geladene Aggregat-Version — ist inzwischen jemand dazwischengekommen: `orm.ErrVersionConflict`. Dann: `Refresh` + Entscheidung + erneut anhängen. Dasselbe gilt, wenn das Log inzwischen kürzer oder leer ist oder das zuletzt angewandte Event nicht mehr dasselbe ist.
- `Apply` bekommt beim Schreiben den gespeicherten Payload, also dasselbe wie später beim Lesen: Felder mit `json:"-"` und nicht exportierte Felder sind leer.
- Setzt oder ändert ein `Append` ein `ref`-Feld, muss das Ziel im selben Tenant existieren, sonst `ErrInvalidReference` und nichts wird geschrieben. Bis zum Schreiben bleibt das Ziel gesperrt: Wer es gleichzeitig löscht, wartet und bekommt `ErrReferenceInUse`. `RebuildProjection` prüft den Verweis nicht. `ondelete` wirkt auf solche Felder nur im Read-Model, nicht im Event-Log (Abschnitt 5.4).
- Ein vergebener `unique`-Wert ist `ErrUniqueConflict`, wie bei CRUD.
- `required` gilt beim ersten `Append` und wenn ein `Append` das Feld leert, `enum` für geänderte Werte; Werte aus alten Events bleiben, wie sie sind.
- Appends ohne eigene `Tx` teilen sich Transaktionen. Wartet die gemeinsame länger als eine Sekunde auf eine Sperre (oder bricht an Zeitlimit oder Ressourcenmangel ab), schreibt ORM++ den betroffenen Append allein; er wartet, solange der Context es erlaubt.
- Scheitert ein `Append` in einer `Tx` (etwa an `Apply`), bleibt von ihm nichts zurück und die `Tx` bleibt nutzbar.
- Rollt die umgebende `Tx` zurück, gelten auch ihre Events nicht: `Watch` meldet sie nie, `Version()` steht wieder auf dem alten Wert, und der nächste `Append` stellt den Zustand her. Bis dahin tragen die Felder des Objekts die verworfenen Events.
- Ein Aggregat gehört dem Tenant, unter dem es geladen wurde; `Append` unter einem anderen Tenant ⇒ `orm.ErrNotFound`.
- **Geo-Pinning:** Das Daten-Geo klebt ab dem ersten Event am Aggregat. `WithGeo` bestimmt die Heimatregion bei der **Entstehung**; Folge-Appends schreiben immer in die Heimat-Partition, unabhängig vom Context-Geo. Umzug ist eine explizite Operation (`SetGeo`, GeoFlexible).
- Rückgabe `pos orm.Position` ist die Event-Position (Konsistenz-Token für `WaitFor`).
- „Löschen" ist ein Event (`ZoneDeleted{}`) — die Historie bleibt. Physisches Löschen (z. B. DSGVO) ist eine explizite Verwaltungsoperation (Stufe 2).
- Jedes `Append` löst automatisch die Trigger-Kette aus: eingebaute Projektion → `OnEvent`-Reaktoren → `Watch`-Streams.

### 7.3 Lesen: aktueller Zustand

```go
// Aus dem Read-Model (schnell; kann Millisekunden hinter dem letzten Append liegen):
zone, err := orm.Load[DNSZone](ctx, db, zoneID)

// Read-your-writes: warten, bis die Projektion die eigene Schreibposition erreicht hat:
zone, err = orm.Load[DNSZone](ctx, db, zoneID, orm.WaitFor(pos, 2*time.Second))

// Query-Builder — identisch zu CRUD, läuft gegen das Read-Model:
active, err := orm.Query[DNSZone](db, ctx).
    Where(orm.Eq("Status", "active")).
    OrderBy("Name", orm.Asc).
    All()
```

`Load` lädt intern: letzter Snapshot + Restevents durch `Apply` — transparent, der Aufrufer merkt nichts davon. Gefaltet wird nie mit Lücke: Fehlt ein Event im Hot-Log, liest `Load` das Archiv mit; fehlt es auch dort, liefert es einen Fehler statt eines gekürzten Stands.

### 7.4 Lesen: Historie & Zeitreisen

Alle Funktionen existieren durch die `orm.Aggregate`-Einbettung von Haus aus und greifen transparent auf Snapshots und Archiv-Partitionen zu:

```go
zone.ID()          zone.Version()          zone.UpdatedAt()

// AtVersion/AtTime liefern ein neues Objekt des Model-Typs (statisch `any`,
// da Go keine generischen Methoden kennt — bei Bedarf auf *DNSZone casten):
old, err := zone.AtVersion(ctx, 42)         // Zustand nach Event 42
old, err  = zone.AtTime(ctx, timestamp)     // Zustand zu einem Zeitpunkt
                                            // AtVersion unter 1 ⇒ orm.ErrNotFound

// Event-Strom eines Aggregats (Audit, Drift-Verlauf) — als CloudEvents:
for ev, err := range zone.History(ctx) {
    fmt.Println(ev.Sequence, ev.Type, ev.Time, ev.Data)
}

err = zone.Refresh(ctx)                                  // nachladen
err = zone.Refresh(ctx, orm.WaitFor(pos, time.Second))   // mit Konsistenz-Token
```

**Event-Strom über alle Aggregate eines Models** (für eigene Konsumenten/Integrationen):

```go
for ev, err := range orm.Stream[DNSZone](ctx, db, orm.From(pos)) { ... }
```

Ordnungsgarantien: strikt pro Aggregat; monoton pro Region. Keine Totalordnung über Regionen (`orm.Position` ist ein Cursor-Vektor, einer je Geo).

### 7.5 Trigger: Reaktoren & Live-Streams

**`OnEvent` — der verlässliche Pfad.** Persistent, at-least-once, checkpointed, lease-koordiniert, rebuildfähig. Für abgeleitete Read-Views, Suche-Indizes, Benachrichtigungs-Fanout:

```go
orm.OnEvent[DNSZone](db, "zone.*",
    func(ctx context.Context, ce orm.CloudEvent, tx orm.Tx) error {
        return updateZoneDashboardView(ctx, tx, ce)   // läuft transaktional
    },
    orm.Named("zone-dashboard"),   // stabiler Name für Checkpoint & RebuildView
)
```

Handler müssen **idempotent** sein (at-least-once) und gleichzeitige Aufrufe vertragen: Mit mehreren Regionen stellt jede ihre Events für sich zu, der Reihe nach nur innerhalb der Region. Muster: Event-ID in der Ziel-View mitschreiben und Duplikate ignorieren. `orm.Named` gibt dem Konsumenten einen stabilen Namen (Checkpoint-Schlüssel, `RebuildView`-Referenz); ohne Angabe wird Model-Name + Pattern verwendet. Zwei Konsumenten mit demselben Namen lehnt `StartWorkers` ab, ebenso ein ungültiges Muster.

Eine Panik im Handler wird zum Fehler: Der Checkpoint bleibt stehen, der Prozess läuft weiter. Passende Reaktoren bekommen auch Ereignistypen, die diese Instanz nicht deklariert (etwa von einer neueren Ausgabe); der Payload steht in `ce.Data`.

Ein Reaktor bekommt mehrere Events in einer Transaktion (bis zu 64 Handler-Aufrufe oder etwa 500 ms), jeden Aufruf mit eigenem Sicherungspunkt. Scheitert einer, bleiben die Events davor zugestellt, und der Checkpoint bleibt vor ihm stehen. Handler lesen und schreiben deshalb über das übergebene `tx`: Sonst sehen sie nicht, was frühere Events derselben Gruppe geschrieben haben.

**`Watch` — der schnelle Pfad.** Flüchtige Live-Benachrichtigung an verbundene Clients (SSE/WebSocket); wer nicht zuhört, verpasst nichts Dauerhaftes. `Watch` meldet nur Events, die **diese Instanz** geschrieben hat, und nicht unbedingt in der Reihenfolge ihrer Sequenz. Tenant und Heimatregion filtert es vor dem Puffer; liest ein Empfänger zu langsam, verliert er Events:

```go
for ce := range orm.Watch[DNSZone](ctx, db, orm.From(pos)) {
    hub.Broadcast(ce)
}
```

**Rebuild** einer Projektion oder View aus dem Event-Strom:

```go
err := orm.RebuildProjection[DNSZone](ctx, db)
err  = orm.RebuildView(ctx, db, "zone-dashboard")     // benannter OnEvent-Konsument
```

`RebuildProjection` faltet jedes Aggregat ab dem ersten Event und ersetzt auch seine Snapshots — der Weg nach einer Änderung an `Apply`. Ein Aggregat, das sich nicht falten lässt, hält die übrigen nicht auf; der Aufruf liefert die Fehler gesammelt. Beide laufen neben Workern und Appends; die Read-Model-Zeilen bleiben dabei lesbar. `RebuildView` liefert einen Fehler, wenn `Migrate` nicht lief oder eine Region nicht lesbar ist; der Lesezeiger bleibt dann stehen.

### 7.6 Event-Schema-Versionen: Upcaster

Events sind unveränderlich. Ändert sich ein Format, wird eine neue Version registriert und ein Upcaster transformiert alte Events **beim Lesen**:

```go
// Registrierung: RecordAdded ist jetzt v2.
orm.Register[DNSZone](db, orm.EventSourced(),
    orm.Events(
        orm.E[ZoneCreated]("zone.created"),
        orm.E[RecordAdded]("zone.record_added", orm.V(2)),
    ),
)

// v1 → v2 (Feld umbenannt); Kette v1→v2→v3 wird automatisch durchlaufen:
orm.Upcast(db, "zone.record_added", 1,
    func(old RecordAddedV1) (RecordAdded, error) {
        return RecordAdded{Record: old.Entry}, nil
    },
)
```

Fehlt ein Upcaster für eine in der DB vorhandene alte Version ⇒ Startfehler (nicht erst beim Lesen). Ein Upcaster hängt nur am Ereignisnamen: Dieselbe Version zweimal registriert lehnt `Migrate` ab, Namen mit Upcastern müssen also über alle Models eindeutig sein. `Import` nimmt ältere Versionen an, wenn ihre Kette vollständig ist (Abschnitt 4.1).

### 7.7 Snapshots

Snapshots sind **kein API-Thema für den Normalfall** — sie entstehen automatisch nach der Model-Politik (Abschnitt 5.1), asynchron, nie im Schreibpfad. Ein Snapshot ist der per `Apply` gefaltete, serialisierte Aggregat-Zustand; es gibt keine separate Snapshot-Berechnungsfunktion.

Opt-in für Sonderfälle (eigene Serialisierung — Caches ausklammern, Spezialformat):

```go
func (z *DNSZone) SnapshotMarshal() ([]byte, error)
func (z *DNSZone) SnapshotUnmarshal(b []byte) error
```

Der Standard-Snapshot und `tenants.Export` behalten auch Felder des Models mit `json:"-"`. Mit eigenem `SnapshotMarshal` ist die App dafür zuständig. Ginge im Standard-Snapshot Zustand verloren (nicht exportierte Felder, `json:"-"` in verschachtelten Typen oder Interface-Felder wie `any`) und fehlt das Paar `SnapshotMarshal`/`SnapshotUnmarshal`, entstehen für das Model keine Snapshots und nichts wird archiviert; eine Warnung nennt die Felder, geladen wird aus Log und Archiv.

Der Standard-Snapshot trägt eine Kennung der Model-Form. Ändert sich die Form (Feld dazu, weg, umbenannt, anderer Typ), lädt ORM++ das Aggregat aus Log und Archiv, bis ein neuer Snapshot entsteht. Snapshots bis v1.6.0 tragen keine Kennung; sie gelten, solange das Model alle ihre Felder kennt. Nach einer Änderung an `Apply` bleibt `RebuildProjection` der Weg (Abschnitt 7.5).

**Schritte:** Ein Snapshot- oder Archivlauf nimmt höchstens 200 Aggregate und setzt an der gemerkten Stelle fort. Das Archiv zieht in Scheiben von 1000 Events, die ältesten zuerst; sehr lange Aggregate werden mit Zwischen-Snapshots alle 1000 Events gefaltet.

**Archivierung:** Events unterhalb des zweitjüngsten Snapshots wandern automatisch in Archiv-Tabellen (Worker, lease-koordiniert, nie über den Projektionsstand hinaus). Snapshot- und Archivlauf arbeiten in Stapeln, der nächste Lauf setzt fort. Für die API ist das unsichtbar: `Load` faltet Snapshot + Hot-Log; `History`, `AtVersion`/`AtTime`, `Stream` und Rebuilds lesen transparent Hot **und** Archiv.

---

## 8. Schema-Versionen & Migration

### 8.1 Deklaration

```go
orm.SchemaVersion(db, 3)   // Schema-Version, die diese App-Ausgabe erwartet

orm.MigrationTo(db, 3,     // Schritte von 2 nach 3; ältere MigrationTo bleiben im Code
    orm.ReplaceModel[ZoneV2, DNSZone](func(ctx context.Context, old ZoneV2) (DNSZone, error) {
        return DNSZone{ /* Umbau */ }, nil
    }),
    orm.EncryptFields[User]("PasswordHash", "Email"), // Klartext-Spalten in-place verschlüsseln
    orm.BatchScript("normalize-records", func(ctx context.Context, b orm.Batch) error {
        // b liefert Zeilen häppchenweise; Checkpoint verwaltet die Engine
        return nil
    }),
)
```

- **Additive Änderungen** (neue Spalte/Index/Model) brauchen keinen Schritt — Auto-Diff beim Erhöhen der `SchemaVersion`; die Tags `index`, `unique` und `prefix` brauchen auch die nicht (Index-Abgleich), `orm.Index` und `orm.Unique` dagegen schon. Ein neues `unique` auf einer bestehenden Tabelle baut eine Migration nach dem Backfill: stehen dann noch Dubletten darunter, endet `Migrate` mit `ErrUniqueConflict` und lässt sich nach der Bereinigung fortsetzen. Ohne neue Version entsteht es erst im Abgleich, Dubletten stehen dann in `Health().Indexes.Err`.
- **Index-Abgleich:** Nach `Migrate` bringt ORM++ die Indizes in die deklarierte Form (Spalten, Reihenfolge, Eindeutigkeit, Region), auch ohne neue `SchemaVersion`. Fehlende entstehen, abweichende gleichen Namens werden ersetzt, ohne Schreibzugriffe anzuhalten und ohne die Eindeutigkeit zu lösen. Fremde Indizes und solche, deren Deklaration entfallen ist, bleiben stehen; trägt eine andere Tabelle den Namen schon, weicht der Index auf einen eigenen aus. PostgreSQL/YugabyteDB bauen im Hintergrund, eine Instanz zur selben Zeit, und erst, wenn keine Instanz mit einer älteren ORM++-Ausgabe mehr lebt; Fehlschläge werden wiederholt, zuerst nach einer Minute, dann in wachsenden Abständen bis zu einer Stunde, `Close` bricht ab und der nächste Start setzt fort. SQLite gleicht direkt in `Migrate` ab. Solange eine neuere `SchemaVersion` migriert, lässt eine ältere Instanz die Indizes stehen. Stand und letzter Fehler: `Health().Indexes`. Passt auf PostgreSQL ein vorhandener Wert in keinen Indexeintrag, gibt der Abgleich diesen Index für den Lauf auf, statt ihn endlos zu wiederholen, und nennt in `Health().Indexes.Err` bis zu zehn Zeilenschlüssel; gleichnamige Indizes dieser Tabelle ersetzt er in dem Durchgang nicht. Braucht `Migrate` den Index (`unique`), endet es mit `ErrInvalidValue` und nennt die Zeilen. Die Werte kürzen, dann neu starten.
- **Entfallende Felder** werden mit `deprecated` markiert, nie automatisch gelöscht. Die Spalte fällt samt Suchspalte und Indizes bei `FinalizeMigration` der Version, in der das Feld auch aus dem Struct entfernt wurde.
- **Vorab geprüft:** Eine `SchemaVersion` unter 1, ein `MigrationTo` unter 1 oder ein doppelter Schritt lässt `Migrate` vor der ersten Änderung scheitern, ebenso eine neue `enum`-Pflichtspalte (Nicht-Pointer) ohne `default`, deren Menge `""` nicht enthält, auf einer Tabelle mit Zeilen.
- **Drift-Schutz:** Modelle geändert ohne Versions-Erhöhung ⇒ Startfehler (Checksum-Vergleich).
- **`ReplaceModel`-Konventionen:** Der Go-Name des Alt-Structs ist der frühere Model-Name mit Versions-Suffix — `ZoneV2` liest die Tabelle des früheren Models `Zone` (Suffix `V<n>` wird für die Tabellen-Ableitung gestrichen). Tenant, Geo und — sofern die Transformation keine setzt — die ID bleiben über den Umbau erhalten. `required`, `enum` und Verweise (im Tenant der Zeile) gelten auch im Backfill. Lehnt das neue Model eine Zeile ab (Fehler oder Panik der Transformation, Pflichtfeld, `enum`, Verweis oder ein anderer Fehler an ihren Daten), wird sie zurückgestellt: `Migrate` läuft durch und warnt, `FinalizeMigration` versucht sie erneut und endet mit `ErrMigrationPending`, solange welche bleiben. Scheitern gleich die ersten zehn Zeilen, bricht `Migrate` ab, ebenso immer, wenn ein Schlüssel fehlt. Die Meldung nennt Tabelle und Primärschlüssel; hat das alte Model `encrypted`-Felder, nennt sie nur die Art des Fehlers. Ziel muss ein CRUD-Model sein (ES-Umbauten laufen über Events/Upcaster). Bis `FinalizeMigration` sind Umzüge gesperrt (Abschnitt 6.1.1).
- **Eigene IDs:** Setzt die Transformation eine eigene ID, merkt sich ORM++ die Zuordnung zur Alt-Zeile, damit spätere Änderungen und Löschungen dieselbe Zeile treffen. Ein `version`-Wert der Transformation gilt nur beim Anlegen, danach zählt die Version weiter. Liegt unter der ID schon eine Zielzeile, die nicht aus dieser Alt-Zeile stammt, ist das `ErrUniqueConflict` und die Zeile wird zurückgestellt. Trägt ein Tenant dieselbe ID in zwei Regionen, teilen sich beide Zeilen eine Zuordnung, und eine von beiden kann zurückgestellt werden: solche doppelten IDs vorher bereinigen. **Grenze:** Steht eine Migration beim Update der Bibliothek schon im Backfill oder Dual-Write, gelten diese Prüfungen für die schon übertragenen Zeilen nicht. Mit eigenen IDs fehlt deren Zuordnung, spätere Änderungen der alten Generation erreichen sie nicht. Eine alte Löschvormerkung ohne Tenant, die sich nicht eindeutig zuordnen lässt, hält `FinalizeMigration` auf. Solche Migrationen vor dem Update abschließen.
- **`BatchScript`-Checkpoint:** Das Skript arbeitet mit den normalen ORM-APIs und sichert seinen Fortschritt über `b.Checkpoint(ctx)` / `b.SaveCheckpoint(ctx, key, rowsDone)` — bei Wiederaufnahme (Absturz, Neustart) liest es den Schlüssel zurück und setzt dort fort. Erfolgreiche Rückkehr markiert den Schritt als erledigt.
- **`orm.EncryptFields[T](felder…)` (seit v1.4.0):** In-Place-Nachverschlüsselung bestehender Klartext-Spalten — keine Doppel-Felder, kein eigener Umzugs-Code. Voraussetzung: Das Model trägt zum Zeitpunkt der Migration bereits das `encrypted`-Tag auf den genannten Feldern. Der Schritt liest die Spalten **unter** der Model-Schicht (Klartext-Zeilen würden am Ciphertext-Parser scheitern) und schreibt sie mit dem aktuellen Schlüssel zurück; der Spaltentyp wandert in der expanding-Phase auf `BYTEA` (`ALTER … TYPE BYTEA USING convert_to(…)`, auf SQLite entfällt das). Am Ciphertext-Versionsbyte ist erkennbar, welche Zeilen schon umgezogen sind: der Schritt ist **idempotent** (gültiger Ciphertext wird nie neu verschlüsselt — kein Nonce-Wechsel) und **checkpointfähig** (Abbruch setzt beim letzten gesicherten Primärschlüssel wieder auf; `BatchSize`/`Throttle` aus dem `MigrationPlan` gelten). Er läuft über die ganze Tabelle, also über alle Mandanten einschließlich `SingleTenant`. Als Text gespeicherte Werte (SQLite) sind immer Klartext. Sieht ein Wert wie Ciphertext aus und lässt sich nicht öffnen, gilt er in `string`-Feldern als Klartext, wenn er gültiges UTF-8 ist; in `[]byte`-Feldern, ohne gültiges UTF-8 oder mit `RequireBound` bricht der Schritt ab und nennt Tabelle, Schlüssel und Feld. `lookup`-Felder werden mitgezogen: ihre Index-Spalte wird beim Umzug befüllt, auch für Zeilen, die schon Ciphertext tragen. **Klartext nur während der Umstellung:** Ist die Umstellung einer Spalte abgeschlossen, nimmt ein erneuter Lauf dort keinen Klartext mehr an, sondern bricht ab und nennt Tabelle, Schlüssel und Feld; den Wert dann über die Anwendung neu setzen. Einen mit einer älteren ORM++-Version unterbrochenen Schritt vor dem Update mit dieser zu Ende bringen. Während des Umzugs sollten keine Alt-Instanzen auf die betroffenen Spalten schreiben (der Typwechsel setzt ohnehin ein Wartungsfenster für diese Felder voraus). Stehen noch Instanzen mit älterer `SchemaVersion` im Register, bleibt die Umstellung offen; ein späterer Start ohne sie verschlüsselt den nachgeschriebenen Klartext, und `FinalizeMigration` scheitert an einer Zeile, die sich nicht umstellen lässt. Indizes von ORM++ auf der Spalte werden entfernt. Auf SQLite folgen `VACUUM` und `wal_checkpoint(TRUNCATE)`, damit früherer Klartext nicht in der Datei bleibt; liest gerade jemand, warnt das Log.

### 8.2 Ausführung

```go
err := db.Migrate(ctx)                          // Normalfall

err = db.Migrate(ctx, orm.MigrationPlan{        // Cluster-Feintuning (optional)
    WorkersPerGeo: map[string]int{"eu-central": 4, "us-east": 2},
    BatchSize:     5000,
    Throttle:      orm.RowsPerSecond(20000),
})
```

`Migrate` ist idempotent und bei aktueller Version bis auf Abgleiche wie Indizes, Regionen und gelockerte Spalten ein No-op. Zustandsmaschine: `idle → expanding → backfill → dual-write → finalizing → idle`.

- **expanding:** additive DDL und gelockerte Spalten, global, ein Leader (Lease).
- **backfill:** geo-parallel; Arbeitseinheit ist der Shard `(Schritt, Geo, Schlüsselbereich)`, vergeben per Lease nur an Worker **derselben Region** (`MigrationRole(MigrationWorker)`). Wiederaufnehmbar, drosselbar. Zeilen, die das neue Model ablehnt, warten in der Warteschlange des Dual-Write (Abschnitt 8.1).
- **dual-write:** alte Instanzen laufen unverändert weiter und schreiben in die alte Struktur; ihre Änderungen (Insert/Update/Delete) werden per Trigger-Nachlauf laufend in die neue Struktur nachgezogen (ein Worker wendet jeden Eintrag genau einmal an). Ein Löschen wirkt wie `Repository.Delete`; was die neue Generation gelöscht hat, legt eine spätere Änderung nach dem Backfill nicht wieder an. Scheitert ein Eintrag an seinen Daten, wird er zurückgestellt, mit wachsendem Abstand (bis 10 Minuten) erneut versucht und im Log gemeldet; nur spätere Änderungen derselben Zeile warten. Beide App-Generationen koexistieren. Die Rückrichtung — neue Instanzen schreiben zusätzlich in die alte Struktur — erfordert eine Rück-Transformation und ist als optionale `ReplaceModel`-Erweiterung geplant.
- **finalizing:** explizit —

```go
err := db.FinalizeMigration(ctx, 3)
```

Vorbedingung (von ORM++ geprüft): keine lebende Instanz mit älterer Schema-Version im Instanzregister, alle Regionen mit Backfill fertig, Warteschlange abgearbeitet. `FinalizeMigration` holt sie nach, auch Zurückgestelltes; bleiben Einträge, endet der Aufruf mit `ErrMigrationPending` (Tabelle, Schlüssel, Fehler), die Phase bleibt `dual-write`. Dann: Dual-Write beenden, `deprecated`-Felder und Alt-Tabellen entfernen.

**Gelockerte Spalten:** Wird die Deklaration einer vorhandenen Spalte lockerer (ein Pflichtfeld wird zum Zeiger und `NOT NULL` fällt, `enum` bekommt weitere Werte oder entfällt), passt `Migrate` die Spalte an; wie jede Modelländerung braucht das eine höhere `SchemaVersion`. Verschärft wird nie: In der Datenbank gelten die bisherigen und die neuen Werte. Eine ältere Instanz ändert das Schema nicht, kann danach aber `NULL` oder neue Werte lesen. Bei großen Tabellen Sperren einplanen: SQLite baut die Tabelle in einer Transaktion neu (Schreibsperre, zusätzlicher Platz), PostgreSQL prüft beim Erweitern eines `enum` alle Zeilen und sperrt die Tabelle so lange.

---

## 9. Worker & Clusterbetrieb

### 9.1 Worker starten

```go
err := db.StartWorkers(ctx)
```

Startet die Hintergrund-Verarbeitung dieser Instanz: Projektionen, `OnEvent`-Reaktoren, Snapshot- und Archiv-Worker, ggf. Migrations-Shards. Koordination über **Leases mit Fencing** in der DB — pro Aufgabe (Projektion je Model, View, Dual-Write-Nachlauf) arbeitet clusterweit genau eine Instanz, sticky; fällt sie aus (Lease-TTL bzw. `Close`), übernimmt eine andere. `ctx`-Abbruch oder `db.Close()` stoppt die Worker sauber.

Auf PG/YB hat jede deklarierte Region einen eigenen Worker, der nur ihre Partitionen liest: Eine ausgefallene Region hält die übrigen nicht auf und holt nach ihrer Rückkehr alles nach. Zusammen belegen die Worker höchstens den halben Verbindungspool (unter vier Verbindungen arbeiten sie nacheinander).

### 9.2 Deployment-Muster

**Ein Prozess (SQLite, Desktop/Demo):**

```go
db, _ := orm.Open(orm.SQLite("./app.db"))
registerModels(db)                 // gemeinsame Funktion: Register + Topology + SchemaVersion
db.Migrate(ctx)
db.StartWorkers(ctx)               // trivial: eine Region, ein Prozess
```

**N gleichartige App-Instanzen (Postgres/Yugabyte):** identischer Code wie oben — jede Instanz ruft `Migrate` (nur der Lease-Gewinner arbeitet) und `StartWorkers` (Leases verteilen die Arbeit). Kein Sonderfall. Wird eine Tabelle umgebaut (Abschnitt 3), warten die übrigen in `Migrate`.

**Dedizierte Worker-Prozesse:** gleiches Binary-Muster, die Instanz bedient nur Hintergrund-Arbeit:

```go
db, _ := orm.Open(orm.Yugabyte(dsn),
    orm.InstanceGeo("eu-central"),
    orm.MigrationRole(orm.MigrationWorker),
)
registerModels(db)
db.Migrate(ctx)
db.StartWorkers(ctx)
<-ctx.Done()                        // kein HTTP-Server — nur Worker
```

App-Instanzen setzen dann `MigrationRole(MigrationNone)` und verzichten optional auf `StartWorkers`, wenn Projektionen ausschließlich von den Worker-Prozessen laufen sollen.

**Geo-verteiltes Cluster (Rollout-Reihenfolge bei Migration):**

1. Neue App-Version (SchemaVersion n+1) regionsweise ausrollen — `Migrate` schaltet auf `expanding`, dann `backfill` (jede Region migriert ihre Daten mit ihren Workern), dann `dual-write`.
2. Alte Instanzen abbauen (Instanzregister leert sich).
3. `FinalizeMigration` — von einem Betriebs-Job oder manuell.

### 9.3 Verhalten im Fehlerfall

- Worker-Ausfall: Lease läuft ab, andere Instanz derselben Region übernimmt am Checkpoint.
- `Append`/CRUD während Migration: jederzeit erlaubt (Online-Migration); Dual-Write übernimmt die Engine.
- Netzsplit zur DB: Operationen liefern Fehler des Pools; Worker pausieren und nehmen nach Reconnect am Checkpoint wieder auf.
- Ein defektes Aggregat (Fehler oder Panik in `Apply`/Upcaster) hält die übrigen nicht auf: Die Projektion überspringt es, meldet es im Log und holt es nach.
- Projektion, Snapshot und Archiv haben je Aggregat eine Frist von 10 s (nicht einstellbar). Läuft sie ab, gilt das wie ein Fehler dieses Aggregats: übersprungen, im Log gemeldet, in wachsenden Abständen bis zu einer Stunde erneut versucht. Die anderen und der Checkpoint laufen weiter. Zurückgestellte Aggregate merkt sich nur die Instanz; der nächste Worker-Start holt sie über den Abgleich nach.

---

## 10. Observability

Observability-APIs zeigen dem **Betreiber** die physische Wahrheit — sie sind die einzige Stelle, an der Backends sich unterscheiden dürfen (auf SQLite erscheint ehrlich eine Region `local` mit einem Worker).

```go
st, err := db.MigrationStatus(ctx)
// st.Phase                        "backfill"
// st.CurrentVersion / TargetVersion
// st.Deferred                     zurückgestellte Änderungen der alten Generation
// st.Geo["eu-central"].Percent    87.3
// st.Geo["eu-central"].Workers    4

h, err := db.Health(ctx)
// h.Instances        lebende Instanzen (Geo, Rolle, App-/Schema-Version, Heartbeat)
// h.Projections      Lag je Projektion/Region (Events hinter dem Log)
// h.Regions          Topologie-Register (Status active/removed)
// h.Indexes          Index-Abgleich: Declared, Pending (Namen), Err
```

Beide liefern reine Datenstrukturen — Anbindung an Logging/Metrics/Health-Endpoints ist Sache der App.

---

## 11. Fehler

Alle Fehler sind mit `errors.Is` prüfbare Sentinel-Werte:

| Fehler | Bedeutung |
|---|---|
| `orm.ErrNotFound` | Datensatz/Aggregat existiert nicht (im Tenant-/Geo-Scope) |
| `orm.ErrNoTenant` | Context ohne Tenant (fail-closed) |
| `orm.ErrUnknownTenant` | Tenant-ID existiert nicht im Register oder ist archiviert |
| `orm.ErrRequiredField` | `required`-Feld nicht gesetzt (Zero-Value beim Insert oder ersten `Append`; leer bei `Update`, `UpdateSet` oder `Append`; leerer Pflichtverweis beim Import) |
| `orm.ErrInvalidReference` | `ref`-Ziel existiert nicht oder gehört zu einem anderen Tenant; Verweise im Kreis bei `InsertMany` |
| `orm.ErrReferenceInUse` | Löschen verweigert: Datensatz wird noch referenziert (`ondelete=restrict`) |
| `orm.ErrInvalidValue` | Wert außerhalb der `enum`-Wertemenge, nicht speicherbar (Abschnitt 5.2), unpassend zum Feldtyp bei `UpdateSet`; gespeicherte Zahl, die beim Lesen nicht in den Feldtyp passt; negatives `Limit`/`Offset`; Text mit NUL-Byte oder ungültigem UTF-8, über den Grenzen für indexierten Text, JSON-Zahlen, `In` und Muster |
| `orm.ErrRequiresTx` | Operation (z. B. `GetForUpdate`) außerhalb einer Transaktion |
| `orm.ErrTenantNotArchived` | `Purge` auf einen nicht archivierten Tenant |
| `orm.ErrTenantNotEmpty` | `Import` in einen aktiven Tenant, der noch Daten hält |
| `orm.ErrImportIncomplete` | Tenant aus einem abgebrochenen Import (Schreiben, `Export` und `Activate`); Strom ohne Schlusszeile |
| `orm.ErrInvalidExport` | Export-Strom ist fehlerhaft, verändert, ohne prüfbare Unterschrift (ohne `orm.AllowUnsigned()`) oder ein Satz ist größer als 64 MiB |
| `orm.ErrTenantBusy` | Für den Tenant läuft schon ein `Import`, `Purge` oder `MoveTenant` (auch bei `Activate`) |
| `orm.ErrExportSchemaMismatch` | Export von einem anderen Schemastand (ohne `AllowSchemaDrift`) |
| `orm.ErrUnknownEventType` | Event-Typ hier nicht deklariert (beim Import auch ohne vollständige Upcaster-Kette); `Migrate` bei gespeicherten Ereignissen unter anderem Präfix (Abschnitt 7.1) |
| `orm.ErrNoGeo` | Mehr-Regionen-Topologie, aber kein Daten-Geo im Context |
| `orm.ErrRegionNotActive` | Genannte Region gehört nicht zur Topologie (`WithGeo`, `ReplicateTo`, `SetGeo`, `MoveTenant`); `RemoveRegion` auf eine nicht registrierte Region |
| `orm.ErrPlacementNotFound` | `Placement(...)` benennt einen Tablespace, den es im Backend nicht gibt |
| `orm.ErrPlacementMismatch` | Partition liegt nicht im deklarierten Tablespace (Umbindung ist Betriebsaktion) |
| `orm.ErrRegionHasData` | `RemoveRegion` auf eine Region, die noch Zeilen hält; `MoveTenant`, wenn nach seinen Durchgängen noch Zeilen außerhalb des Ziels liegen |
| `orm.ErrUniqueConflict` | Unique verletzt (mit Topologie je Region, Abschnitt 3) oder ID gehört einem anderen Tenant; beim Umbau auch eine Zielzeile, die nicht aus der Alt-Zeile stammt |
| `orm.ErrVersionConflict` | Optimistisches Locking: CRUD-`version` oder Aggregat-Version veraltet, auch wenn das Event-Log kürzer oder ersetzt ist |
| `orm.ErrWaitTimeout` | `WaitFor`-Frist abgelaufen, Projektion hing hinterher |
| `orm.ErrSchemaDrift` | Modelle geändert ohne `SchemaVersion`-Erhöhung |
| `orm.ErrMigrationPending` | Operation erfordert abgeschlossene Migration (z. B. `FinalizeMigration` zu früh oder mit offenen Änderungen, Umzug während eines `ReplaceModel`); ein Export, während dessen eine Tabelle umgebaut wurde |
| `orm.ErrUnboundCiphertext` | Verschlüsselter Wert ohne Bindung, wo nur noch gebundene gelten, oder leere Zelle unter `orm.RequireBound()` (Abschnitt 5.5) |
| `orm.ErrIntegrity` | Zeile eines `Verified`-Models wurde außerhalb von ORM++ verändert oder trägt keinen gültigen Prüfwert; ein Primärschlüssel kommt mehrfach vor; Zeilen, die `SealExisting` nicht versiegeln kann |
| `orm.ErrReadOnlyReplica` | Veraltet: wird nie geliefert, es gibt keine lesenden Kopien |

---

## Anhang: Minimal-Beispiel Ende-zu-Ende

```go
package main

import (
    "context"
    orm "gitlab.techeve.de/techeve/orm-plus-plus"
)

type Todo struct {
    ID    orm.ID `orm:"pk"`
    Title string `orm:"index"`
    Done  bool
}

func main() {
    ctx := context.Background()

    db, err := orm.Open(orm.SQLite("./todo.db"))
    if err != nil { panic(err) }
    defer db.Close()

    orm.Register[Todo](db, orm.CRUD())
    if err := db.Migrate(ctx); err != nil { panic(err) }
    db.StartWorkers(ctx)

    ctx = orm.WithTenant(ctx, orm.SingleTenant) // beim Bootstrap angelegter Default-Tenant

    todos := orm.Repo[Todo](db)
    t := &Todo{Title: "ORM++ bauen"}
    _ = todos.Insert(ctx, t)

    open, _ := todos.Query(ctx).Where(orm.Eq("Done", false)).All()
    _ = open
}
```

Dieselbe Datei läuft unverändert gegen `orm.Yugabyte(dsn)` in einem geo-partitionierten Cluster — das ist das Versprechen von ORM++.
