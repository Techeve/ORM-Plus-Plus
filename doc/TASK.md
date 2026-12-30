# TASK.md — Arbeitsstand der Implementierung

Fortschritts-Log für die Umsetzung nach [ROADMAP.md](ROADMAP.md) (Phasen) und [API.md](API.md) (Vertrag).
Nach jedem abgeschlossenen Schritt wird diese Datei aktualisiert und committet — bei Abbruch hier weiterlesen statt das Projekt neu zu scannen.

## Aktueller Schritt

**Phase 7 — `tenants.Import`** (aus einem Anwenderbefund an v1.2.0: „ohne Import ist der Export eine DSGVO-Auskunft, kein Backup"). Abgeschlossen, siehe unten. Davor: **Phase 6 — Geo-Residenz physisch** und **Phase 5** abgeschlossen.

## Phase 7: Sicherung zurückspielen (`tenants.Import`)

| # | Baustein | Status |
|---|---|---|
| 7.1 | `TenantRegistry.Import(ctx, id, r, opts…)` — Strom in Stapeln (`importBatch`), nie ganz im Speicher | ✅ |
| 7.2 | Ersetzen statt Mischen: Ziel leer (`active`) oder `archived`; sonst `ErrTenantNotEmpty`. Marke `ormpp_tenant_imports` macht den Tenant während/nach Abbruch erkennbar unvollständig (`ErrImportIncomplete`), Wiederholen führt zum korrekten Endstand | ✅ |
| 7.3 | Kopfzeile trägt `schema_version` + Modell-Prüfsumme, Schlusszeile `{"type":"end"}` erkennt abgeschnittene Ströme; Ablehnung mit `ErrExportSchemaMismatch`, bewusst zulassen via `AllowSchemaDrift()` | ✅ |
| 7.4 | Verschlüsselte Felder werden mit dem **aktuellen** Schlüssel neu verschlüsselt (Import ist damit nebenbei der Weg für einen Schlüsselwechsel) | ✅ |
| 7.5 | Geo: die Heimatregion des Ziels gewinnt (`WithGeo` Pflicht bei mehreren Regionen, `ErrNoGeo`) — sonst zerstreute jedes Zurückspielen die Daten wieder | ✅ |
| 7.6 | Events ans Ende der Geo-Sequenz der Zielregion; Read-Models aus den importierten Events neu projiziert (`reprojectTenant`, keyset-paginiert) | ✅ |
| 7.7 | Audit-Zeile `tenant-import` in `ormpp_schema_history`; `Purge` teilt sich den Löschpfad (`deleteTenantData`) | ✅ |
| 7.8 | Nachweis: `import_test.go` (Round-Trip inkl. verschlüsseltem Feld, Weiterschreiben mit `WaitFor`, Abbruch + Wiederholung, voller Tenant, fremder Schemastand, Geo-Gegenwart) auf allen drei Backends | ✅ |

### Phase-7-Notizen

- **Der Zustand liegt in einer eigenen Tabelle, nicht im Tenant-Status.** `ormpp_tenants.status` hat einen `CHECK (status IN ('active','archived'))`; um „importing" zu ergänzen, müsste man die Tabelle auf jeder Bestandsanlage umbauen. `ormpp_tenant_imports` ist additiv, und `Get`/`List`/`reload` leiten den Status per LEFT JOIN ab. Der Tenant steht während des Imports zusätzlich auf `archived`, damit auch eine Instanz mit altem Cache nichts durchlässt.
- **Die Schlusszeile ist der eigentliche Abbruch-Nachweis.** Ein an einer Zeilengrenze abgeschnittener JSON-Lines-Strom ist von einem vollständigen sonst nicht zu unterscheiden — ein halb geschriebener Sicherungspunkt sähe beim Zurückspielen aus wie ein ganzer. Nur Exporte ab v1.2.0 tragen sie; ältere sind auf Vollständigkeit nicht prüfbar (und werden ohne `AllowSchemaDrift` ohnehin abgelehnt).
- **Read-Models werden nicht importiert, sondern projiziert.** Sie sind abgeleiteter Zustand; aus den Events neu gebaut sind sie garantiert konsistent, während übernommene Zeilen einen Stand behaupten könnten, den die Events nicht hergeben.
- **Export ist jetzt topologisch sortiert** (`sortedByDeps`), damit der Strom in seiner eigenen Reihenfolge importierbar ist — sonst träfe eine Zeile ihr Referenzziel, bevor es existiert.
- **Ereignisse gehen nicht verloren, dieselbe Mechanik wie beim Umzug:** importierte Events bekommen `seq` am Ende der Zielregion und liegen damit über jedem Checkpoint. Projektionen sehen sie als Nachzügler (at-least-once).

## Phase 6: Geo-Residenz physisch

| # | Baustein | Status |
|---|---|---|
| 6.1 | `Placement` landet in der DDL: `dialect.partitionSQL` bekommt `regionPlacement` statt nackter Namen, Partitionen entstehen mit `TABLESPACE`. Existenz wird vor jeder DDL geprüft (`ErrPlacementNotFound`) — ORM++ legt **keine** Tablespaces an | ✅ |
| 6.2 | `reconcileGeoPartitions` bei **jedem** `Migrate` (nicht nur Erstinstallation): fehlende Regionen bekommen ihre Partition, in der DEFAULT-Partition liegengebliebene Zeilen ziehen mit (`adoptRegionSQL`), idempotent/wiederaufnehmbar. Lease-koordiniert | ✅ |
| 6.3 | Umzugs-API: `db.MoveTenant(ctx, tenant, region)` über alle Modelle (CRUD, ES-Read-Model, Event-Log mit Reseq, Archiv), batchweise + idempotent; `repo.SetGeo` für `GeoScoped` und für ES-Aggregate geöffnet | ✅ |
| 6.4 | Explizite Betriebsoperationen: `db.RemoveRegion` (scheitert mit `ErrRegionHasData`, solange Zeilen da sind), Drift-Meldung `ErrPlacementMismatch` | ✅ |
| 6.5 | Nachweis: `geo_test.go` auf allen drei Backends + `TestGeoResidenzPhysisch` gegen echten Drei-Regionen-Cluster (`docker-compose.geo.yml`, `scripts/geo-tablespaces.sh`) | ✅ |
| 6.6 | **Kernfähigkeit — alle Tabellen:** CRUD- und ES-Read-Model-Tabellen `PARTITION BY LIST (geo)` sobald Topologie deklariert (PK physisch `(pk, geo)`, Partitionen mit Placement) | ✅ |
| 6.7 | Engine-Semantik ohne native FKs auf partitionierte Ziele: `checkRef` (bestand), restrict-Vorprüfung (bestand), **setnull/cascade-Emulation** (rekursiv, restrict-Schutz je Ebene), Cross-Geo-Unique-Vorprüfung (`ErrUniqueConflict`), zweistufiger Upsert (findet umgezogene Datensätze in jeder Region) — topologie-, nicht backend-gebunden | ✅ |
| 6.8 | Archiv partitioniert; Snapshots tragen `geo` (additiv nachgerüstet + Backfill aus dem Event-Log) und sind partitioniert; `MoveTenant`/`SetGeo` ziehen beide mit um | ✅ |
| 6.9 | Bestands-Umbau: `Migrate` überführt unpartitionierte Alt-Tabellen (relkind `r`) selbsttätig in die partitionierte Form — eingehende FKs lösen, Indizes beiseite benennen (`_vorgeo`), rename, Neuanlage, idempotente Kopie, Drop; wiederaufnehmbar, lease-koordiniert | ✅ |

### Phase-6-Notizen

- **`ALTER TABLE … SET TABLESPACE` ist eine Falle** und wird bewusst nicht verwendet. YugabyteDB nimmt es an, meldet „data movement successfully initiated" und schreibt `reltablespace` um — ohne `ysql_beta_feature_tablespace_alteration` bewegen sich die Tablets aber nicht. Der Katalog behauptete dann eine Platzierung, die es nicht gibt, was schlimmer ist als gar nichts. Die Bindung entsteht **nur** beim `CREATE TABLE` der Partition; für Bestandspartitionen im falschen Tablespace meldet `Migrate` `ErrPlacementMismatch`.
- **Adopt-Pfad ohne umschließende Transaktion:** YB sieht das `DELETE` einer noch offenen Transaktion beim `ATTACH PARTITION` nicht und lehnt mit „updated partition constraint for default partition would be violated" ab (nachgemessen). Die Anweisungsfolge ist deshalb einzeln ausgeführt und jede für sich wiederholbar; ein Abbruch hinterlässt die noch nicht angeschlossene Partition, der nächste `Migrate` führt sie zu Ende.
- **Reseq beim Umzug:** `seq` ist pro Geo monoton. Umgezogene Events bekommen neue `seq` am Ende der Zielregion, sonst kollidierten sie mit `ux_<tabelle>_geo_seq`. Projektionen der Zielregion wenden sie als Nachzügler erneut an — at-least-once, idempotent, wie überall sonst auch.
- **CRUD-Partitionierung und der FK-Konflikt (6.6/6.7):** Ein FK auf eine nach `geo` partitionierte Tabelle ist nicht darstellbar — PostgreSQL verlangt für `REFERENCES eltern(id)` ein Unique auf `(id)`, ein Unique auf einer partitionierten Tabelle muss aber den Partitionsschlüssel enthalten (nachgemessen). Die Auflösung: **die Engine ist die Autorität**, der native FK war immer nur Backstop. `checkRef` (Existenz + Tenant) und die restrict-Vorprüfung gab es schon; neu sind setnull/cascade-Emulation, Cross-Geo-Unique-Vorprüfung und der zweistufige Upsert. FKs, die physisch möglich bleiben (Tenant-FK von partitionierter Tabelle auf `ormpp_tenants`, FKs auf GeoGlobal-Ziele), bleiben in der DDL — nachgemessen auf PG und YB, dass FKs *von* partitionierten Tabellen funktionieren, ebenso Zeilen-Trigger auf Parents, `FOR UPDATE`, `ON CONFLICT (pk, geo)` und additive `ALTER` auf Parents.
- **Wettlauf-Restfälle über Partitionsgrenzen** (zwei gleichzeitige Inserts mit gleichem Unique-Wert in verschiedenen Regionen; Insert eines Kinds während der Parent parallel gelöscht wird) sind nicht constraint-durchsetzbar — dieselbe dokumentierte Grenze wie beim ES-Geo-Pinning. Auf SQLite fängt der weiterhin globale physische Index bzw. der native FK diese Fälle zusätzlich.
- **Bestands-Umbau (6.9)** läuft stepwise ohne umschließende Transaktion (YB): rename → Neuanlage → Kopie (NOT EXISTS über den fachlichen Schlüssel) → Drop. Schreibzugriffe treffen ab der Neuanlage die neue Tabelle und gehen nicht verloren; im kurzen Fenster zwischen rename und Neuanlage schlagen Schreiber hart fehl (fail-stop, kein Silent-Loss), Reads während der Kopie können unvollständig sein. Verlorene *Deletes* im Kopierfenster sind theoretisch möglich — Umbau daher in eine ruhige Phase legen. Ein Abbruch wird am Marker `<tabelle>_vorgeo` erkannt und beim nächsten `Migrate` zu Ende geführt.

## Phase-5-Arbeitsplan (ein Commit je Baustein)

| # | Baustein | Status |
|---|---|---|
| 5.1 | Feld-Verschlüsselung: `encrypted`-Tag (AES-256-GCM, BLOB), `orm.Encryption`/`KeyProvider`/`StaticKey`, Key-ID im Ciphertext (lazy Rotation), nicht filter-/sortierbar, `UpdateSet` engine-seitig; v1: CRUD-Modelle (ES abgelehnt, folgt) | ✅ |
| 5.2 | `Tenants().Export` — DSGVO-Auszug als JSON Lines: Kopfzeile + Zeilen aller tenant-gebundenen Modelle, ES-Events als CloudEvents-1.0-JSON (Hot + Archiv), Snapshots; encrypted-Felder entschlüsselt; archivierte Tenants exportierbar | ✅ |
| 5.3 | `Tenants().Purge` — physisches Löschen über alle tenant-gebundenen Tabellen, Event-Logs, Archive, Snapshots und Alt-Tabellen laufender Migrationen; FK-sichere Reihenfolge (umgekehrte Topo-Sortierung); nur archivierte Tenants; atomar; auditiert in `ormpp_schema_history`; Tenant-Zeile + Cache entfernt | ✅ |
| 5.4 | `MigrationStatus`/`Health` — Phase/Versionen/Fortschritt+Worker je Region; Instanzregister (Alive via TTL), Projektions-/View-Rückstand je Geo, Topologie-Status (SQLite: ehrlich eine Region `local`) | ✅ |
| 5.5 | `SetGeo` + GeoFlexible-Metadaten: implizite `geo_replicas`-Spalte (JSON, `"*"` = ReplicateAll), Insert übernimmt `ReplicateTo`/`ReplicateAll` aus dem Context, `SetGeo` verlegt Heimat + Replikate (validiert, tenant-gescoped) | ✅ |

## Phase-5-Notizen

- **Standalone-Worker-Modus** braucht keinen eigenen Code: gleiches Binary-Muster, Instanz ruft `Open` (mit `InstanceGeo`/`MigrationRole`), `registerModels`, `Migrate`, `StartWorkers` und bedient keinen HTTP-Verkehr — die Aufgaben-Leases verteilen die Arbeit (API.md §9.2 galt schon, jetzt durch Lease-Koordination real).
- **GeoFlexible physisch:** Auf kollabierten Backends sind Heimat/Replikate Platzierungs-Metadaten; die echte Replikat-Verteilung (YB-Placement, Trigger-Fanout) ist Stufe 2 — die API und die Daten sind dafür vorbereitet.
- **encrypted auf ES-Modellen** (Payloads/Snapshots) bewusst auf später verschoben — Migrate lehnt sauber ab (API.md §5.5).

## Vor dem Release (v1.0-Tag)

- ~~Lizenzentscheidung~~ ✅ **Apache 2.0**, © Techeve (LICENSE + NOTICE im Repo-Root) — Patentklausel und NOTICE-Attribution passend für eine kommerziell einbettbare Infrastruktur-Library.
- ~~Lasttests~~ ✅ Benchmark-Harness `examples/bench`: Append-Durchsatz, Projektions-Aufholzeit und alle CRUD-Pfade gegen alle drei Backends, Bericht als JSON + Go-Benchmark-Format (benchstat) — inkl. **Roh-SQL-Baseline** (identische Statements direkt über den Treiber), die den ORM-Overhead pro Messreihe ausweist. Offen bleibt Fehlerinjektion (Worker-Ausfall mitten in Migration/Projektion) und ein Lauf gegen einen echten YB-Cluster (Docker-Single-Node misst Konsens-Overhead ohne Skalierungsvorteil).

## Performance-Reserven — umgesetzt ✅ (Beleg: CI-Bench Job 492 → 520, konstante Runner-Hardware)

1. ✅ **SQL-Gerüste pro Model gecacht** (`buildSQL` bei resolve): INSERT/SELECT/UPDATE/UPSERT/DELETE, Referenz- und restrict-Prüfstatements — kein `fmt.Sprintf` mehr im Hot Path.
2. ✅ **Prepared-Statement-Reuse in `InsertMany`**: einmal `Prepare` pro Chunk-Tx, dann nur `Exec`.
3. ✅ **Append-Fastpath**: Log-Spitze + Geo-Sequenz in EINEM Statement (nur das erste Event eines Aggregats braucht die zweite Abfrage), Append-Statements in `compileES` vorgebaut, CloudEvent-Envelope-Bau nur bei aktiven Watch-Abonnenten.

Gemessene Wirkung (Runner, scale=300):

| Messreihe | vorher | nachher | Overhead vs. roh |
|---|---|---|---|
| InsertMany (SQLite, Zeilen/s) | 33.100 | **65.000 (2,0×)** | +122 % → **+11 %** |
| Get per ID (PostgreSQL) | 112 µs | **88 µs (−21 %)** | +34 % → +5 % |
| ES Append (PostgreSQL) | 872 µs | 812 µs (−7 %) | +16 % → **+4 %** |
| ES Load (PostgreSQL) | 255 µs | 214 µs (−16 %) | — |

Der verbleibende Append-Abstand auf SQLite (~+74 % vs. roh) ist echte Engine-Arbeit (Apply, Validierung, Payload-Marshal, Worker-Wake) bei einem Pfad, den auf Server-Backends ohnehin der Roundtrip dominiert. Keine Regressionen (Suite grün auf allen drei Backends). Methodik-Notiz: lokale Messungen auf der Entwicklermaschine waren zu verrauscht (±25–80 %) — belastbare Deltas kommen vom manuellen CI-Bench-Job.

## Performance-Runde 2 ✅ (Beleg: CI-Bench Job 520 → 582)

Vier weitere Commits nach v1.0.0:

1. **Kompilierte Kodierungsarten (`decKind`)**: encode/decode entscheiden pro Feld über ein beim Registrieren gesetztes Enum statt pro Zeile per Interface-Boxing; Scan-Puffer werden pro Abfrage statt pro Zeile alloziert; Get/Update/Delete laufen über den schlanken `tenantScope` ohne unnötige Geo-Auflösung.
2. **SQLite-Lese-Pool** (die seit Phase 1 notierte Optimierung): WAL erlaubt viele Leser neben dem einen Schreiber; alle Reads außerhalb von Transaktionen (Worker-Scans, Load/History/Stream, WaitFor-Polling, Observability, Export) laufen über einen eigenen query_only-Pool.
3. **Lease-Memoization**: Der Halter erneuert Aufgaben-Leases erst nach TTL/2 statt pro Worker-Durchlauf — eine Erneuerung ist eine Schreib-Tx (fsync) und konkurrierte sonst mit Appends.
4. **Wake-Debounce (15 ms)**: Der Worker koalesziert Append-Bursts, damit EINE Projektions-Transaktion viele Events abdeckt statt ein fsync zwischen je zwei Appends.

Overhead vs. Roh-SQL (innerhalb desselben Laufs gemessen — die robuste Metrik; Runner-Grundlast driftet zwischen Läufen):

| Messreihe | v1.0.0 | jetzt |
|---|---|---|
| Insert einzeln (SQLite / PG) | +7,6 % / +11,2 % | **+3,3 % / +3,5 %** |
| Query mit Index (SQLite) | +9,0 % | **−2,0 %** |
| Update / UpdateSet (PG) | +0,9 % / +4,3 % | +2,6 % / **+2,5 %** |
| ES Append (PG / YB) | +3,9 % / −1,1 % | +4,3 % / −7,8 % |
| ES Append (SQLite) | +74 % | **+48 %** |
| Get per ID (SQLite) | +43 % | +33 % |

**Ehrliche Grenze:** Die verbleibenden Abstände sind kein toter Overhead. Get-per-ID auf SQLite (+33 %) ist Dekodier-Arbeit, die die Roh-Baseline schlicht nicht leistet (JSON-Unmarshal, RFC3339-Parsing, UUID-Parsing ins Struct) — die App müsste sie sonst selbst tun. Der Append-Rest auf SQLite ist Apply-Faltung, Validierung, Payload-Marshal plus bewusste Nebenläufigkeit (der Worker projiziert parallel — auf Server-Backends kostenlos, auf SQLites einem Schreiber prinzipbedingt sichtbar). Einzelwerte einzelner Läufe (n=1) streuen ±15 %; YugabyteDB-Overheads streuen konsensbedingt am stärksten und liegen im Mittel bei ±10 %.
- ~~Beispielprojekt~~ ✅ `examples/demo` (Mini-DNS-Muster, zwei App-Generationen, jede Fähigkeit einmal, durchkommentiert; `go run ./examples/demo`).
- Release: Git-Tag `v1.0.0` → CI erzeugt Changelog + GitLab-Release.

## Phase-4b-Arbeitsplan (Reihenfolge)

| # | Schritt | Status |
|---|---|---|
| 4b.1 | Native `PARTITION BY LIST (geo)` der Event-Tabellen auf PG/YB: Partition je deklarierter Region + DEFAULT-Partition, additiv bei neuen Regionen; PK enthält dort `geo` (Partitionierungs-Anforderung); SQLite kollabiert unverändert | ✅ |
| 4b.2 | Aggregat-Geo-Pinning: Daten-Geo klebt ab dem ersten Event am Aggregat — Folge-Appends schreiben in die Heimat-Partition, unabhängig vom Context-Geo | ✅ |
| 4b.3 | Archivierung: `<t>_events_archive`-Nebentabelle, Archiv-Worker (Grenze: zweitjüngster Snapshot UND Projektions-Checkpoint, batchweise, idempotent) | ✅ |
| 4b.4 | Transparente Union-Reads (Hot + Archiv) für History, AtVersion/AtTime unterhalb der Snapshots, Stream/Watch-Replay, Reaktoren/RebuildView, eventGeos | ✅ |
| 4b.5 | Worker-Leases: Projektion+Snapshot+Archiv je Model, je View, Dual-Write-Drain — clusterweit eine Instanz, sticky, TTL-Failover, sofortige Freigabe bei Close | ✅ |
| 4b.6 | `ormpp_geo_regions`: Topologie-Register (Name, Status, Placement) bei Migrate persistiert | ✅ |
| 4b.7 | Verhaltenstests: Archiv-Transparenz, Geo-Pinning, Lease-Koordination (backend-neutral) | ✅ |

## Phase-4b-Notizen (Entscheidungen & bewusste Grenzen)

- **Schema-Änderung (dokumentiert wie abgesprochen):** Auf PG/YB ist der Event-PK `(aggregate_id, aggregate_seq, geo)` — Partitionstabellen verlangen den Partition-Key im PK. Die globale Eindeutigkeit von `(aggregate_id, aggregate_seq)` sichert das Geo-Pinning (ein Aggregat lebt in genau einer Region); der theoretische Rest-Fall — zwei Prozesse erzeugen zeitgleich dasselbe frische Aggregat mit unterschiedlichem Geo — ist über Partitionsgrenzen nicht constraint-durchsetzbar (bekannte Partitionierungs-Grenze, ROADMAP-Risiko notiert).
- **API-Verhalten präzisiert (API.md §7.2):** `WithGeo` bestimmt die Heimatregion bei der Entstehung; danach klebt sie am Aggregat.
- **Archiv als Nebentabelle auf allen Backends** (verhaltensgleich, SQL-abfragbar). Die ROADMAP-Optimierung „Seq-Range-Partition abhängen statt kopieren" (PG/YB) setzt Sub-Partitionierung RANGE(seq) voraus — als spätere Optimierung notiert, Semantik ändert sich dadurch nicht.
- **Archiv-Grenze doppelt gesichert:** nur Events ≤ zweitjüngster Snapshot UND ≤ Projektions-Checkpoint des jeweiligen Geos. Read-Model und Normal-Load lesen dadurch nie ins Archiv; Reaktoren/Rebuilds/Zeitreisen lesen Union.
- **Worker-Leases sticky:** Halter erneuert pro Durchlauf (TTL 15 s); `Close` löscht die Leases der Instanz ⇒ sofortiger Failover. Regionale Zuordnung der Leases („Worker derselben Region") folgt mit der Geo-Replikation (Phase 5/Stufe 2).
- **YugabyteDB Smart Driver bewusst nicht verwendet:** `github.com/yugabyte/pgx` (Fork) bringt Cluster-aware Connection-Load-Balancing (`load_balance`, `topology_keys`), keine schnellere Query-Ausführung. Für v1 reicht jackc/pgx + Multi-Host-DSN/LB; der Fork hinkt Upstream hinterher. Da `orm.Yugabyte` den Treiber kapselt, ist ein späterer Wechsel ein interner Drop-in ohne API-Änderung. Entscheidung dokumentiert, Re-Evaluation bei Multi-Node-Betrieb (Phase 5/Stufe 2).
- **`ormpp_geo_regions`-Lebenszyklus** (bootstrapping → active → draining → removed) ist angelegt, aber noch ohne Zustandsmaschine — deklarierte Regionen sind sofort `active`; Nachreplikation/Draining kommt mit GeoGlobal/GeoFlexible (Phase 5/Stufe 2).

## Phase-4-Arbeitsplan (Reihenfolge)

| # | Schritt | Status |
|---|---|---|
| 4.1 | pgx-Treiber (`orm.Postgres`, `orm.Yugabyte` über PG-Wire), Ping bei Open, Pool-Defaults | ✅ |
| 4.2 | Dialekt-Erweiterung: `rebind` (?→$n), `columnType`/`zeroLiteral` (BIGINT/JSONB/BYTEA/DOUBLE), `autoPK`, `limitAll`, `forUpdate`, Trigger-DDL | ✅ |
| 4.3 | Alle Engine-Statements durch den Rebind-Wrapper (`dialq`) geroutet — ein Codepfad, zwei Platzhalter-Stile | ✅ |
| 4.4 | `GetForUpdate` nativ (`SELECT … FOR UPDATE` auf PG/YB; SQLite emuliert weiter) | ✅ |
| 4.5 | Append unter echter Nebenläufigkeit: PK-Verletzung → `ErrVersionConflict`, Geo-Sequenz kollisionsfrei vergeben (Advisory-Sperre) | ✅ |
| 4.6 | Dual-Write-Trigger auf PG/YB als plpgsql-Funktion + Zeilen-Trigger | ✅ |
| 4.7 | Test-Matrix: `ORMPP_TEST_BACKEND`/`ORMPP_TEST_DSN`, Schema-pro-Test-Isolation (search_path), docker-compose.yml, CI-Jobs test-postgres/test-yugabyte | ✅ |

## Phase-4-Notizen (Entscheidungen & bewusste Grenzen)

- **Neue Dependency `github.com/jackc/pgx/v5`** (stdlib-Modus) — laut ROADMAP Phase 4 vorgesehen.
- **Speicherformate bleiben backend-neutral**: IDs/Zeit als TEXT, bool als BIGINT (0/1), `json`-Tag als JSONB auf PG/YB (TEXT auf SQLite) — Verhalten identisch, decodeField versteht beides.
- **Platzhalter-Strategie:** Engine schreibt überall `?`; `dialq` rebindet pro Dialekt ($n auf PG/YB). String-Literale bleiben unangetastet.
- **Offen (Phase 4b):** native `PARTITION BY LIST (geo)` der Event-Tabellen (erfordert Partition-Key im PK — Schemaänderung), Archiv-Partitionen/-Nebentabellen, `ormpp_geo_regions`-Lebenszyklus, Leases für Projektions-Worker über Instanzen hinweg (`FOR UPDATE SKIP LOCKED`-Optimierung), Typ-Wörterbuch-Registrierung unter paralleler Migration mehrerer Instanzen.
- **Poison-Rows in der Nachlauf-Queue** werden zurückgestellt (Phase-3-Notizen); `MigrationStatus`/`Health` sind seit Phase 5 da.
- **Geo-Sequenz: sperren statt wiederholen** (nachgezogen 2026-08-17). Die
  Vergabe lief als `MAX(seq)+1`; kollidierten zwei parallele Appends, sollte ein
  Retry es richten. Der trug zweimal nicht: (1) Die Erkennung prüfte den
  Indexnamen der Elterntabelle, bei Geo-Partitionierung meldet PG/YB aber den
  der **Partition** (`…_geo_default_geo_seq_idx`) — dasselbe galt für die
  `_pkey`-Einstufung und damit für `ErrVersionConflict`. (2) Innerhalb einer
  **Aufrufer-Transaktion** wird grundsätzlich nicht wiederholt, weil ORM++ eine
  fremde Transaktion nicht neu starten darf — der Fehler schlug durch.
  Beides zusammen hieß: Auf SQLite lief App-Code, der auf PG/YB scheiterte —
  ein Bruch der Verhaltensgleichheit. Die Vergabe ist jetzt per
  `pg_advisory_xact_lock` auf (Tabelle, Geo) serialisiert und damit
  kollisionsfrei; SQLite serialisiert ohnehin über den Single-Writer.
- **Advisory-Sperren gibt es nicht überall** (nachgezogen 2026-09-03).
  YugabyteDB bis 2024.2 (die LTS-Reihe der DNS-Editor-Cloud) meldet
  `pg_advisory_xact_lock` als „not yet implemented" — und bricht damit die
  laufende Transaktion ab, jeder Append wäre gescheitert. Der Dialekt prüft
  das einmal beim Verbinden; ohne Sperre bleibt es beim Wettlauf mit
  Erkennung und Wiederholung (Unique-Index **und** SQLSTATE 40001, den YB
  unter Snapshot-Isolation statt der Unique-Verletzung meldet). Grenze:
  in einer Aufrufer-Transaktion kann dort eine Kollision durchschlagen —
  `TestConcurrentAppendsInCallerTx` überspringt solche Backends und sagt es.
- **Read-Model beim Append, Nachprojektion beim Worker-Start** (2026-09-03).
  Anlass: In der DNS-Editor-Beta standen vier Aggregate im Event-Log, aber
  nie im Read-Model — der Worker (Lease auf einem anderen Knoten) hatte
  seinen Checkpoint darüber hinweggeschoben; die genaue Ursache ließ sich
  nicht mehr rekonstruieren. Zwei Konsequenzen, unabhängig von der Ursache:
  `Append` schreibt die Read-Model-Zeile in derselben Transaktion (der
  Zustand liegt nach Apply im Speicher, es kostet einen Upsert), damit ist
  das Read-Model ab Commit auf jedem Knoten konsistent und `WaitFor` auf die
  eigene Position kehrt sofort zurück (vorher bis zu 5 s Warten auf einen
  fremden Worker — auf der Beta regelmäßig `ErrWaitTimeout`). Der Upsert
  ist **nur vorwärts** (`aggregate_seq`), damit ein Worker, der zu seiner
  Lesezeit faltet, keinen neueren Stand überschreibt. Und der Worker holt
  beim ersten Durchlauf je Model nach, was im Hot-Log steht und im
  Read-Model fehlt oder zurückliegt (`reconcileProjection`) — ein
  Sicherheitsnetz, das auch den Bestandsschaden repariert.

## Phase-3-Arbeitsplan (Reihenfolge)

| # | Schritt | Status |
|---|---|---|
| 3.1 | Instanzregister `ormpp_instances`: Registrierung bei Migrate, Heartbeat im Worker, Abmeldung bei Close, TTL-Lebendprüfung | ✅ |
| 3.2 | Leases mit Fencing-Token (`ormpp_leases`): acquire/renew/release, Ablauf-Übernahme; Migrations-Leader läuft darüber | ✅ |
| 3.3 | Zustandsmaschine in `ormpp_schema_state` (current/target/phase) + Audit `ormpp_schema_history`: idle → expanding → backfill → dual-write → finalizing → idle | ✅ |
| 3.4 | `MigrationTo`-Schritte: `ReplaceModel[Old,New]` (V-Suffix-Konvention, Scratch-Plan fürs Alt-Struct, Identitäts-/Scope-Erhalt) und `BatchScript` (Checkpoint-API auf `Batch`) | ✅ |
| 3.5 | Backfill: batchweise, checkpointed (`ormpp_migration_progress`), drosselbar (`MigrationPlan`: BatchSize, `RowsPerSecond`), wiederaufnehmbar nach Absturz | ✅ |
| 3.6 | Dual-Write-Nachlauf: Trigger auf Alt-Tabellen → `ormpp_dualwrite_queue`, Drain im Worker (jeder Eintrag einmal); Alt-Instanz-Schreibvorgänge landen laufend in der neuen Struktur | ✅ |
| 3.7 | `FinalizeMigration`: verweigert bei lebender Alt-Instanz (`ErrMigrationPending`), leert die Queue, droppt Alt-Tabellen und aus dem Struct entfernte deprecated-Spalten, Zustand → idle | ✅ |
| 3.8 | `ormpp_deprecated`: Markierung bei expanding; Spalten fallen erst, wenn das Feld aus dem Struct entfernt ist (nächste Contract-Runde) | ✅ |
| 3.9 | Verhaltens-Testsuite Phase 3 (`migration_test.go`, 5 Tests) — inkl. Meilenstein: zwei App-Generationen gleichzeitig gegen dieselbe DB durch eine komplette Expand/Contract-Migration | ✅ |

## Phase-3-Notizen (Entscheidungen & bewusste Grenzen)

- **Neue Dateien:** `instances.go` (Instanzregister + Leases), `migration.go` (Deklarations-API: `MigrationPlan`, `ReplaceModel`, `BatchScript`, Fortschritt), `migrator.go` (Zustandsmaschine, Backfill, Trigger, Drain, Finalize); Tests in `migration_test.go`.
- **`Migrate(ctx, plan ...MigrationPlan)`** — optionale Plan-Parameter laut API.md §8.2; `WorkersPerGeo` ist auf SQLite informativ (eine Region, ein Worker — gleiche Mechanik).
- **V-Suffix-Konvention:** `ReplaceModel[CustomerV1, Account]` liest die Tabelle des früheren Models `Customer` — Suffix `V<n>` wird bei der Tabellen-Ableitung gestrichen.
- **Dual-Write ist v1 einseitig:** Alt-Instanz → neue Struktur (Trigger + Queue + Drain). Die Rückrichtung (neue Instanz schreibt zusätzlich alt) bräuchte eine Rück-Transformation; als optionale `ReplaceModel`-Erweiterung notiert (sonst Echo-/Konfliktproblematik). API.md §8.2 entsprechend präzisiert.
- **Trigger-DDL ist SQLite-Syntax** (`strftime`); wandert in Phase 4 hinter das Dialekt-Interface (PG: Trigger-Funktion, YB: eingeschränkte Trigger → ggf. Outbox-Fallback).
- **Instanzregistrierung bei `Migrate`** (nicht bei `Open`): die deklarierte SchemaVersion steht erst nach `SchemaVersion(db, n)` fest. TTL 60 s, Heartbeat alle 5 s im Worker.
- **Kein `target_checksum`:** Ändert jemand Modelle erneut, während dual-write läuft (gleiches Ziel, andere Checksum), wird das nicht erkannt — erst wieder nach Finalize. Notiert für Phase 5-Härtung.
- **Backfill-Reihenfolge = Deklarationsreihenfolge** der Schritte; bei Referenzen zwischen ersetzten Modellen Schritte in Abhängigkeitsreihenfolge deklarieren.
- **Poison-Rows in der Nachlauf-Queue** halten den Drain nicht auf: Ein Eintrag, der an seinen Daten scheitert, wird mit Fehlertext zurückgestellt und mit wachsendem Abstand wiederholt; nur spätere Einträge derselben Zeile warten. `MigrationStatus.Deferred` zählt sie, `FinalizeMigration` verlangt eine leere Queue.
- **`ReplaceModel` setzt tenant-gebundene CRUD-Modelle voraus** (Alt- und Neu-Seite gleich gebunden); TenantFree-Umbauten laufen über `BatchScript`.

## Phase-2-Arbeitsplan (Reihenfolge)

| # | Schritt | Status |
|---|---|---|
| 2.1 | Event-Deklaration: `orm.Events`/`orm.E`/`orm.V`, ES-Validierung in der Registry (Aggregate-Einbettung, Apply, keine pk/id-Kollision) | ✅ |
| 2.2 | Physisches Schema: Read-Model (implizite `id` + `aggregate_seq`), `<t>_events` (PK aggregate_id+seq, Unique geo+seq), `<t>_snapshots`; Systemtabellen `ormpp_event_types`, `ormpp_checkpoints` | ✅ |
| 2.3 | `orm.Aggregate`: `New`/`Load`/`Append` (atomar, optimistisch, auch in Tx), `Refresh`, `AtVersion`/`AtTime`, `History` | ✅ |
| 2.4 | Typ-Wörterbuch + Upcaster: `orm.Upcast`, Ketten-Validierung bei `Migrate` (Startfehler statt Lesefehler) | ✅ |
| 2.5 | Projektions-Runtime: Worker (`StartWorkers`), Checkpoints je (Consumer, Geo), Read-Model-Upsert, `RebuildProjection` | ✅ |
| 2.6 | Trigger-Kette: `OnEvent` (persistent, at-least-once, transaktionaler Checkpoint, `orm.Named`), `RebuildView`, `Watch` (flüchtiger Live-Hub), `Stream` | ✅ |
| 2.7 | Read-your-writes: `orm.Position` (Cursor-Vektor je Geo), `WaitFor` an `Load`/`Refresh` (`ErrWaitTimeout`) | ✅ |
| 2.8 | Snapshots: asynchron im Worker, `SnapshotEvery`/`SnapshotMaxAge`/`SnapshotKeepLast`/`SnapshotDisabled`, `SnapshotMarshal`/`SnapshotUnmarshal`-Opt-in, Laden = Snapshot + Restevents | ✅ |
| 2.9 | Verhaltens-Testsuite Phase 2 (`es_test.go`, 12 Tests) | ✅ |

## Phase-2-Notizen (Entscheidungen & bewusste Grenzen)

- **Neue Dateien:** `event.go` (Event/CloudEvent/Position/Deklarationen/Typ-Wörterbuch), `aggregate.go` (Aggregate, New/Load/Append/Refresh/AtVersion/AtTime/History), `upcast.go`, `projection.go` (Worker/Checkpoints/OnEvent/Snapshots/Rebuild/WaitFor), `stream.go` (Stream/Watch/Live-Hub), Tests in `es_test.go`.
- **Load faltet immer autoritativ** (Snapshot + Restevents durch `Apply`) — es hängt nie hinter dem Log. `WaitFor` betrifft die eingebaute **Projektion** (Read-Model für den Query-Builder).
- **Append-Konfliktprüfung:** Konflikt, wenn die Log-Spitze **über** der geladenen Version liegt; kleiner ist erlaubt (Events vor dem Snapshot archiviert). Duplikate verhindert der PK `(aggregate_id, aggregate_seq)`.
- **Apply läuft innerhalb der Append-Transaktion**: Apply-Fehler rollen die Events zurück; der In-Memory-Zustand ist danach stale → `Refresh`.
- **Query-Ergebnisse auf ES-Modellen** sind Aggregat-verdrahtet (id/aggregate_seq werden mitselektiert): `Append` auf einem Query-Treffer funktioniert, kann aber bei nachhängender Projektion `ErrVersionConflict` liefern → `Refresh` oder `Load`.
- **Kein FK von CRUD-Tabellen auf ES-Read-Models** — deren Zeilen sind rebuildbare Artefakte (`RebuildProjection` löscht sie temporär); Referenz-Prüfung läuft engine-seitig gegen das Read-Model.
- **Event-Deklarationen sind nicht Teil der Schema-Checksum** — Event-Evolution läuft über Upcaster, nicht über `SchemaVersion` (kein Drift-Fehler bei neuer Event-Version).
- **CloudEvents-Typ-Präfix:** Default ist der Package-Pfad des Models mit `/`→`.` (überschreibbar via `orm.EventTypePrefix`).
- **Worker:** ein Goroutine-Loop pro Instanz (200-ms-Tick + Wake-Signal nach Append), verarbeitet Projektionen → Reaktoren → Snapshots; Fehler werden geschluckt und im nächsten Durchlauf erneut versucht (Checkpoints bleiben stehen — at-least-once). Lease-Koordination für Mehrinstanz-Betrieb kommt mit Phase 3/4.
- **Bewusste Auslassungen:** keine zstd-Kompression der Snapshots (keine neue Dependency; Feld ist BLOB, Kompression kann später dazu), keine Archiv-Nebentabellen (Phase 4), `ondelete`-Aktionen auf ES-Ziele lösen noch kein Lösch-Event aus (Phase 3), Worker-Fehler sind nicht beobachtbar (Observability-API kommt in Phase 5), `Watch` ohne Tenant im Context liefert einen sofort geschlossenen Kanal (Signatur hat keinen Fehlerkanal — fail-closed).

## Phase-1-Arbeitsplan (Reihenfolge)

| # | Schritt | Status |
|---|---|---|
| 1.1 | Grundgerüst: `orm.ID` (UUIDv7), Sentinel-Fehler, `WithTenant`/`WithGeo`, Options-Typen | ✅ |
| 1.2 | Model-Registry: Tag-Parsing, Validierung, kompilierter Mapping-Plan | ✅ |
| 1.3 | SQLite-Treiber (modernc.org/sqlite, WAL, FK an, txlock=immediate) + Dialekt-Interface | ✅ |
| 1.4 | Schema-Planner: DDL-Generierung, Systemtabellen, Bootstrap + additiver Diff, Checksum/Drift | ✅ |
| 1.5 | Tenant-Register: `db.Tenants()` (Create/Get/List/Archive), SingleTenant-Seed, Insert-Verifikations-Cache | ✅ |
| 1.6 | CRUD-Repository: Insert/InsertMany/Get/GetForUpdate/Update/Upsert/Delete + Feld-Constraints (required/enum/default/immutable/ref) | ✅ |
| 1.7 | Query-Builder: Cond-Baum, All/Iter/First/Count/Exists/UpdateSet/Delete | ✅ |
| 1.8 | Transaktionen (`db.Tx`), Topologie-Registrierung (Namensvalidierung, physisch kollabiert) | ✅ |
| 1.9 | Verhaltens-Testsuite Phase 1 (läuft später unverändert gegen PG/YB) | ✅ (17 Tests) |

## Erledigt

- Phase 0 komplett: Repo, CI (Test/Lint/Changelog-Release), Branch-Schutz, API.md, ROADMAP.md.
- **Phase 1 komplett** (Dateien: `id.go`, `errors.go`, `context.go`, `options.go`, `registry.go`, `driver.go`, `sqlite.go`, `db.go`, `schema.go`, `values.go`, `tenants.go`, `repo.go`, `query.go`, `migration.go`; Tests: `crud_test.go`):
  - Registry kompiliert Mapping-Pläne beim Registrieren (keine Reflection-Iteration im Hot Path über Tags), Referenzauflösung + Topo-Sortierung für FK-DDL bei `Migrate`.
  - `Migrate`: Systemtabellen (`ormpp_schema_state`, `ormpp_tenants`), SingleTenant-Seed, Checksum-Drift-Prüfung (`ErrSchemaDrift`), additiver Diff (neue Tabellen + `ALTER TABLE ADD COLUMN`).
  - Tenant-Regeln umgesetzt: Insert-Verifikation via Cache (`ErrUnknownTenant`, archiviert blockiert), write-once (nie im UPDATE), Scope in jeder Operation inkl. per-ID (fremder Tenant ⇒ `ErrNotFound`), `TenantFree`-Modelle.
  - Constraints: required/enum/default/immutable, `ref=` mit Engine-Prüfung + FK (`ondelete` restrict/cascade/setnull), Composite `Unique`/`Index` (Unique bezieht tenant_id ein).
  - Optimistisches Locking (`version`-Tag, `ErrVersionConflict` mit Existenz-Nachprüfung), `GetForUpdate` (`ErrRequiresTx`), `InsertMany` atomar/`Chunked`, `UpdateSet`/`Delete` mengenbasiert, `Iter()`-Streaming.
  - Topologie: `Topology`/`Region`/`Placement` registriert Regionen; Daten-Geo-Validierung (`ErrRegionNotActive`, `ErrNoGeo` bei Mehr-Regionen ohne Geo); physisch kollabiert alles auf die eine SQLite-Datei (Geo-Spalte speichert das deklarierte Daten-Geo; Reads filtern nur im Heimat-Kontext auf Geo, siehe docs/guides/geo.md).

## Bewusste Phase-1-Auslassungen (kommen laut Roadmap später)

- Event Sourcing komplett (Phase 2): `orm.EventSourced()` wird registriert, aber `Migrate` lehnt mit klarer Fehlermeldung ab.
- Migrations-Zustandsmaschine/Dual-Write/Backfill (Phase 3): v1-`Migrate` kann Bootstrap + additiven Diff; `MigrationTo`-Schritte werden gespeichert, aber noch nicht ausgeführt; `FinalizeMigration` ⇒ Fehler „Phase 3".
- Postgres/Yugabyte-Treiber (Phase 4): `orm.Postgres`/`orm.Yugabyte` existieren, `Open` liefert klaren Fehler.
- `encrypted`-Tag, `Tenants().Export/Purge`, `SetGeo`, GeoGlobal/GeoFlexible-Mechanik, `MigrationStatus`/`Health`, Worker/Leases (`StartWorkers` = No-op): Stubs mit klarem Fehler bzw. dokumentiertem No-op.
- `ondelete=cascade/setnull`: DDL-seitig (FK) umgesetzt; engine-seitige Vor-Prüfung nur für `restrict`.

## Implementierungs-Notizen (Konventionen)

- Paket: alles im Root-Package `orm` (Import-Pfad laut API.md); Interna klein gehalten, später ggf. `internal/`.
- Tabellennamen: snake_case des Struct-Namens (`ProviderAccount` → `provider_account`); Spalten: snake_case des Feldnamens mit Akronym-Behandlung (`APIKey` → `api_key`).
- Implizite Spalten: `tenant_id TEXT NOT NULL` (außer TenantFree), `geo TEXT NOT NULL DEFAULT 'local'`. Reads filtern auf Tenant; auf Geo nur im Heimat-Kontext (Partitionsbeschneidung, kein Sicherheits-Scope).
- Unique-Constraints beziehen `tenant_id` automatisch ein (Eindeutigkeit pro Tenant).
- Zeit als TEXT (RFC3339Nano), IDs als TEXT (UUID-String), bool als INTEGER, `json`-Tag als TEXT.
- UUIDv7 selbst implementiert (crypto/rand) — keine Abhängigkeit auf uuid-Lib; einzige externe Dependency: modernc.org/sqlite (CGO-frei).
- SQLite-Pool: MaxOpenConns=1 (Serialisierung; getrennter Lese-Pool ist eine spätere Optimierung).
- `Register` sammelt Fehler; sie schlagen gesammelt bei `db.Migrate` fehl (Register hat laut API keinen Fehler-Rückgabewert).
- Update mit 0 betroffenen Zeilen: Existenz-Nachprüfung entscheidet `ErrVersionConflict` vs. `ErrNotFound`.

## Probleme / offene Fragen

- (leer)
