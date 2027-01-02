# AGENTS.md — Kontextdokument für AI-Agenten

Dieses Dokument gibt jedem AI-Agenten alle notwendigen Informationen, um sofort und
korrekt auf diesem Projekt arbeiten zu können. Vor dem ersten Tool-Call hier lesen.

## 1. Projekt auf einen Blick

**Name:** ORM++
**Import-Pfad:** `gitlab.techeve.de/techeve/orm-plus-plus`
**Go-Version:** 1.26
**Status:** Phasen 1–5 abgeschlossen ✅ — die komplette v1-API ist implementiert, keine Stubs mehr. 48 Tests laufen backend-identisch auf SQLite, PostgreSQL und YugabyteDB. Vor dem v1.0-Tag: Lizenz, Lasttests, Beispielprojekt (doc/TASK.md „Vor dem Release").

ORM++ ist eine Go-Library für model-first Persistenz: klassisches ORM-Mapping **plus**
Event Sourcing, Projektionen, Snapshots und Expand/Contract-Migrationen — optimiert für
SQLite (Demo/Test), PostgreSQL (On-Prem) und YugabyteDB (geo-distributed).
Die konsumierende Anwendung deklariert Go-Structs, schreibt **kein SQL** und kennt keine
DB-Details.

## 2. Spezifikationsdokumente

| Dokument | Zweck |
|---|---|
| [doc/API.md](doc/API.md) | Vollständige öffentliche API-Spezifikation — **Implementierungsvertrag**. Abweichungen in der Implementierung sind Fehler oder müssen hier nachgezogen werden. |
| [doc/ROADMAP.md](doc/ROADMAP.md) | Architektur-Entscheidungen, physisches Schema, 6-Phasen-Plan, Risiken. |
| [doc/TASK.md](doc/TASK.md) | Aktueller Implementierungsstand, abgeschlossene Schritte, offene Punkte. **Hier zuerst lesen** bevor Code geschrieben wird. |

## 3. Unveränderliche Prinzipien (niemals brechen)

1. **Verhaltensgleichheit über allen Backends.** SQLite, PostgreSQL, YugabyteDB verhalten
   sich für App-Code identisch — gleiche API, gleiche Fehler, gleiche Semantik. Emulation
   wo nötig (SQLite kollabiert Geo, emuliert Snapshot-Intervalle), native Implementierung
   wo vorhanden. App-Code verzweigt **nie** nach Backend. `db.Kind()` o. Ä. existiert nicht.

2. **Tenant fail-closed.** Jede Operation ohne Tenant im Context schlägt mit `ErrNoTenant`
   fehl — kein Default, keine leere ID, kein Silent-Fallback. Ausnahme: `TenantFree`-Modelle.

3. **Kein SQL im App-Code.** Die Library generiert alles SQL. Die App deklariert Modelle
   mit Go-Struct-Tags und ruft typisierte Repository-Methoden auf.

4. **Keine Reflection im Hot Path.** Struct-Tags werden einmalig bei `Register[T]()`
   kompiliert (Tag-Parsing → `[]field`-Slice). Im I/O-Pfad nur Index-Lookups.

5. **Immutable Events (Phase 2+).** Event-Log-Zeilen werden nie geändert oder gelöscht —
   nur archiviert.

## 4. Implementierungsstand

### Phasen 1–5 ✅ (48 Tests, CI-Matrix SQLite/PG/YB grün)

| Datei | Inhalt |
|---|---|
| `orm.go` | Package-Kommentar, `const Version` |
| `id.go` | `orm.ID` (UUIDv7, `[16]byte`), `SingleTenant`, `NewID`, `ParseID` |
| `errors.go` | Alle Sentinel-Fehler (`ErrNotFound`, `ErrNoTenant`, …) |
| `context.go` | `WithTenant`, `WithGeo`, `ReplicateTo`, `ReplicateAll` |
| `options.go` | Alle Option-Typen: `OpenOption`, `ModelMode`, `ModelOption`, `BatchOption`, `Role` |
| `registry.go` | Tag-Parsing, Validierung (inkl. ES: Aggregate-Einbettung, Apply), Referenzauflösung, Topo-Sort, Checksum |
| `declaration.go` | Deklarationsprüfungen: eingebettete und nicht exportierte Felder, Felder auf Engine-Spalten, `Unique`/`Index`-Regeln, `encrypted` in Ereignis-Payloads |
| `names.go` | Vergebene Namen: Tabellen, Systemspalten, doppelte Spalten, Tabelle gegen Index oder Primärschlüssel; neue Nebentabellen, Endungen und Indizes hier eintragen |
| `json_names.go` | Gleiche JSON-Namen nach der Regel von `encoding/json` |
| `driver.go` | `Driver`-Interface, `dialect`-Interface (rebind/columnType/autoPK/forUpdate/Trigger-DDL), `dialq`-Rebind-Wrapper |
| `sqlite.go` | SQLite-Treiber + Dialekt: WAL, FK, txlock=immediate, MaxOpenConns=1 (modernc.org/sqlite) |
| `postgres.go` | PostgreSQL-/YugabyteDB-Treiber + Dialekt: pgxpool unter database/sql, Verteilung auf alle Server der DSN, $n-Rebind, BIGINT/JSONB/BYTEA, FOR UPDATE, plpgsql-Trigger |
| `dial.go`, `dial_linux.go`, `dial_other.go` | Fristen für verstummte Server, Wiederholung von Lesezugriffen nach Verbindungsabbruch |
| `db.go` | `DB`-Struct, `Open`, `Register[T]`, `Migrate` (Erstinstallation/No-op/Upgrade), `Tx`, `Topology`, `Tenants`, `StartWorkers`/`Close` |
| `schema.go` | DDL-Generierung (CRUD + ES-Read-Model/Events/Snapshots), additiver Diff |
| `lockern.go`, `lockern_postgres.go`, `lockern_sqlite.go` | Vorhandene Spalten auf die gelockerte Deklaration bringen (`NOT NULL`, `enum`); SQLite baut die Tabelle neu |
| `index.go` | `indexSpec`: Indizes als Daten (Tenant voran, Verweise, Eindeutigkeit, Präfix-Schlüssel), Namen, `CREATE INDEX` |
| `index_sync.go`, `postgres_index.go` | Index-Abgleich nach `Migrate`: Soll gegen Katalog, Tausch im laufenden Betrieb unter der Lease `indexes`, `Health().Indexes` |
| `prefix.go` | `orm.Prefix` und der Tag `prefix`: Suche nach Wortanfang mit gleichem Ergebnis auf allen Backends |
| `values.go` | Typ-Konversionen, `scanModelRows[T]` (inkl. Aggregat-Verdrahtung bei ES) |
| `tenants.go` | `TenantRegistry`: Create/Get/List/Archive/Activate/Export (DSGVO, JSON Lines, Kopf mit Schemastand + Schlusszeile)/Purge (auditiert) + Cache + Insert-Verifikation |
| `import.go` | `TenantRegistry.Import`: Sicherung zurückspielen — Ersetzen statt Mischen, Marke `ormpp_tenant_imports` (`ErrImportIncomplete`), Neuverschlüsselung, Geo der Gegenwart, Read-Model-Neuprojektion, auditiert |
| `import_read.go`, `import_check.go`, `import_spool.go` | Export-Strom lesen und jeden Satz prüfen, Vorprüfung vor der ersten Änderung, verschlüsselte Zwischendatei |
| `import_claim.go` | Ein Import, Purge, `MoveTenant` oder `Activate` je Tenant (Lease), Import-Marke, Warten auf die Caches anderer Instanzen |
| `retry.go` | Wiederholung bei Schreibkonflikt und Deadlock (`40001`/`40P01`), Katalogabfragen vollständig lesen (`readCatalog`) |
| `geo.go` | Geo-Scope der Abfragen, Heimatregion der Aggregate, Umbau auf Partitionen, `MoveTenant`, `RemoveRegion` |
| `repo.go` | `Repository[T]` (CRUD; auf ES-Modellen gesperrt), `SetGeo` (Umzug eines Datensatzes) |
| `foreign_keys.go`, `ondelete.go` | Vorhandene Fremdschlüssel aus dem Katalog lesen; `restrict`/`cascade`/`setnull` durchsetzen, wo sie fehlen oder anders handeln |
| `constraint.go` | Constraint-Verletzungen der Treiber auf die Sentinel-Fehler abbilden, bei gekürzten Indexnamen die Tabelle im Katalog nachschlagen (YugabyteDB nennt sie nicht) |
| `crypto.go` | `encrypted`-Felder: AES-256-GCM, `KeyProvider`/`StaticKey`, Key-ID im Ciphertext (Rotation), Prüfsumme über Tabelle/Spalte/Tenant/PK |
| `encrypt.go`, `encrypt_open.go`, `lookup.go` | `EncryptFields` (Klartext nur, solange die Umstellung der Spalte läuft); Blind-Index der `lookup`-Felder |
| `lookup_key.go`, `lookup_convert.go` | Indexschlüssel der `lookup`-Felder (`ormpp_lookup_key`, verpackt mit dem Hauptschlüssel), Format im Instanzregister, Umstellung alter Suchwerte |
| `unique.go` | Eindeutigkeit, die die Engine selbst prüft: über Regionen (mit Sperre auf den Werten) und während der Umstellung der Suchwerte |
| `bind.go`, `reformat.go`, `timeformat.go` | Umstellung gespeicherter Werte auf neue Formate, unabhängig von der Schema-Version |
| `fill_empty.go` | Leere Zellen nachträglich ergänzter `encrypted`-Spalten füllen; mit `RequireBound` danach ablehnen |
| `rowkey.go` | Stelle einer Zeile (PK, Geo, Tenant) für Umstellungen, Blättern |
| `integrity.go`, `integrity_form.go` | `Verified`: Hash je Zeile (`row_mac`), Schlüsselableitung, Normalform der Werte, Prüfung beim Lesen |
| `integrity_write.go`, `integrity_delete.go`, `integrity_run.go` | `Verified`: Schreibwege (lesen, prüfen, neu versiegeln; außerhalb einer Tx ohne Sperre mit Vergleich des gelesenen Hashes), setnull beim Löschen, `SealExisting`/`VerifyIntegrity`, Startprüfung |
| `observe.go` | `MigrationStatus` (Phase/Fortschritt/Worker je Region), `Health` (Instanzen/Lag/Regionen) |
| `insert_many.go` | `InsertMany` und Import: viele Zeilen je Anweisung (`unnest`), Verweise gesammelt prüfen |
| `query.go` | `QueryBuilder[T]` + freies `orm.Query[T]` (läuft auch gegen ES-Read-Models) |
| `event.go` | `Event`, `CloudEvent`, `Position`, `Events`/`E`/`V`, Typ-Wörterbuch, Hot/Archiv-Union-Quelle |
| `event_praefix.go` | Ereignis-Präfix: `Migrate` lehnt gespeicherte Ereignisse unter anderem Präfix ab, warnt vor Typen ohne Deklaration |
| `aggregate.go` | `orm.Aggregate`: `New`/`Load`/`Append`/`Refresh`/`AtVersion`/`AtTime`/`History`, Fold-Kern |
| `aggregate_errors.go` | Fehler einzelner Aggregate, Panik in `Apply`/Upcaster/Reaktor als Fehler |
| `append_queue.go`, `append_refs.go` | Gleichzeitige Appends einer Instanz gemeinsam schreiben (eine Transaktion je Region), neue Verweisziele dabei sperren |
| `upcast.go` | `orm.Upcast`, Dekodierung mit Upcaster-Kette, Migrate-Validierung |
| `worker.go` | Hintergrundarbeit: ein Worker je Region, Leases, Fristen und Pausen, Herzschlag, Dual-Write-Nachlauf |
| `projection.go` | Checkpoints, eingebaute Projektion, `OnEvent`/`Named`, Snapshots, Archivierung, `RebuildProjection`/`RebuildView`, WaitFor |
| `stream.go` | `Stream`, `Watch`, In-Process-Live-Hub |
| `migration.go` | Deklarations-API: `MigrationPlan`/`RowsPerSecond`, `MigrationTo`, `ReplaceModel[Old,New]` (V-Suffix-Konvention), `BatchScript`/`Batch` (Checkpoints) |
| `migrator.go` | Zustandsmaschine idle→expanding→backfill→dual-write→finalizing, Backfill (checkpointed/drosselbar), Dual-Write-Trigger, `FinalizeMigration`, deprecated-Verwaltung |
| `dualwrite.go`, `dualwrite_replay.go` | Nachlauf: Warteschlange abarbeiten, Einträge anwenden, Fehlerhaftes zurückstellen |
| `replace_rows.go`, `replace_ids.go`, `replace_refs.go` | Zeilen eines `ReplaceModel` umrechnen und schreiben, ID-Zuordnung alt→neu, Verweisprüfung |
| `dataerror.go` | Fehler, die an den Daten einer Zeile liegen, von Verbindungsfehlern unterscheiden |
| `instances.go` | Instanzregister (`ormpp_instances`, Heartbeat/TTL) + Leases mit Fencing (`ormpp_leases`) |
| `geo_umbau.go` | Tabelle unter vorläufigem Namen neu bauen und am Schluss tauschen |
| `geo_schreibsperre.go` | Schreibzugriffe während eines Umbaus anhalten (PostgreSQL-Sperre, auf YugabyteDB per Trigger) |
| `geo_heilen.go` | Abgebrochene Tausche und Übernahmen zu Ende führen |
| `geo_region.go` | Zeilen aus einer nicht angeschlossenen Partition zurückholen, bekannte Regionen |
| `ddl_sperre.go` | Schemaänderungen warten nur kurz auf ihre Sperre und versuchen es mit Pausen erneut |
| `primary_key.go` | Primärschlüssel außerhalb des Heimat-Kontexts über alle Regionen und Tenants prüfen |
| `limits.go` | Grenzen für indexierten Text und JSON-Zahlen |
| `storable.go` | Text und JSON ablehnen, die nicht jedes Backend speichert; doppelte JSON-Schlüssel |
| `index_rules.go` | Was der Indexaufbau über die Daten und frühere Ausgaben wissen muss (deklarierte Unique-Regeln) |
| `replace_backfill.go` | Bestand eines `ReplaceModel` in Stapeln übertragen, abgelehnte Zeilen zurückstellen |
| `batch_bytes.go` | Stapel zusätzlich nach Datenmenge begrenzen |
| `encrypt_close.go` | Umstellung einer Spalte abschließen, nachgeschriebenen Klartext umrechnen |
| `enforce.go`, `marks.go` | Wo leere oder ungebundene Werte abgelehnt werden; die mit dem Schlüssel beglaubigten Vermerke dazu |
| `bind_copies.go` | Ungebundenen Ciphertext erkennen, der an mehreren Stellen steht |
| `lookup_fill.go` | Fehlende Suchwerte nachtragen |
| `unique_precheck.go` | Vor einem neuen Unique über Suchfelder nach Dubletten suchen |
| `integrity_written.go` | `Verified`: nur Speicherformen gelten lassen, die ORM++ selbst schreibt |
| `export_seal.go` | Unterschrift in der Schlusszeile eines Auszugs |
| `import_limit.go`, `import_probe.go` | Größengrenze je Satz; Probelauf über den ganzen Strom vor dem Schreiben |
| `projection_batch.go` | Projektion in Stapeln: außerhalb der Schreibtransaktion falten |
| `reactor_batch.go` | Mehrere Events je Reaktor-Transaktion, jeder Handler mit Sicherungspunkt |
| `worker_state.go` | Merkpositionen, Stapelgrößen, Frist und Zurückstellen je Aggregat |
| `snapshot_zustand.go` | Modelle ohne Snapshots, deren Zustand der Standard-Snapshot verlöre |
| `snapshot_form.go` | Kennung der Model-Form im Standard-Snapshot |

Tests: `crud_test.go` (Phase 1), `es_test.go` (Phase 2), `migration_test.go` (Phase 3), `crypto_test.go`/`observe_test.go` (Phase 5), `geo_test.go` (Phase 6), `import_test.go` (Phase 7) — laufen **unverändert** gegen alle drei Backends. Backend-Wahl über `ORMPP_TEST_BACKEND` (sqlite|postgres|yugabyte) + `ORMPP_TEST_DSN` (`backend_test.go`: Schema-pro-Test-Isolation). Lokal: `docker compose up -d` (PG auf 5433, YB-YSQL auf 5434), siehe README.

**Beispielanwendung:** `examples/demo` (`go run ./examples/demo`) — durchkommentierte Tour über alle Fähigkeiten in zwei App-Generationen; bei API-Änderungen mitpflegen (sie kompiliert in CI mit).

### Bewusste Grenzen (keine API-Stubs mehr — alles Deklarierte funktioniert)

| Thema | Verhalten heute | Geplant |
|---|---|---|
| `encrypted` auf ES-Modellen (Payloads/Snapshots) | Migrate lehnt klar ab; CRUD voll unterstützt | später |
| Physischer GeoFlexible-**Replikat**-Fanout (lesende Kopien in weiteren Regionen) | Replikat-Liste als validierte Metadaten (`geo_replicas`); die **Heimatregion** liegt physisch richtig (Placement) | Stufe 2 |
| `ormpp_geo_regions`-Lebenszyklus (bootstrapping/draining) | Regionen sofort active; Entfernen explizit über `RemoveRegion` | Stufe 2 |
| Umbinden bestehender Partitionen an ein anderes Placement | `Migrate` meldet `ErrPlacementMismatch` (kein `ALTER SET TABLESPACE` — das bewegt auf YB keine Tablets) | Betriebsaktion |
| Unique über Regionen | Im Heimat-Kontext gilt Eindeutigkeit nur in der Heimatregion, sonst hinge das Schreiben am Ausfall einer fremden Region. SQLite lehnt Dubletten immer ab | bewusst so |
| Cross-Geo-Prüfungen unter Nebenläufigkeit (außerhalb des Heimat-Kontexts) | `Insert`/`Update`/`Upsert` sperren die Unique-Werte (Advisory-Sperren); `InsertMany`, Import und YugabyteDB bis 2024.2 nicht. Die Primärschlüssel-Prüfung läuft ohne Sperre: zwei gleichzeitige Einfügungen in verschiedenen Regionen können sich verpassen | dokumentiert |
| Cross-Geo-Unique-Vorprüfung bei Bulk-`UpdateSet` | Query-Builder-Massenupdates laufen ohne die Engine-Unique-Vorprüfung (physischer Index fängt Konflikte nur pro Geo) | später |

**Geo-Partitionierung ist Kernfähigkeit:** Sobald eine Topologie deklariert ist, sind auf PG/YB **alle** Tabellen eines Nicht-GeoGlobal-Models nach `geo` partitioniert — CRUD, ES-Read-Model, Event-Log, Archiv und Snapshots. `Migrate` überführt unpartitionierte Bestands-Tabellen selbsttätig (lease-koordiniert; Aufbau als `<tabelle>_ormppneu`, Tausch am Schluss, die abgelöste `_ormppweg` fällt weg). FKs auf partitionierte Ziele sind nicht darstellbar (PG verlangt Unique inkl. Partitionsschlüssel) — dort prüft die Engine: `checkRef` beim Schreiben, restrict-Vorprüfung, setnull/cascade-Emulation beim Löschen, Cross-Geo-Unique-Vorprüfung (`ErrUniqueConflict`), zweistufiger Upsert. Diese Engine-Semantik hängt an der **Topologie**, nicht am Backend — SQLite verhält sich identisch (Verhaltensgleichheit).
| Snapshot-/Archiv-Kompression (zstd) | unkomprimiert (SQL-abfragbar) | später |
| Archiv per Partition-Detach (statt Kopie) | Nebentabellen-Kopie auf allen Backends | Optimierung |
| Dual-Write-Rückrichtung (neu→alt) | einseitig alt→neu via Trigger-Nachlauf | `ReplaceModel`-Option, später |
| YB Smart Driver (`yugabyte/pgx`) | bewusst jackc/pgx (gekapselt → Drop-in) | Re-Evaluation bei Multi-Node |
| Lasttests/Fehlerinjektion, Beispielprojekt, Lizenz | offen | vor v1.0-Tag |

## 5. Coding-Konventionen

- **Package:** Alles im Root-Package `orm`. Kein `src/`-Unterverzeichnis (idiomatic Go).
  Interna wandern später ggf. nach `internal/`, wenn der Umfang es erfordert.
- **Kommentare:** Nur wenn das WIE oder WARUM nicht offensichtlich ist. Kein "was der
  Code tut", keine mehrzeiligen Docstrings. Einzeiler max.
- **Tabellennamen:** `snake_case` des Struct-Namens (`ProviderAccount` → `provider_account`).
- **Spaltennamen:** `snake_case` mit Akronym-Behandlung (`APIKey` → `api_key`).
- **Implizite Spalten:** Jede Tabelle außer `TenantFree` hat `tenant_id TEXT NOT NULL`
  und `geo TEXT NOT NULL DEFAULT 'local'`. Reads filtern **immer** auf `tenant_id`.
  Auf `geo` filtern sie nur im Heimat-Kontext (`WithTenant` ≠ SingleTenant + `WithGeo`, tenant-gebundenes, nicht-Flexible/Global-Model; `DB.homeGeo`) — zur Partitionsbeschneidung, nicht als Security-Scope.
- **Typen-Speicherung:** IDs → TEXT (UUID-String), Zeit → TEXT (`timeFormat`: RFC3339 mit immer neun Nachkommastellen, damit Textvergleich = Zeitvergleich),
  bool → INTEGER, json-Tag → TEXT, `[]byte` → BLOB.
- **Unique-Constraints:** Beziehen `tenant_id` automatisch ein.
- **Fehler:** `fmt.Errorf("orm: …: %w", sentinelErr)` — immer Package-Präfix + Sentinel.
- **Neue Abhängigkeiten:** Nur nach Diskussion. Externe Deps: `modernc.org/sqlite` (CGO-frei) und `github.com/jackc/pgx/v5` (PG/YB, laut ROADMAP Phase 4).
- **SQL-Platzhalter:** Engine-Code schreibt immer `?`; der `dialq`-Wrapper rebindet pro Dialekt. Nie `d.sql` direkt für Queries verwenden — immer `d.q()`.

## 6. Datenmodell-Invarianten

- `tenant_id` ist **write-once** — nie im UPDATE, nie änderbar nach Insert.
- `version`-Feld (optimistisches Locking) wird nur von der Engine inkrementiert, nie
  von App-Code gesetzt.
- `orm.ID` ist immer UUIDv7 (time-sortable, client-side generated) — keine DB-Auto-Increment.
- Das Tenant-Register (`ormpp_tenants`) ist ein GeoGlobal/TenantFree-Systemmodell
  ohne `tenant_id`-Spalte.
- `ormpp_schema_state` hat genau eine Zeile (id=1, CHECK-Constraint).

## 7. Tests & lokale Befehle

```sh
go test -race ./...                      # alle Tests (SQLite, Default)
go test -race -run TestFoo ./...         # einzelner Test
FILES=$(git ls-files '*.go'); gofmt -l $FILES  # Format-Check (kein "." — CI-Workaround)
go vet ./...
golangci-lint run ./...
govulncheck ./...                        # bekannte Schwachstellen in Abhängigkeiten

go test -run Golden ./...                # nur die Vorlagen, ohne Datenbank
go test -run Golden -update .            # Vorlagen neu schreiben, danach den Diff lesen

# Gegen PostgreSQL (docker compose up -d):
ORMPP_TEST_BACKEND=postgres ORMPP_TEST_DSN="postgres://orm:orm@localhost:5433/orm" go test -race ./...

# Gegen YugabyteDB, in eigenen Containern:
scripts/yugabyte-test.sh                 # Kernauswahl (kern_test.go)
scripts/yugabyte-test.sh --voll          # ganze Suite
```

Was wo läuft:

- **Code-Tests zuerst.** Erzeugtes SQL und gespeicherte Formate prüft ein
  Golden-Test (`golden_*_test.go`), ungewöhnliche Werte die gemeinsame Liste in
  `sonderwerte_test.go`, Datenbankfehler der Ersatztreiber in
  `fehlertreiber_test.go`. Eine Datenbank braucht ein Test nur, wenn es auf ihr
  Verhalten ankommt.
- **Die CI** prüft SQLite und PostgreSQL.
- **YugabyteDB stoßen wir selbst an:** die Kernauswahl, wenn sich eine Vorlage
  unter `testdata/golden/yugabyte` ändert oder eine neue YugabyteDB-Version
  kommt, die ganze Suite vor jeder größeren Version und vor einem Einsatz dort.
- **Kein Test über 2 Sekunden** auf SQLite. Mengen und Fristen über die
  vorhandenen Stellgrößen senken, auf Bedingungen warten statt auf die Uhr.

Die Verhaltens-Testsuite läuft **unverändert** gegen alle drei Backends —
keine backend-spezifischen Assertions einbauen.

## 8. Git-Workflow

- **Default-Branch:** `develop`. `main` ist geschützt — nur MRs aus `develop` mit grüner Pipeline.
- **Commits:** [Conventional Commits](https://www.conventionalcommits.org):
  `feat:`, `fix:`, `refactor:`, `docs:`, `test:`, `ci:`, `chore:`.
- **Commit-Identität (lokal):** `user.name "Claude"`, `user.email "claude@techeve.de"`.
- **Releases:** via Git-Tag `vX.Y.Z` — CI generiert Changelog (git-cliff) und GitLab-Release.
- **Kein direkter Push auf `main`** — immer via MR.

## 9. Phasenplan

| Phase | Inhalt | Status |
|---|---|---|
| 0 | Repo, CI, Branch-Schutz, API.md, ROADMAP.md | ✅ |
| 1 | CRUD auf SQLite, Model-Registry, Schema, Tenants (17 Tests) | ✅ |
| 2 | Event Sourcing: `orm.Aggregate`, Append, Projektion, OnEvent/Watch, Upcaster, Snapshots, WaitFor (12 Tests) | ✅ |
| 3 | Migrations-Engine: Expand/Contract-Zustandsmaschine, Backfill, Dual-Write-Nachlauf, Finalize, Instanzregister/Leases (5 Tests) | ✅ |
| 4 | PostgreSQL- und YugabyteDB-Adapter, Suite backend-identisch (Docker/CI-Matrix) | ✅ |
| 4b | Native Geo-Partitionierung, Archivierung (Union-Reads), Worker-Leases, Geo-Pinning, Topologie-Register | ✅ |
| 5 | v1.0-Härtung: Encryption, Export/Purge, MigrationStatus/Health, SetGeo/GeoFlexible-Metadaten | ✅ |

Vollständiger Phasenplan inkl. physischem Schema: [doc/ROADMAP.md](doc/ROADMAP.md).
