# ORM++

Model-first Persistenz-Modul für Go: klassisches ORM-Mapping **plus** Event Sourcing, Projektionen, Snapshots/Archivierung und Expand/Contract-Migrationen — optimiert für wenige, dafür voll ausgereizte Datenbanken:

- **SQLite** — eingebettet, Desktop/Demo-Betrieb
- **PostgreSQL** — Server, On-Prem
- **YugabyteDB** — verteilt, multi-tenant, geo-partitioniert

Die konsumierende Anwendung deklariert Modelle (Go-Structs mit Tags) und arbeitet mit Commands, Events und typisierten Queries — sie schreibt **kein SQL** und kennt keine DB-Details.

## Dokumentation

Die **vollständige Dokumentation** liegt als Astro-Starlight-Site unter [`docs/`](docs/) —
zweisprachig (Deutsch/Englisch, Sprachumschalter oben rechts), gegliedert in *Erste Schritte*,
*Anleitungen*, *Beispiele* und *Referenz*. Lokal ansehen:

```sh
cd docs && npm install && npm run dev
```

Die folgenden Quelldokumente bleiben als knappe Referenz erhalten und speisen die Site:

- **[doc/API.md](doc/API.md)** — die vollständige API-Spezifikation (Implementierungsvertrag): Instanziierung, Modelle, Queries, Event Sourcing, Migration, Clusterbetrieb.
- **[doc/ROADMAP.md](doc/ROADMAP.md)** — Architektur-Entscheidungen, physisches Schema und Phasenplan.
- **[examples/demo](examples/demo)** — die durchkommentierte Beispielanwendung: `go run ./examples/demo` zeigt jede Fähigkeit einmal (CRUD, Event Sourcing, Tenants, Geo, Verschlüsselung, Migration mit Dual-Write, Upcaster, DSGVO, Observability).
- **[examples/bench](examples/bench)** — der Performance-Benchmark: dasselbe Szenario gegen SQLite/PostgreSQL/YugabyteDB, Latenzen (p50/p95/p99) + Durchsatz, Bericht als JSON und im Go-Benchmark-Format (benchstat-kompatibel).
- **[examples/load](examples/load)** — der Lasttest mit Tausenden gleichzeitiger Clients: Durchsatz und Wartezeiten je Stufe.

## Status

**v1.0.0** — funktional vollständig: CRUD, Event Sourcing (CloudEvents, Snapshots, Archivierung), Expand/Contract-Migrationen mit Dual-Write, Multi-Tenancy (inkl. DSGVO-Export/-Purge), Feld-Verschlüsselung, Geo-Partitionierung und Observability — verhaltensgleich auf allen drei Backends (identische Testsuite in CI).

## Lizenz

[Apache License 2.0](LICENSE) — © Techeve (siehe [NOTICE](NOTICE)). Freie Nutzung inklusive kommerziell; Copyright-Vermerk und NOTICE müssen erhalten bleiben; keine Gewährleistung oder Haftung.

## Entwicklung

```sh
go test -race ./...   # Tests (SQLite, Default)
gofmt -l .            # Format-Check
```

### Tests gegen PostgreSQL und YugabyteDB

Die **identische** Verhaltenssuite läuft gegen alle drei Backends. Lokal via Docker:

```sh
docker compose up -d postgres   # Port 5433

ORMPP_TEST_BACKEND=postgres ORMPP_TEST_DSN="postgres://orm:orm@localhost:5433/orm" go test -race ./...

scripts/yugabyte-test.sh          # YugabyteDB in eigenen Containern, Kernauswahl
scripts/yugabyte-test.sh --voll   # YugabyteDB, ganze Suite
```

Jeder Test bekommt dabei ein eigenes Schema (search_path) und räumt es am Ende weg. Die CI prüft SQLite und PostgreSQL. YugabyteDB läuft vor größeren Versionen und nach Änderungen am YugabyteDB-Teil von Hand.

### Nachweis physischer Geo-Residenz

Dass eine Region mehr ist als ein Spaltenwert, lässt sich nur an einem echten
Mehr-Knoten-Cluster zeigen. `docker-compose.geo.yml` startet drei
YugabyteDB-Knoten mit je einer `--placement_region`:

```sh
docker compose -f docker-compose.geo.yml up -d   # eu-central, eu-southwest, na
./scripts/geo-tablespaces.sh                     # Tablespaces je Region (Betriebsaufgabe)

ORMPP_TEST_BACKEND=yugabyte \
ORMPP_TEST_DSN="postgres://yugabyte@localhost:5435/yugabyte" \
ORMPP_TEST_PLACEMENTS="eu-central=ts_eu_central,eu-southwest=ts_eu_southwest,na=ts_na" \
  go test -race -run TestGeoResidenzPhysisch ./...
```

Der Test misst über `yb_local_tablets`, wo die Tablets tatsächlich liegen —
nicht, was in der `geo`-Spalte steht — und zwar für Event-Logs **und**
CRUD-Tabellen: mit deklarierter Topologie partitioniert ORM++ sämtliche
Tabellen eines Nicht-GeoGlobal-Models nach Geo. Ohne `ORMPP_TEST_PLACEMENTS`
überspringt er sich; die normale Suite braucht den Cluster nicht.

### Workflow

- Default-Branch: `develop`. `main` ist geschützt — nur Merge Requests aus `develop` mit grüner Pipeline.
- Commits folgen [Conventional Commits](https://www.conventionalcommits.org) (`feat:`, `fix:`, `refactor:`, …). Daraus wird der [CHANGELOG.md](CHANGELOG.md) generiert.

### Releases & Changelog

Releases werden über Git-Tags `vX.Y.Z` ausgelöst. Die CI-Pipeline generiert dann mit [git-cliff](https://git-cliff.org) den Changelog aus den Conventional Commits und erstellt ein GitLab-Release. Lokal:

```sh
git cliff -o CHANGELOG.md        # kompletten Changelog neu generieren
git cliff --unreleased           # Vorschau der nächsten Release-Notes
```
