package orm

// Umbau, Regionen, Indextausch und Lockern: Hier trennen sich die Wege von
// PostgreSQL und YugabyteDB am weitesten.

import (
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"testing"
)

var errGoldenRefused = errors.New("golden: von der Datenbank abgelehnt")

// goldenIndexRow ist eine Zeile der Katalogabfrage über Indizes.
func goldenIndexRow(s indexSpec, column string) []driver.Value {
	return row(s.name, s.table, s.unique, true, false, true, false, column)
}

func goldenIndexRows(specs ...indexSpec) [][]driver.Value {
	var out [][]driver.Value
	for _, s := range specs {
		for _, column := range s.catalogCols() {
			out = append(out, goldenIndexRow(s, column))
		}
	}
	return out
}

// goldenSchemaLocks gibt vor, was die Sperre ohne transaktionales DDL liest.
func goldenSchemaLocks(g *goldenRun) {
	g.rec.on("clock_timestamp()::text", row("2001-02-03 04:05:06+00"))
	g.rec.on("FROM pg_trigger", row(int64(0)))
}

// --- Umbau in die partitionierte Form ---

func goldenRebuild(g *goldenRun) {
	spec := g.d.layoutSpecs(g.model(GoldenProject{}), true)[0]
	goldenSchemaLocks(g)
	g.rec.on("FROM pg_index x", goldenIndexRows(asideIndexes(spec)...)...)
	g.rec.on("SELECT relkind FROM pg_class", row("r")).once = true // noch ungeteilt
	g.rec.on("SELECT relkind FROM pg_class", row("p"))
	g.rec.on("SELECT cl.relname, c.conname", row("golden_task", "golden_task_project_fkey"))
	g.rec.on("CASE c.confdeltype",
		row("golden_project", "owner", "golden_user", "CASCADE"),
		row("golden_project", "reviewer", "golden_user", "SET NULL"))
	g.rec.on("information_schema.columns", row("id"), row("title"), row("geo"))
	g.rec.on(") k ORDER BY", row(goldenID(9).String())).once = true
	g.rec.on("SELECT (SELECT COUNT(*)", row(int64(2), int64(2)))
	g.rec.on("FROM pg_indexes", row("golden_project_pkey"))
	g.must(g.d.rebuild(g.ctx, g.d.q(), spec))
}

// --- Regionen ---

// goldenAdopt holt die Zeilen einer Region aus der DEFAULT-Partition.
func goldenAdopt(g *goldenRun) {
	goldenSchemaLocks(g)
	g.must(g.d.adoptRegion(g.ctx, g.d.q(), "golden_order_events", []string{"aggregate_id", "aggregate_seq"},
		regionPlacement{name: "eu", placement: "eu_space"}))
}

// goldenAdoptRefused: Scheitert das Anschließen, stehen die Zeilen wieder dort,
// wo sie waren.
func goldenAdoptRefused(g *goldenRun) {
	goldenSchemaLocks(g)
	g.rec.on("ATTACH PARTITION").err = errGoldenRefused
	g.rec.on("information_schema.columns", row("id"), row("email"), row("geo"))
	g.rec.on(") k ORDER BY", row(goldenID(9).String())).once = true
	err := g.d.adoptRegion(g.ctx, g.d.q(), "golden_user", []string{"id"},
		regionPlacement{name: "eu", placement: "eu_space"})
	g.mustBe(err, errGoldenRefused)
}

func goldenDropRegion(g *goldenRun) {
	g.rec.on("SELECT COUNT(*)", row(int64(0)))
	g.must(g.d.dropEmptyPartition(g.ctx, "eu", regionTable{table: "golden_user", part: "golden_user_geo_eu"}))
}

// --- Indextausch ---

// goldenSwapIndex ist der zusammengesetzte Index, den der Fall austauscht.
func goldenSwapIndex(g *goldenRun) indexSpec {
	specs := modelIndexes(g.model(GoldenProject{}), false)
	return specs[slices.IndexFunc(specs, func(s indexSpec) bool { return len(s.cols) > 2 && !s.unique })]
}

// goldenCatalog gibt die Antworten auf die Katalogabfragen der Reihe nach vor.
func goldenCatalog(g *goldenRun, answers ...[][]driver.Value) {
	for _, rows := range answers {
		g.rec.on("FROM pg_index x", rows...).once = true
	}
}

// goldenSwap: Der Index besteht mit anderen Spalten, ein neuer tritt an seine Stelle.
func goldenSwap(g *goldenRun) {
	want := goldenSwapIndex(g)
	old, tmp := want, want
	old.cols = want.cols[:1]
	tmp.name = swapName(want.name)
	goldenCatalog(g, goldenIndexRows(old), goldenIndexRows(old), goldenIndexRows(old, tmp), goldenIndexRows(want))
	g.rec.on("SELECT relkind FROM pg_class", row("r"))
	g.must(g.d.dial.(pgDialect).swapIndex(g.ctx, g.d, want))
}

func goldenSwapPartitioned(g *goldenRun) {
	want := goldenSwapIndex(g)
	old, tmp := want, want
	old.cols = want.cols[:1]
	tmp.name = swapName(want.name)
	goldenCatalog(g, goldenIndexRows(old), goldenIndexRows(old), goldenIndexRows(old),
		goldenIndexRows(old, tmp), goldenIndexRows(want))
	g.rec.on("SELECT relkind FROM pg_class", row("p"))
	g.rec.on("COALESCE(ts.spcname", row("golden_project_geo_default", ""), row("golden_project_geo_eu", "eu_space"))
	g.must(g.d.dial.(pgDialect).swapIndex(g.ctx, g.d, want))
}

// --- Lockern ---

var goldenLoosenings = []loosening{
	{column: "note", dropNotNull: true},
	{column: "status", dropNotNull: true, obsolete: []string{"golden_project_status_check"},
		values: []string{"draft", "it's", "published"}},
}

func goldenLoosen(g *goldenRun) {
	g.emit(g.d.loosenSQL("golden_project", goldenLoosenings)...)
}

const goldenStrictTable = `CREATE TABLE "golden_project" (
  "id" TEXT NOT NULL,
  "status" TEXT NOT NULL CHECK ("status" IN ('draft')),
  "note" TEXT NOT NULL,
  PRIMARY KEY ("id")
)`

// goldenRelaxSQLite: SQLite kann nichts ändern, die Tabelle wird neu gebaut.
func goldenRelaxSQLite(g *goldenRun) {
	g.rec.on("SELECT sql FROM sqlite_master WHERE type = 'table'", row(goldenStrictTable))
	g.rec.on("PRAGMA table_info", row(int64(0), "id", "TEXT", int64(1), nil, int64(1)),
		row(int64(1), "status", "TEXT", int64(1), nil, int64(0)),
		row(int64(2), "note", "TEXT", int64(1), nil, int64(0)))
	g.rec.on("FROM sqlite_master", row(`CREATE INDEX "ix_golden_project_status" ON "golden_project" ("status")`))
	g.rec.on("pragma_foreign_key_check", row(int64(0)))
	g.must(g.d.dial.relax(g.ctx, g.d, "golden_project", map[string]columnLeeway{
		"note":   {null: true},
		"status": {values: []string{"draft", "published"}},
	}))
}

func goldenRelaxPG(g *goldenRun) {
	g.rec.on("pg_get_constraintdef",
		row("note", true, "", ""),
		row("status", true, "golden_project_status_check", `CHECK ((status = ANY (ARRAY['draft'::text])))`))
	g.must(g.d.dial.relax(g.ctx, g.d, "golden_project", map[string]columnLeeway{
		"note":   {null: true},
		"status": {values: []string{"draft", "published"}},
	}))
}

// --- Spalten ergänzen ---

// goldenAddColumns: Die Tabellen bestehen nur mit ihrem Schlüssel.
func goldenAddColumns(columns ...[]driver.Value) func(g *goldenRun) {
	return func(g *goldenRun) {
		g.d = openGolden(g.t, g.d.dial, g.rec, false, registerGoldenCRUD)
		g.rec.on("information_schema.columns", row("id"))
		g.rec.on("PRAGMA table_info", columns...)
		g.must(g.d.applySchema(g.ctx))
	}
}

// --- Lesestand des Exports ---

// goldenExportStatements: YugabyteDB fasst vor dem Lesen jede Tabelle einmal an.
func goldenExportStatements(g *goldenRun) {
	g.d.migrated = true
	g.rec.on("FROM ormpp_tenants t", row(goldenTenant.String(), "Beispiel", "active", goldenWhen.Format(timeFormat)))
	g.must(g.d.tenants.Export(g.ctx, goldenTenant, io.Discard))
	g.rec.sortRuns("SELECT 1 FROM")
}

func TestGoldenLayout(t *testing.T) {
	runGolden(t, []goldenCase{
		{name: "rebuild", only: pgOnly, regions: true, run: goldenRebuild},
		{name: "adopt_region", only: pgOnly, regions: true, run: goldenAdopt},
		{name: "adopt_region_refused", only: pgOnly, regions: true, run: goldenAdoptRefused},
		{name: "drop_region", only: pgOnly, regions: true, run: goldenDropRegion},
		{name: "swap_index", only: pgOnly, run: goldenSwap},
		{name: "swap_index_partitioned", only: pgOnly, run: goldenSwapPartitioned},
		{name: "loosen", only: pgOnly, run: goldenLoosen},
		{name: "relax", only: sqliteOnly, run: goldenRelaxSQLite},
		{name: "relax", only: pgOnly, run: goldenRelaxPG},
		{name: "add_columns", run: goldenAddColumns(row(int64(0), "id", "TEXT", int64(1), nil, int64(1)))},
		{name: "export_statements", run: goldenExportStatements},
	})
}

func TestGoldenWithoutAdvisory(t *testing.T) {
	runGolden(t, []goldenCase{
		{name: "append_batch_without_advisory", dials: ybWithoutAdvisory, run: goldenAppendBatch},
		{name: "append_batch_regions_without_advisory", dials: ybWithoutAdvisory, regions: true,
			run: goldenAppendBatch},
		{name: "append_tx_without_advisory", dials: ybWithoutAdvisory, run: goldenAppendTx},
		{name: "update_regions_without_advisory", dials: ybWithoutAdvisory, regions: true,
			run: goldenUpdateAway},
	})
}
