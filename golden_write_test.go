package orm

import (
	"context"
	"testing"
)

// goldenFound beantwortet Verweisprüfungen mit „Ziel besteht“.
func goldenFound(g *goldenRun, table string) {
	g.rec.on(`SELECT 1 FROM "`+table+`"`, row(int64(1)))
}

func goldenProject(n byte) *GoldenProject {
	reviewer := goldenID(3)
	return &GoldenProject{ID: goldenID(n), Title: "Plan", Owner: goldenID(2), Reviewer: &reviewer,
		Labels: []string{"a", "b"}, Score: 1.5, Active: true, Payload: []byte{1, 2, 3}}
}

func goldenLedger() *GoldenLedger {
	return &GoldenLedger{ID: goldenID(4), Label: "Kasse", Amount: -42, Rate: 0.1, Open: true,
		Booked: goldenWhen, Raw: []byte{0, 255}, Tags: []string{"x"}}
}

func goldenInsert[T any](entity *T) func(g *goldenRun) {
	return func(g *goldenRun) {
		goldenFound(g, "golden_user")
		g.must(Repo[T](g.d).Insert(g.ctx, entity))
	}
}

// goldenInsertHome: die geteilte Tabelle braucht die Region aus dem Context.
func goldenInsertHome(g *goldenRun) {
	g.ctx = WithGeo(g.ctx, "eu")
	goldenInsert(goldenProject(1))(g)
}

func goldenInsertFlexible(g *goldenRun) {
	g.ctx = WithGeo(g.ctx, "eu", ReplicateTo("us"))
	goldenInsert(&GoldenPlace{ID: goldenID(5), Name: "Hafen"})(g)
}

func goldenInsertLookup(g *goldenRun) {
	m := g.model(GoldenSecret{})
	g.d.lookup.key.Store(&goldenKey)
	g.d.lookup.settled.Store(m, true)
	goldenInsert(&GoldenSecret{ID: goldenID(6), Token: "abc", Memo: "geheim"})(g)
}

func goldenInsertMany(g *goldenRun) {
	g.rec.on(`SELECT "id" FROM "golden_user"`, row(goldenID(2).String()), row(goldenID(3).String()))
	second := goldenProject(8)
	second.Title, second.Reviewer = "Zweiter", nil
	g.must(Repo[GoldenProject](g.d).InsertMany(g.ctx, []*GoldenProject{goldenProject(7), second}))
}

func goldenGet(g *goldenRun) {
	_, err := Repo[GoldenProject](g.d).Get(g.ctx, goldenID(1))
	g.mustBe(err, ErrNotFound)
	_, err = Repo[GoldenSetting](g.d).Get(g.ctx, goldenID(1))
	g.mustBe(err, ErrNotFound)
	err = g.d.Tx(g.ctx, func(tx Tx) error {
		_, err := Repo[GoldenProject](tx).GetForUpdate(g.ctx, goldenID(1))
		return err
	})
	g.mustBe(err, ErrNotFound)
}

func goldenUpdate(g *goldenRun) {
	goldenFound(g, "golden_user")
	p := goldenProject(1)
	p.Status, p.Version = "published", 4
	g.must(Repo[GoldenProject](g.d).Update(g.ctx, p))
}

// goldenUpdateAway: Ohne Region im Context kann die Zeile überall liegen, eine
// Sperre hält Prüfen und Schreiben der eindeutigen Werte zusammen.
func goldenUpdateAway(g *goldenRun) {
	g.must(Repo[GoldenUser](g.d).Update(g.ctx, &GoldenUser{ID: goldenID(2), Email: "a@b.test", Name: "Ada"}))
}

// goldenStale: Trifft das UPDATE keine Zeile, klärt ein zweites Lesen, warum.
func goldenStale(g *goldenRun) {
	g.rec.on("UPDATE ").affected = 0
	err := Repo[GoldenUser](g.d).Update(g.ctx, &GoldenUser{ID: goldenID(2), Email: "a@b.test", Name: "Ada"})
	g.mustBe(err, ErrNotFound)
}

func goldenUpsert(g *goldenRun) {
	goldenFound(g, "golden_user")
	// status, count, version und created_at, wie die Datenbank sie führt
	g.rec.on(`RETURNING`, row("draft", int64(1), int64(2), goldenWhen.Format(timeFormat)))
	g.must(Repo[GoldenUser](g.d).Upsert(g.ctx, &GoldenUser{ID: goldenID(2), Email: "a@b.test", Name: "Ada"}))
	g.must(Repo[GoldenSetting](g.d).Upsert(g.ctx, &GoldenSetting{ID: goldenID(9), Name: "n", Value: "v"}))
	g.note("mit Versionsspalte und Vorgaben")
	g.must(Repo[GoldenProject](g.d).Upsert(g.ctx, goldenProject(1)))
}

// goldenUpsertHome: in der geteilten Tabelle gehört die Region zum Schlüssel.
// Erst wenn das UPDATE nichts trifft, legt sie die Zeile an.
func goldenUpsertHome(g *goldenRun) {
	g.rec.on(`UPDATE "golden_user"`).affected = 0
	g.ctx = WithGeo(g.ctx, "eu")
	goldenUpsert(g)
}

func goldenDelete(g *goldenRun) {
	g.rec.on(`SELECT "id" FROM "golden_user"`, row(goldenID(2).String()))
	g.must(Repo[GoldenProject](g.d).Delete(g.ctx, goldenID(1)))
	g.note("mit Verweisen auf das Ziel")
	g.must(Repo[GoldenUser](g.d).Delete(g.ctx, goldenID(2)))
}

// --- Ereignisse ---

func goldenAggregate(g *goldenRun) *GoldenOrder {
	o := &GoldenOrder{}
	wireAggregate(g.model(GoldenOrder{}), o, g.d, goldenID(0x21))
	return o
}

func goldenAppendNew(g *goldenRun) {
	g.rec.on("WITH pos AS", row(int64(0)))
	g.rec.on("COALESCE(MAX(seq), 0) FROM", row(int64(0))) // SQLite liest die Nummer vorab
	_, err := goldenAggregate(g).Append(g.ctx, GoldenPlaced{Customer: goldenID(2), Total: 12},
		GoldenShipped{Carrier: "post"})
	g.must(err)
}

// goldenAppendJob ist ein Append auf ein vorhandenes Aggregat, fertig zum
// Schreiben.
func goldenAppendJob(n byte, top int64) *appendJob {
	id, event := goldenID(n).String(), goldenID(n+1).String()
	return &appendJob{aggregate: id, tenant: goldenTenant, top: top, topEvent: goldenID(n + 2).String(),
		events: [][]any{{id, top + 1, "local", event, goldenWhen.Format(timeFormat), int64(1), `{}`,
			goldenTenant.String()}},
		state: []any{id, goldenID(2).String(), int64(12), "placed", "", goldenTenant.String(), "local", top + 1}}
}

// goldenAppendBatch schreibt zwei vorhandene und ein neues Aggregat in einer
// Anweisung, wie die Warteschlange sie bündelt.
func goldenAppendBatch(g *goldenRun) {
	g.rec.on("WITH pos AS", row(int64(7)))
	jobs := []*appendJob{goldenAppendJob(0x21, 2), goldenAppendJob(0x31, 5), goldenAppendJob(0x41, 0)}
	g.must(g.d.appendTogether(context.Background(), g.model(GoldenOrder{}), "local", jobs, appendLockWait))
}

// goldenAppendAlone: ein einzelner Append ohne Frist sperrt seine Zeile zuerst.
func goldenAppendAlone(g *goldenRun) {
	g.rec.on("WITH pos AS", row(int64(7)))
	jobs := []*appendJob{goldenAppendJob(0x21, 2)}
	g.must(g.d.appendTogether(context.Background(), g.model(GoldenOrder{}), "local", jobs, 0))
}

// goldenAppendTx schreibt in der Transaktion des Aufrufers, Zeile für Zeile.
func goldenAppendTx(g *goldenRun) {
	g.rec.on("SELECT aggregate_seq, geo", row(int64(2), "local", goldenTenant.String(),
		goldenID(0x23).String()))
	g.rec.on("SELECT (SELECT COUNT(*)", row(int64(1), int64(7)))
	g.rec.on("COALESCE(MAX(seq), 0) FROM", row(int64(7)))
	o := goldenAggregate(g)
	o.version = 2
	g.must(g.d.Tx(g.ctx, func(tx Tx) error {
		o.rt.h = tx
		_, err := o.Append(g.ctx, GoldenShipped{Carrier: "post"})
		return err
	}))
}

func TestGoldenWrite(t *testing.T) {
	runGolden(t, []goldenCase{
		{name: "insert_project", run: goldenInsert(goldenProject(1))},
		{name: "insert_project_regions", regions: true, run: goldenInsertHome},
		{name: "insert_verified", run: goldenInsert(goldenLedger())},
		{name: "insert_flexible", regions: true, run: goldenInsertFlexible},
		{name: "insert_encrypted", run: goldenInsertLookup},
		{name: "insert_many", run: goldenInsertMany},
		{name: "get", run: goldenGet},
		{name: "update", run: goldenUpdate},
		{name: "update_stale", run: goldenStale},
		{name: "update_regions", regions: true, run: goldenUpdateAway},
		{name: "upsert", run: goldenUpsert},
		{name: "upsert_regions", regions: true, run: goldenUpsertHome},
		{name: "delete", run: goldenDelete},
		{name: "append_new", run: goldenAppendNew},
		// Gebündelt schreibt nur PostgreSQL; SQLite nimmt den Weg von append_tx.
		{name: "append_batch", only: pgOnly, run: goldenAppendBatch},
		{name: "append_alone", only: pgOnly, run: goldenAppendAlone},
		{name: "append_tx", run: goldenAppendTx},
		{name: "append_batch_regions", only: pgOnly, regions: true, run: goldenAppendBatch},
	})
}
