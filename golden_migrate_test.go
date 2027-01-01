package orm

// Umbau eines Models: Trigger fürs doppelte Schreiben, Übertragen des Bestands,
// Nachlauf und nachträgliches Verschlüsseln.

import (
	"context"
	"database/sql/driver"
	"encoding/base64"
	"errors"
	"testing"
)

// GoldenMemoV1 ist der Bestand, aus dem GoldenNote entsteht.
type GoldenMemoV1 struct {
	ID   ID `orm:"pk"`
	Name string
	Body string
}

type GoldenNote struct {
	ID    ID     `orm:"pk"`
	Title string `orm:"index"`
	Body  string
}

const goldenVersion = 2

func registerGoldenNote(d *DB) { Register[GoldenNote](d, CRUD()) }

func goldenReplace(g *goldenRun) *compiledReplace {
	g.d = openGolden(g.t, g.d.dial, g.rec, false, registerGoldenNote)
	step := ReplaceModel(func(_ context.Context, old GoldenMemoV1) (GoldenNote, error) {
		return GoldenNote{Title: old.Name, Body: old.Body}, nil
	})
	cr, err := g.d.compileReplace(step.(*replaceStep))
	g.must(err)
	cr.version = goldenVersion
	return cr
}

// goldenMemo gibt eine Bestandszeile vor, wie der Umbau sie liest.
func goldenMemo(g *goldenRun, n byte) {
	g.rec.on(`"geo" FROM "golden_memo"`,
		row(goldenID(n).String(), "Titel", "Text", goldenTenant.String(), "local")).once = true
}

// --- Trigger ---

func goldenTriggers(g *goldenRun) {
	g.rec.on("FROM pg_trigger", row(int64(0)))
	g.must(g.d.ensureQueueIndex(g.ctx))
	g.note("mit Tenant")
	g.must(g.d.dial.installDualWriteTriggers(g.ctx, g.d, "golden_memo", "id", true))
	g.note("ohne Tenant")
	g.must(g.d.dial.installDualWriteTriggers(g.ctx, g.d, "golden_setting", "id", false))
}

// goldenTriggersOutdated: Ein abweichender Trigger wird ersetzt.
func goldenTriggersOutdated(g *goldenRun) {
	g.rec.on("FROM sqlite_master WHERE type = 'trigger'", row("CREATE TRIGGER veraltet"))
	g.must(g.d.dial.installDualWriteTriggers(g.ctx, g.d, "golden_memo", "id", true))
}

// goldenTriggersCarried: Die neue Tabelle eines Umbaus erbt den Trigger.
func goldenTriggersCarried(g *goldenRun) {
	g.rec.on("FROM pg_trigger", row(int64(1))).once = true
	g.rec.on("FROM pg_trigger", row(int64(0)))
	g.must(g.d.carryDualWrite(g.ctx, g.d.q(), "golden_memo", "golden_memo", "golden_memo_ormppneu",
		func(stmt string) error {
			g.emit(stmt)
			return nil
		}))
}

// --- Bestand übertragen ---

func goldenBackfill(g *goldenRun) {
	cr := goldenReplace(g)
	g.rec.on("FROM ormpp_migration_progress").once = true
	g.rec.on("FROM ormpp_migration_progress", row("", int64(0), "done"))
	g.rec.on(`ORDER BY "id" DESC LIMIT 1`, row(goldenID(2).String()))
	goldenMemo(g, 1)
	g.must(g.d.backfillReplace(g.ctx, goldenVersion, cr, MigrationPlan{BatchSize: 10},
		map[string]*compiledReplace{}))
}

// --- Nachlauf ---

// goldenSetAside legt eine Zeile zurück und schiebt ihren nächsten Versuch auf.
func goldenSetAside(g *goldenRun) {
	cr := goldenReplace(g)
	old := oldRow{pk: goldenID(1).String(), tenant: goldenTenant.String(), geo: "local"}
	cause := errors.New("Wert passt nicht")
	g.must(g.d.queueRow(g.ctx, cr, old, cause))
	g.must(g.d.setAside(g.ctx, queueEntry{id: 5, tbl: "golden_memo", pk: old.pk, attempts: 2}, cause))
	g.rec.on("SELECT COUNT(*) FROM ormpp_dualwrite_queue", row(int64(1)))
	_, err := g.d.deferredEntries(g.ctx)
	g.must(err)
}

// goldenQueued füllt die Warteschlange: anlegen, ändern, löschen.
func goldenQueued(g *goldenRun) {
	var entries [][]driver.Value
	for i, op := range []string{"insert", "update", "delete"} {
		n := byte(i + 1)
		entries = append(entries, row(int64(n), "golden_memo", goldenID(n).String(), op,
			goldenTenant.String(), "local", int64(0)))
		// Das Anwenden beginnt damit, den Eintrag zu beanspruchen.
		g.rec.on("DELETE FROM ormpp_dualwrite_queue", row(op)).once = true
	}
	g.rec.on("FROM ormpp_dualwrite_queue q", entries...).once = true
}

// goldenDrain wendet die Warteschlange an: Die erste Zeile fehlt im Ziel, die
// zweite steht dort, die dritte ist im Bestand gelöscht.
func goldenDrain(g *goldenRun) {
	cr := goldenReplace(g)
	g.rec.on("FROM ormpp_migration_progress", row("", int64(0), "done")).once = true
	g.rec.on("FROM ormpp_migration_progress")
	goldenQueued(g)
	goldenMemo(g, 1)
	goldenMemo(g, 2)
	const targets = `, geo, 0 FROM "golden_note"`
	g.rec.on(targets).once = true
	g.rec.on(targets).once = true
	g.rec.on(targets, row(goldenTenant.String(), "local", int64(0)))
	g.rec.on(`SELECT "id" FROM "golden_note"`, row(goldenID(3).String()))
	g.must(g.d.drainSteps(g.ctx, map[string]*compiledReplace{"golden_memo": cr}, always, false))
}

// --- Verschlüsseln im Bestand ---

// goldenOpenColumns gibt vor, dass beide Spalten noch Klartext führen dürfen:
// Je Spalte folgt auf die Freigabe die Frage, ob sie schon geschlossen ist.
func goldenOpenColumns(g *goldenRun, ce *compiledEncrypt) {
	const progress = "FROM ormpp_migration_progress"
	g.rec.on(progress).once = true // Stand des Schritts
	for _, f := range ce.fields {
		step := releaseStep(ce.m, f)
		blob, err := encryptValue(g.d.opts.keys, []byte(step), releaseCell(goldenVersion, step), "last_key")
		g.must(err)
		g.rec.on(progress, row(base64.StdEncoding.EncodeToString(blob), int64(0), "open")).once = true
		g.rec.on(progress).once = true
	}
}

func goldenEncryptBackfill(g *goldenRun) {
	ce, err := g.d.compileEncrypt(EncryptFields[GoldenSecret]("Token", "Memo").(*encryptFieldsStep))
	g.must(err)
	g.d.lookup.key.Store(&goldenKey)
	goldenOpenColumns(g, ce)
	// SQLite räumt den früheren Klartext danach aus der Datei.
	g.rec.on("PRAGMA wal_checkpoint", row(int64(0), int64(0), int64(0)))
	g.rec.on("SELECT udt_name", row("text"))
	g.rec.on(`"memo" FROM "golden_secret"`, row(goldenID(6).String(), "local", goldenTenant.String(),
		"abc", nil, "geheim")).once = true
	g.must(g.d.convertEncryptColumns(g.ctx, ce))
	g.must(g.d.backfillEncrypt(g.ctx, goldenVersion, ce, MigrationPlan{BatchSize: 10}))
}

func TestGoldenMigrate(t *testing.T) {
	runGolden(t, []goldenCase{
		{name: "replace_triggers", run: goldenTriggers},
		{name: "replace_triggers_outdated", only: sqliteOnly, run: goldenTriggersOutdated},
		{name: "replace_triggers_carried", only: pgOnly, run: goldenTriggersCarried},
		{name: "replace_backfill", run: goldenBackfill},
		{name: "replace_set_aside", run: goldenSetAside},
		{name: "replace_drain", run: goldenDrain},
		{name: "encrypt_backfill", run: goldenEncryptBackfill},
	})
}
