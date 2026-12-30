package orm

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
)

// Verified erkennt auch Änderungen, die nur die Speicherform eines Werts betreffen.

type Akte struct {
	ID     ID `orm:"pk"`
	Name   string
	Wann   time.Time
	Bezug  ID
	Grenze *float64
}

func aktenDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Akte](db, CRUD(), Verified()) }, siegelSchluessel)
	return db, WithTenant(context.Background(), SingleTenant)
}

func neueAkte(t *testing.T, db *DB, ctx context.Context) *Akte {
	t.Helper()
	a := &Akte{Name: "a", Wann: time.Date(2026, 3, 4, 5, 6, 7, 100_000_000, time.UTC), Bezug: NewID()}
	mussEinfuegen(t, db, ctx, a)
	return a
}

// nurSQLite: andere Backends lassen in einer Text-Spalte keine Binärwerte zu.
func nurSQLite(t *testing.T, db *DB) {
	t.Helper()
	if db.dial.name() != "sqlite" {
		t.Skip("Spaltentypen sind hier fest")
	}
}

// vonHand schreibt an ORM++ vorbei.
func vonHand(t *testing.T, db *DB, stmts ...string) {
	t.Helper()
	for _, stmt := range stmts {
		_, err := db.q().ExecContext(context.Background(), stmt)
		mussOk(t, err)
	}
}

func funde(t *testing.T, db *DB) []IntegrityFinding {
	t.Helper()
	found, err := db.VerifyIntegrity(frist(t))
	mussOk(t, err)
	for _, f := range found {
		mussIntegritaet(t, "Befund", f.Err)
	}
	return found
}

func TestSiegelBinaerwertInTextspalte(t *testing.T) {
	t.Parallel()
	for _, column := range []string{"name", "wann", "bezug"} {
		t.Run(column, func(t *testing.T) {
			t.Parallel()
			db, ctx := aktenDB(t)
			nurSQLite(t, db)
			a := neueAkte(t, db, ctx)
			vonHand(t, db, fmt.Sprintf(`UPDATE "akte" SET %[1]q = CAST(%[1]q AS BLOB)`, column))
			_, err := Repo[Akte](db).Get(ctx, a.ID)
			mussIntegritaet(t, "Get", err)
			if found := funde(t, db); len(found) != 1 {
				t.Errorf("Befunde: %+v", found)
			}
		})
	}
}

// kopiereMitBinaerschluessel legt n Kopien der Zeile unter binären Schlüsseln an.
func kopiereMitBinaerschluessel(t *testing.T, db *DB, id string, n int) {
	t.Helper()
	cols, err := db.dial.tableColumns(db.q(), "akte")
	mussOk(t, err)
	rest := quoteAll(slices.DeleteFunc(cols, func(c string) bool { return c == "id" })...)
	vonHand(t, db, fmt.Sprintf(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d)
		INSERT INTO "akte" ("id", %[3]s) SELECT %[2]s, %[3]s FROM "akte", n`, n, id, rest))
}

func TestSiegelBinaererPrimaerschluessel(t *testing.T) {
	t.Parallel()
	db, ctx := aktenDB(t)
	nurSQLite(t, db)
	neueAkte(t, db, ctx)
	kopiereMitBinaerschluessel(t, db, `CAST("id" AS BLOB)`, 1)
	_, err := Query[Akte](db, ctx).All()
	mussIntegritaet(t, "All", err)
	if found := funde(t, db); len(found) == 0 {
		t.Error("Kopie unter binärem Schlüssel nicht gemeldet")
	}
}

func TestSiegelVieleBinaereSchluesselEndenMitBefunden(t *testing.T) {
	t.Parallel()
	db, ctx := aktenDB(t)
	nurSQLite(t, db)
	neueAkte(t, db, ctx)
	const n = 2*integrityBatch + 7
	kopiereMitBinaerschluessel(t, db, `CAST(printf('%06d', i) AS BLOB)`, n)
	if found := funde(t, db); len(found) != n {
		t.Errorf("%d Befunde, erwartet %d", len(found), n)
	}
	_, err := db.sealTable(frist(t), modelVon[Akte](db), func(r *sealedRow) bool { return r.invalid == nil })
	mussOk(t, err)
}

func TestSiegelBinaererTenant(t *testing.T) {
	t.Parallel()
	db, ctx := aktenDB(t)
	nurSQLite(t, db)
	a := neueAkte(t, db, ctx)
	ohneFunde(t, db)
	vonHand(t, db, `PRAGMA foreign_keys = OFF`, `UPDATE "akte" SET tenant_id = CAST(tenant_id AS BLOB)`)
	found := funde(t, db)
	if len(found) != 1 || found[0].ID != a.ID.String() || !strings.Contains(found[0].Err.Error(), "tenant_id") {
		t.Errorf("Befunde: %+v", found)
	}
}

// NULL und NaN sind verschieden, wo die Datenbank NaN speichert.
func TestSiegelNaNIstNichtNull(t *testing.T) {
	t.Parallel()
	db, ctx := aktenDB(t)
	nan := math.NaN()
	mit, ohne := &Akte{Name: "mit", Grenze: &nan}, &Akte{Name: "ohne"}
	mussEinfuegen(t, db, ctx, mit, ohne)
	mussLesen[Akte](t, db, ctx, mit.ID)
	mussLesen[Akte](t, db, ctx, ohne.ID)
	ohneFunde(t, db)
	setzeSpalte(t, db, "akte", "grenze", mit.ID, nil)
	setzeSpalte(t, db, "akte", "grenze", ohne.ID, nan)
	for _, id := range []ID{mit.ID, ohne.ID} {
		_, err := Repo[Akte](db).Get(ctx, id)
		if db.dial.name() == "sqlite" { // speichert NaN als NULL: nichts geändert
			mussOk(t, err)
			continue
		}
		mussIntegritaet(t, "Get", err)
	}
}

func TestSiegelZeitNurInGeschriebenerForm(t *testing.T) {
	t.Parallel()
	db, ctx := aktenDB(t)
	a := neueAkte(t, db, ctx)
	for _, form := range []string{"2026-03-04T05:06:07.100000000Z", "2026-03-04T05:06:07.1Z"} {
		setzeSpalte(t, db, "akte", "wann", a.ID, form)
		mussLesen[Akte](t, db, ctx, a.ID)
	}
	for _, form := range []string{"2026-03-04T5:06:07.100000000Z", "2026-03-04T05:06:07,100000000Z",
		"2026-03-04T05:06:07.1000000000Z", "2026-03-04T05:06:07.10Z", "2026-03-04T05:06:07.100000000+00:00"} {
		setzeSpalte(t, db, "akte", "wann", a.ID, form)
		_, err := Repo[Akte](db).Get(ctx, a.ID)
		mussIntegritaet(t, form, err)
	}
}
