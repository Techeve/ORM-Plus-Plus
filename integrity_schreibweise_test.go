package orm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"
)

// Am gespeicherten Wert gilt nur die Schreibweise, die ORM++ selbst verwendet,
// ohne dass Werte aus älteren Ständen zu Befunden werden.

type Freigabe struct{ Von string }

type Zaehlwerk struct{ C []int }

type Antrag struct {
	ID       ID `orm:"pk"`
	Name     string
	Freigabe *Freigabe `orm:"json"`
	Zaehler  Zaehlwerk `orm:"json"`
	Anhang   []byte
	Bild     *[]byte `orm:"encrypted"`
	Mail     string  `orm:"encrypted,lookup"`
	Geheim   string  `orm:"encrypted"`
	Beginn   time.Time
}

func antragSetup(db *DB) { Register[Antrag](db, CRUD(), Verified()) }

func antragDB(t *testing.T) (func() Driver, *DB, context.Context) {
	t.Helper()
	store := newTestStore(t)
	return store, mussStarten(t, store, antragSetup, siegelSchluessel), WithTenant(context.Background(), SingleTenant)
}

func neuerAntrag(t *testing.T, db *DB, ctx context.Context) *Antrag {
	t.Helper()
	a := &Antrag{Name: "a", Zaehler: Zaehlwerk{C: []int{1, 12}}, Anhang: []byte("abc"), Geheim: "gold",
		Beginn: time.Date(2026, 3, 4, 5, 6, 7, 100_000_000, time.UTC)}
	mussEinfuegen(t, db, ctx, a)
	return a
}

// nachUmstellung startet neu, als lägen die Umstellungen einen Tag zurück.
func nachUmstellung(t *testing.T, db *DB, store func() Driver, setup func(*DB)) *DB {
	t.Helper()
	_, err := db.q().ExecContext(context.Background(), `UPDATE ormpp_migration_progress SET last_key = ?
		WHERE version = 0 AND step NOT LIKE 'sealed:%'`, nowUTC().Add(-reformatSettle-time.Hour).Format(timeFormat))
	mussOk(t, err)
	mussOk(t, db.Close())
	return mussStarten(t, store, setup, siegelSchluessel)
}

// verfaelscht setzt die Spalte auf den SQL-Ausdruck und erwartet, dass Lesen und Prüfen es melden.
func verfaelscht(t *testing.T, db *DB, ctx context.Context, column, expr string, id ID) {
	t.Helper()
	vonHand(t, db, fmt.Sprintf(`UPDATE "antrag" SET %q = %s WHERE "id" = '%s'`, column, expr, id))
	_, err := Repo[Antrag](db).Get(ctx, id)
	mussIntegritaet(t, column+" = "+expr, err)
	if found := funde(t, db); len(found) != 1 || found[0].ID != id.String() {
		t.Errorf("%s = %s: Befunde %+v", column, expr, found)
	}
}

func TestSiegelNullIstNichtJSONNull(t *testing.T) {
	t.Parallel()
	for _, text := range []string{"'null'", "' null '"} {
		t.Run(text, func(t *testing.T) {
			t.Parallel()
			store, db, ctx := antragDB(t)
			if text != "'null'" && db.dial.name() != "sqlite" {
				t.Skip("JSONB kennt nur eine Schreibweise")
			}
			a := neuerAntrag(t, db, ctx)
			db = nachUmstellung(t, db, store, antragSetup)
			ohneFunde(t, db)
			verfaelscht(t, db, ctx, "freigabe", text, a.ID)
		})
	}
}

// Bis v1.5 schrieb ORM++ für einen nil-Zeiger 'null'.
func TestSiegelAltesJSONNullWirdNull(t *testing.T) {
	t.Parallel()
	store, db, ctx := antragDB(t)
	a := neuerAntrag(t, db, ctx)
	vonHand(t, db, `UPDATE "antrag" SET "freigabe" = 'null'`)
	mussOk(t, db.Close())
	db = mussStarten(t, store, antragSetup, siegelSchluessel)
	ohneFunde(t, db)
	n, err := Query[Antrag](db, ctx).Where(IsNull("Freigabe")).Count()
	if err != nil || n != 1 {
		t.Fatalf("IsNull: %d %v, erwartet 1", n, err)
	}
	mussLesen[Antrag](t, db, ctx, a.ID)
}

// Der fertige Spaltenwert "null" in UpdateSet ist dasselbe wie nil.
func TestSiegelUpdateSetSchreibtNullStattJSONNull(t *testing.T) {
	t.Parallel()
	store, db, ctx := antragDB(t)
	a := neuerAntrag(t, db, ctx)
	db = nachUmstellung(t, db, store, antragSetup)
	for _, wert := range []any{"null", []byte("null"), json.RawMessage(" null ")} {
		if _, err := Query[Antrag](db, ctx).UpdateSet(Set("Freigabe", wert)); err != nil {
			t.Fatalf("UpdateSet %T: %v", wert, err)
		}
		mussLesen[Antrag](t, db, ctx, a.ID)
		n, err := Query[Antrag](db, ctx).Where(IsNull("Freigabe")).Count()
		if err != nil || n != 1 {
			t.Fatalf("%T: IsNull %d %v, erwartet 1", wert, n, err)
		}
	}
}

func TestSiegelLeererBlobIstNichtNull(t *testing.T) {
	t.Parallel()
	for _, column := range []string{"mail_lookup", "bild"} {
		t.Run(column, func(t *testing.T) {
			t.Parallel()
			store, db, ctx := antragDB(t)
			a := neuerAntrag(t, db, ctx)
			db = nachUmstellung(t, db, store, antragSetup)
			verfaelscht(t, db, ctx, column, db.dial.zeroLiteral(kBlob), a.ID)
		})
	}
}

// Bis die leeren Werte aufgefüllt sind, kann ein leerer Blob dort noch stehen.
func TestSiegelLeererBlobBleibtBisZumAuffuellenGueltig(t *testing.T) {
	t.Parallel()
	store, db, ctx := antragDB(t)
	a := neuerAntrag(t, db, ctx)
	vonHand(t, db, `UPDATE "antrag" SET "bild" = `+db.dial.zeroLiteral(kBlob))
	mussOk(t, db.Close())
	db = mussStarten(t, store, antragSetup, siegelSchluessel)
	ohneFunde(t, db)
	mussLesen[Antrag](t, db, ctx, a.ID)
}

func zusagePflicht(db *DB) {
	type Zusage struct {
		ID       ID `orm:"pk"`
		Name     string
		Freigabe Freigabe `orm:"json"`
	}
	Register[Zusage](db, CRUD(), Verified())
	SchemaVersion(db, 2)
}

type Zusage struct {
	ID       ID `orm:"pk"`
	Name     string
	Freigabe *Freigabe `orm:"json"`
}

func zusageWahlweise(db *DB) {
	Register[Zusage](db, CRUD(), Verified())
	SchemaVersion(db, 3)
}

// Eine Spalte, die noch NOT NULL ist, behält ihr 'null' und bleibt gültig.
func TestSiegelAltesJSONNullInPflichtspalteBleibtGueltig(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	type ZusageAlt struct {
		ID   ID `orm:"pk"`
		Name string
	}
	var db *DB
	{
		type Zusage ZusageAlt
		db = mussStarten(t, store, func(db *DB) { Register[Zusage](db, CRUD(), Verified()) }, siegelSchluessel)
		mussEinfuegen(t, db, ctx, &Zusage{Name: "alt"})
	}
	for _, setup := range []func(*DB){zusagePflicht, zusageWahlweise} {
		mussOk(t, db.Close())
		db = mussStarten(t, store, setup, siegelSchluessel)
		mussOk(t, db.FinalizeMigration(frist(t), db.schemaVersion))
	}
	ohneFunde(t, db)
	list, err := Query[Zusage](db, ctx).All()
	if err != nil || len(list) != 1 {
		t.Fatalf("All: %d %v", len(list), err)
	}
}

func TestSiegelTextInBinaerspalte(t *testing.T) {
	t.Parallel()
	for _, column := range []string{"anhang", "mail_lookup", "geheim"} {
		t.Run(column, func(t *testing.T) {
			t.Parallel()
			_, db, ctx := antragDB(t)
			nurSQLite(t, db)
			a := &Antrag{Name: "a", Anhang: []byte("abc"), Mail: "a@example.org", Geheim: "gold"}
			mussEinfuegen(t, db, ctx, a)
			verfaelscht(t, db, ctx, column, fmt.Sprintf("CAST(%q AS TEXT)", column), a.ID)
		})
	}
}

func TestSiegelKurzeZeitNurBisZurUmstellung(t *testing.T) {
	t.Parallel()
	store, db, ctx := antragDB(t)
	a := neuerAntrag(t, db, ctx)
	const kurz = "'2026-03-04T05:06:07.1Z'"
	vonHand(t, db, `UPDATE "antrag" SET "beginn" = `+kurz)
	mussLesen[Antrag](t, db, ctx, a.ID)
	db = nachUmstellung(t, db, store, antragSetup) // stellt die Zeile um
	mussLesen[Antrag](t, db, ctx, a.ID)
	ohneFunde(t, db)
	verfaelscht(t, db, ctx, "beginn", kurz, a.ID)
}

// Ein nachträglich ergänzter default steht wie geschrieben in den Bestandszeilen.
func TestSiegelZeitDefaultBleibtGueltig(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	var id ID
	{
		type Frist struct {
			ID   ID `orm:"pk"`
			Name string
			Seit time.Time
		}
		db := mussStarten(t, store, func(db *DB) { Register[Frist](db, CRUD(), Verified()) }, siegelSchluessel)
		x := &Frist{Name: "x", Seit: time.Now()}
		mussEinfuegen(t, db, ctx, x)
		id = x.ID
		mussOk(t, db.Close())
	}
	type Frist struct {
		ID   ID `orm:"pk"`
		Name string
		Seit time.Time
		Ende *time.Time `orm:"default=2030-01-01T00:00:00Z"`
	}
	setup := func(db *DB) {
		Register[Frist](db, CRUD(), Verified())
		SchemaVersion(db, 2)
	}
	db := mussStarten(t, store, setup, siegelSchluessel)
	db = nachUmstellung(t, db, store, setup)
	ohneFunde(t, db)
	if x := mussLesen[Frist](t, db, ctx, id); x.Ende == nil || x.Ende.Year() != 2030 {
		t.Fatalf("Ende: %v", x.Ende)
	}
}

// 1.0 hat denselben Hash wie 1, lässt sich aber nicht in ein Ganzzahlfeld lesen.
func TestSiegelGebrocheneZahlImGanzzahlfeld(t *testing.T) {
	t.Parallel()
	_, db, ctx := antragDB(t)
	a := neuerAntrag(t, db, ctx)
	ohneFunde(t, db)
	verfaelscht(t, db, ctx, "zaehler", `'{"C":[1.0,12]}'`, a.ID)
	for _, err := range Query[Antrag](db, ctx).Iter() {
		if !errors.Is(err, ErrIntegrity) {
			t.Errorf("Iter: %v, erwartet ErrIntegrity", err)
		}
	}
}

// Schrieb eine ältere Instanz nach der Umstellung noch 'null', versiegelt SealExisting auch das.
func TestVersiegelnNimmtSpaetesNullMit(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	setup := func(db *DB) { Register[Antrag](db, CRUD(), Verified(SealOnly())) }
	db, ctx := mussStarten(t, store, setup, siegelSchluessel), WithTenant(bg, SingleTenant)
	db = nachUmstellung(t, db, store, setup)
	a := neuerAntrag(t, db, ctx)
	vonHand(t, db, `UPDATE "antrag" SET "freigabe" = 'null', "row_mac" = NULL`)

	n, err := db.SealExisting(bg)
	if err != nil || n != 1 {
		t.Fatalf("SealExisting: %d %v", n, err)
	}
	db = nachUmstellung(t, db, store, antragSetup)
	if got := mussLesen[Antrag](t, db, ctx, a.ID); got.Freigabe != nil {
		t.Errorf("Freigabe: %+v", got.Freigabe)
	}
}
