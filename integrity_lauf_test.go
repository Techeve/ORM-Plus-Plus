package orm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// Versiegeln und Umstellen enden auch bei laufendem Betrieb und scheitern nicht
// an einer einzelnen Zeile.

type Buchung struct {
	ID     ID `orm:"pk"`
	Name   string
	Geheim string `orm:"encrypted"`
	Wann   time.Time
}

func buchungDB(t *testing.T, n int) (*DB, context.Context) {
	t.Helper()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Buchung](db, CRUD(), Verified()) }, siegelSchluessel)
	ctx := WithTenant(context.Background(), SingleTenant)
	for range n {
		mussEinfuegen(t, db, ctx, &Buchung{Name: "p", Geheim: "gold", Wann: time.Now()})
	}
	return db, ctx
}

// zulauf legt nach jeder Änderung einer Zeile deren alten Stand unter neuem,
// höherem Schlüssel an; bei 200 Zeilen ist Schluss, damit auch ein Fehler endet.
func zulauf(t *testing.T, db *DB, table string) {
	t.Helper()
	cols, err := db.dial.tableColumns(db.q(), table)
	mussOk(t, err)
	var names, values []string
	for _, c := range cols {
		names, values = append(names, `"`+c+`"`), append(values, `OLD."`+c+`"`)
		if c == "id" {
			values[len(values)-1] = fmt.Sprintf(`'z' || (SELECT 100000 + count(*) FROM %q)`, table)
		}
	}
	insert := fmt.Sprintf(`INSERT INTO %q (%s) SELECT %s WHERE (SELECT count(*) FROM %q) < 200`,
		table, strings.Join(names, ", "), strings.Join(values, ", "), table)
	if db.dial.name() == "sqlite" {
		vonHand(t, db, fmt.Sprintf(`CREATE TRIGGER zulauf AFTER UPDATE ON %q BEGIN %s; END`, table, insert))
		return
	}
	nachJederAenderung(t, db, table, "zulauf", "", insert)
}

// nachJederAenderung legt auf PostgreSQL und YugabyteDB einen Trigger an.
func nachJederAenderung(t *testing.T, db *DB, table, name, when, stmt string) {
	t.Helper()
	body := strings.ReplaceAll("BEGIN "+stmt+"; RETURN NULL; END", "'", "''")
	vonHand(t, db, fmt.Sprintf(`CREATE FUNCTION %s_fn() RETURNS trigger LANGUAGE plpgsql AS '%s'`, name, body),
		fmt.Sprintf(`CREATE TRIGGER %s AFTER UPDATE ON %q FOR EACH ROW %s EXECUTE FUNCTION %[1]s_fn()`, name, table, when))
}

func anzahlWo(t *testing.T, db *DB, table, cond string) (n int) {
	t.Helper()
	mussOk(t, db.q().QueryRowContext(context.Background(),
		fmt.Sprintf(`SELECT count(*) FROM %q WHERE %s`, table, cond)).Scan(&n))
	return n
}

func TestSiegelVersiegelnEndetBeiZulauf(t *testing.T) {
	t.Parallel()
	db, _ := buchungDB(t, 4)
	zulauf(t, db, "buchung")
	_, err := db.sealTable(frist(t), modelVon[Buchung](db), func(r *sealedRow) bool { return r.invalid == nil })
	mussOk(t, err)
	if n := anzahlWo(t, db, "buchung", "1 = 1"); n != 8 {
		t.Errorf("%d Zeilen, erwartet 8: nur der Bestand vom Anfang", n)
	}
}

func TestSiegelBindenEndetBeiZulauf(t *testing.T) {
	t.Parallel()
	db, _ := buchungDB(t, 4)
	blob, err := sealValue(db.opts.keys, []byte("alt"), cipherUnbound, nil)
	mussOk(t, err)
	_, err = db.q().ExecContext(context.Background(), `UPDATE "buchung" SET "geheim" = ?`, blob)
	mussOk(t, err)
	zulauf(t, db, "buchung")
	_, err = db.bindTable(frist(t), modelVon[Buchung](db), 2)
	mussOk(t, err)
	if n := anzahlWo(t, db, "buchung", "1 = 1"); n != 8 {
		t.Errorf("%d Zeilen, erwartet 8", n)
	}
}

func TestSiegelZeitumstellungEndetBeiZulauf(t *testing.T) {
	t.Parallel()
	db, _ := buchungDB(t, 4)
	vonHand(t, db, `UPDATE "buchung" SET "wann" = '2026-03-04T05:06:07Z'`)
	zulauf(t, db, "buchung")
	mussOk(t, db.fixTimes(frist(t), modelVon[Buchung](db), 2))
	if n := anzahlWo(t, db, "buchung", "1 = 1"); n != 8 {
		t.Errorf("%d Zeilen, erwartet 8", n)
	}
}

// Eine ständig geänderte Zeile bleibt liegen; der Rest wird gebunden.
func TestSiegelUmkaempfteZeileHaeltDieBindungNichtAuf(t *testing.T) {
	t.Parallel()
	db, ctx := buchungDB(t, 0)
	m := modelVon[Buchung](db)
	alle := []*Buchung{{Name: "a"}, {Name: "umkaempft"}, {Name: "c"}}
	mussEinfuegen(t, db, ctx, alle...)
	blob, err := sealValue(db.opts.keys, []byte("alt"), cipherUnbound, nil)
	mussOk(t, err)
	for _, p := range alle {
		setzeSpalte(t, db, "buchung", "geheim", p.ID, blob)
	}
	uebergehen(t, db, "buchung", alle[1].ID)
	clean, err := db.bindTable(frist(t), m, 10)
	mussOk(t, err)
	if clean {
		t.Error("Tabelle gilt als fertig, obwohl eine Zeile ungebunden ist")
	}
	for i, p := range alle {
		gebunden := rohwert(t, db, "buchung", "geheim", p.ID.String())[0] == cipherBound
		if gebunden == (i == 1) {
			t.Errorf("Zeile %s: gebunden = %v", p.Name, gebunden)
		}
	}
}

// uebergehen lässt jede Änderung an der Zeile ins Leere laufen.
func uebergehen(t *testing.T, db *DB, table string, id ID) {
	t.Helper()
	when := fmt.Sprintf(`WHEN (OLD."id" = '%s')`, id)
	if db.dial.name() == "sqlite" {
		vonHand(t, db, fmt.Sprintf(`CREATE TRIGGER halt BEFORE UPDATE ON %q %s BEGIN SELECT RAISE(IGNORE); END`, table, when))
		return
	}
	vonHand(t, db, `CREATE FUNCTION halt_fn() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END'`,
		fmt.Sprintf(`CREATE TRIGGER halt BEFORE UPDATE ON %q FOR EACH ROW %s EXECUTE FUNCTION halt_fn()`, table, when))
}

func TestSiegelBinaeresGeoBeendetDenDurchlauf(t *testing.T) {
	t.Parallel()
	db, _ := buchungDB(t, 1)
	nurSQLite(t, db)
	vonHand(t, db, `UPDATE "buchung" SET geo = CAST(geo AS BLOB)`)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err := db.sealTable(ctx, modelVon[Buchung](db), func(r *sealedRow) bool { return r.invalid == nil })
	mussOk(t, err)
	if found := funde(t, db); len(found) != 1 || !strings.Contains(found[0].Err.Error(), "geo") {
		t.Errorf("Befunde: %+v", found)
	}
}

type Einstellung struct {
	ID    ID `orm:"pk"`
	Name  string
	Werte json.RawMessage `orm:"json"`
}

// Bestand, der sich nicht versiegeln lässt, wird gesammelt genannt; der Rest ist versiegelt.
func TestSiegelNenntAlleNichtVersiegelbarenZeilen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	db := mussStarten(t, store, func(db *DB) { Register[Einstellung](db, CRUD()) })
	nurSQLite(t, db)
	alle := []*Einstellung{{Name: "a"}, {Name: "b"}, {Name: "c"}}
	mussEinfuegen(t, db, ctx, alle...)
	for _, e := range []*Einstellung{alle[0], alle[2]} {
		setzeSpalte(t, db, "einstellung", "werte", e.ID, `{"a":1,"a":2}`)
	}
	mussOk(t, db.Close())
	db = mussStarten(t, store, func(db *DB) {
		Register[Einstellung](db, CRUD(), Verified(SealOnly()))
		SchemaVersion(db, 2)
	}, siegelSchluessel)
	mussOk(t, db.FinalizeMigration(frist(t), 2))
	n, err := db.SealExisting(frist(t))
	if n != 1 || !errors.Is(err, ErrIntegrity) {
		t.Fatalf("SealExisting: %d %v, erwartet 1 und ErrIntegrity", n, err)
	}
	for _, e := range []*Einstellung{alle[0], alle[2]} {
		if !strings.Contains(err.Error(), e.ID.String()) {
			t.Errorf("Meldung nennt %s nicht: %v", e.ID, err)
		}
	}
	mark, err := db.readProgress(context.Background(), 0, sealedMark+"einstellung")
	mussOk(t, err)
	if mark.state == "done" {
		t.Error("Tabelle gilt als versiegelt")
	}
}

// Dieselbe ID bei zwei Mandanten in zwei Regionen sind zwei Zeilen.
func TestSiegelGleicherSchluesselZweierMandanten(t *testing.T) {
	t.Parallel()
	db := zweiRegionen(t, newTestStore(t), func(db *DB) { Register[Buchung](db, CRUD(), Verified(SealOnly())) }, siegelSchluessel)
	mussOk(t, db.Migrate(frist(t)))
	nurPartitioniert(t, db)
	id := NewID()
	for _, region := range []string{"eu-central", "na"} {
		tenant, err := db.Tenants().Create(context.Background(), TenantInfo{Name: region})
		mussOk(t, err)
		ctx := WithGeo(WithTenant(context.Background(), tenant.ID), region)
		mussEinfuegen(t, db, ctx, &Buchung{ID: id, Name: region, Wann: time.Now()})
	}
	vonHand(t, db, `UPDATE "buchung" SET row_mac = NULL`)
	n, err := db.SealExisting(frist(t))
	if n != 2 || err != nil {
		t.Fatalf("SealExisting: %d %v, erwartet 2", n, err)
	}
	ohneFunde(t, db)
}
