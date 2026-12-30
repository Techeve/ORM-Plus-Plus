package orm

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// Ein abgebrochener Umbau zur partitionierten Tabelle hinterlässt die Zeilen
// in <tabelle>_vorgeo. Der nächste Migrate muss sie holen, an jeder Stelle,
// an der der Abbruch passieren kann.

const umbauZeilen = 450

var umbauRegionen = []RegionDecl{Region("eu-central"), Region("na")}

// umbauDB öffnet die Anlage mit Regionen, noch ohne Migrate.
func umbauDB(t *testing.T, store func() Driver) *DB {
	t.Helper()
	db, err := Open(store())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Ticket](db, EventSourced(), ticketEvents())
	Register[GeoFirma](db, CRUD())
	Register[GeoVertrag](db, CRUD())
	Topology(db, umbauRegionen...)
	return db
}

func abbruchBeimKopieren(t *testing.T, _ *DB, store func() Driver) {
	db := umbauDB(t, store)
	db.copyBatch = 100
	batches := 0
	db.afterCopyBatch = func() error {
		if batches++; batches == 2 {
			return errors.New("Abbruch mitten im Kopieren")
		}
		return nil
	}
	err := db.Migrate(context.Background())
	if err == nil || !strings.Contains(err.Error(), "Abbruch mitten") {
		t.Fatalf("Migrate: %v", err)
	}
	db.Close()
}

// abbruchNachWegbenennen stellt den Stand her, den rebuildPartitioned vor der
// Neuanlage hinterlässt.
func abbruchNachWegbenennen(t *testing.T, db *DB, _ func() Driver) {
	fks, err := db.dial.incomingFKs(db.q(), "geo_firma")
	if err != nil {
		t.Fatal(err)
	}
	for _, fk := range fks {
		mustExec(t, db, fmt.Sprintf(`ALTER TABLE %q DROP CONSTRAINT %q`, fk[0], fk[1]))
	}
	indexes, err := db.dial.tableIndexes(db.q(), "geo_firma")
	if err != nil {
		t.Fatal(err)
	}
	for _, ix := range indexes {
		mustExec(t, db, fmt.Sprintf(`ALTER INDEX %q RENAME TO %q`, ix, asideName(ix, asideGeo)))
	}
	mustExec(t, db, `ALTER TABLE "geo_firma" RENAME TO "geo_firma_vorgeo"`)
}

func abbruchNachNeuanlage(t *testing.T, db *DB, store func() Driver) {
	abbruchNachWegbenennen(t, db, store)
	Topology(db, umbauRegionen...)
	// Nur CREATE TABLE: ohne Indizes und ohne Partitionen.
	mustExec(t, db, createTableSQL(db, db.reg.models[reflect.TypeFor[GeoFirma]()])[0])
}

func TestGeoUmbauSetztNachAbbruchFort(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		abbrechen func(*testing.T, *DB, func() Driver)
		version   int
	}{
		{"mitten im Kopieren", abbruchBeimKopieren, 0},
		{"nach dem Wegbenennen", abbruchNachWegbenennen, 0},
		{"nach dem Wegbenennen, neue Schema-Version", abbruchNachWegbenennen, 2},
		{"nach der Neuanlage", abbruchNachNeuanlage, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			db0, _ := regionTestDB(t, store)
			if !partitioniert(db0) {
				t.Skip("ohne Partitionen gibt es nichts umzubauen")
			}
			firmenEinfuegen(t, db0, umbauZeilen)
			c.abbrechen(t, db0, store)
			db0.Close()

			db := umbauDB(t, store)
			if c.version > 0 {
				SchemaVersion(db, c.version)
			}
			if err := db.Migrate(context.Background()); err != nil {
				t.Fatalf("Fortsetzung: %v", err)
			}
			pruefeUmbau(t, db)
		})
	}
}

func pruefeUmbau(t *testing.T, db *DB) {
	t.Helper()
	bg := context.Background()
	var n int
	if err := db.q().QueryRowContext(bg, `SELECT COUNT(*) FROM geo_firma`).Scan(&n); err != nil || n != umbauZeilen {
		t.Fatalf("Zeilen = %d (%v), erwartet %d", n, err, umbauZeilen)
	}
	for table, want := range map[string]byte{"geo_firma": 'p', "geo_firma_vorgeo": 0} {
		if kind, err := db.dial.tableKind(db.q(), table); err != nil || kind != want {
			t.Fatalf("%s: relkind %q (%v), erwartet %q", table, kind, err, want)
		}
	}
	_, err := db.q().ExecContext(bg,
		`INSERT INTO geo_firma (id, name, tenant_id, geo) VALUES (?, 'Firma 00000', ?, 'eu-central')`,
		NewID().String(), SingleTenant.String())
	if err == nil {
		t.Fatal("Dublette angenommen: der Unique-Index fehlt")
	}
}

// Indexnamen über 63 Zeichen: die Marke darf beim Beiseitelegen nicht
// weggekürzt werden.
type GeoLang struct {
	ID                                                   ID     `orm:"pk"`
	BezeichnungMitSehrVielTextFuerEinenLangenIndexnamenA string `orm:"index"`
	BezeichnungMitSehrVielTextFuerEinenLangenIndexnamenB string `orm:"index"`
	BezeichnungMitSehrVielTextFuerEinenLangenIndexnamenC string `orm:"unique"`
}

func langDB(t *testing.T, store func() Driver, version int, regions []RegionDecl, opts ...ModelOption) (*DB, context.Context) {
	t.Helper()
	db, err := Open(store())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	Register[GeoLang](db, CRUD(), opts...)
	if len(regions) > 0 {
		Topology(db, regions...)
	}
	SchemaVersion(db, version)
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate v%d: %v", version, err)
	}
	return db, WithTenant(context.Background(), SingleTenant)
}

func TestGeoUmbauMitLangenIndexnamen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ctx := langDB(t, store, 1, nil)
	x := &GeoLang{BezeichnungMitSehrVielTextFuerEinenLangenIndexnamenC: "eins"}
	if err := Repo[GeoLang](db).Insert(ctx, x); err != nil {
		t.Fatal(err)
	}
	db.Close()

	// Hin zur partitionierten Tabelle und zurück zur ungeteilten.
	db1, _ := langDB(t, store, 1, umbauRegionen)
	db1.Close()
	db2, ctx2 := langDB(t, store, 2, umbauRegionen, GeoGlobal())
	got, err := Repo[GeoLang](db2).Get(ctx2, x.ID)
	if err != nil || got.BezeichnungMitSehrVielTextFuerEinenLangenIndexnamenC != "eins" {
		t.Fatalf("nach beiden Umbauten: %+v (%v)", got, err)
	}
}

func TestAsideName(t *testing.T) {
	t.Parallel()
	if got := asideName("geo_firma", asideGeo); got != "geo_firma_vorgeo" {
		t.Errorf("kurzer Name: %q", got)
	}
	long := strings.Repeat("x", 62)
	seen := map[string]bool{}
	for _, name := range []string{long, long + "a", long + "b"} {
		got := asideName(name, asideGlobal)
		if len(got) > pgMaxName || !strings.HasSuffix(got, asideGlobal) || seen[got] {
			t.Errorf("asideName(%q) = %q", name, got)
		}
		seen[got] = true
	}
}

// Entsteht während eines unterbrochenen Umbaus derselbe eindeutige Wert neu,
// nennt Migrate Tabelle und Spalten, die Alt-Tabelle bleibt stehen. Nach dem
// Bereinigen läuft der Umbau zu Ende.
func TestUmbauMeldetDoppelteWerte(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	alt, ctx := regionTestDB(t, store)
	if !partitioniert(alt) {
		t.Skip("braucht Partitionen: SQLite baut nicht um")
	}
	for _, name := range []string{"Wert-1", "Wert-2", "Wert-3", "Wert-4"} {
		if err := Repo[GeoFirma](alt).Insert(ctx, &GeoFirma{Name: name}); err != nil {
			t.Fatal(err)
		}
	}
	alt.Close()

	db := umbauDB(t, store)
	db.copyBatch = 1
	db.afterCopyBatch = func() error { return errors.New("Abbruch mitten im Kopieren") }
	if err := db.Migrate(bg); err == nil || !strings.Contains(err.Error(), "Abbruch mitten") {
		t.Fatalf("Vorlauf: %v", err)
	}
	mustExec(t, db, `INSERT INTO geo_firma (id, name, tenant_id, geo)
		SELECT 'neu', name, tenant_id, geo FROM geo_firma_vorgeo
		WHERE id NOT IN (SELECT id FROM geo_firma) ORDER BY id DESC LIMIT 1`)
	db.afterCopyBatch = nil

	err := db.Migrate(bg)
	if !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("Migrate: %v, erwartet ErrUniqueConflict", err)
	}
	for _, teil := range []string{"geo_firma_vorgeo", "name", "bereinigen"} {
		if !strings.Contains(err.Error(), teil) {
			t.Errorf("Meldung ohne %q: %v", teil, err)
		}
	}
	if strings.Contains(err.Error(), "Wert-") {
		t.Errorf("Meldung enthält einen Wert: %v", err)
	}
	mustExec(t, db, `DELETE FROM geo_firma WHERE id = 'neu'`)
	if err := db.Migrate(bg); err != nil {
		t.Fatalf("Migrate nach dem Bereinigen: %v", err)
	}
	if n, err := Repo[GeoFirma](db).Query(ctx).Count(); err != nil || n != 4 {
		t.Errorf("Firmen: %d (%v), erwartet 4", n, err)
	}
}
