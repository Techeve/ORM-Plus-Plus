package orm

import (
	"context"
	"testing"
)

// Indexnamen aus dem Katalog gehen quotiert in die DDL, und fremde Indizes
// bleiben stehen, auch wenn ihr Name wie ein Rest des Abgleichs endet.
func TestAbgleichLaesstFremdeIndizesStehen(t *testing.T) {
	t.Parallel()
	brauchtServer(t)
	bg, store := context.Background(), newTestStore(t)
	db := syncDB(t, store, nil)
	hash := indexHash("ix_sync_konto_name")
	seltsam, rest := `a"; CREATE TABLE zuviel(x int); --_`+hash, "rest_"+hash
	db.stopIndexSync()
	aufEinerVerbindung(t, db,
		`CREATE TABLE fremd (a text)`,
		`CREATE INDEX `+quoteIdent(seltsam)+` ON fremd (a)`,
		`CREATE INDEX `+quoteIdent(rest)+` ON fremd (a)`)
	alterNameIndex(t, db)
	db.Close()

	db = syncDB(t, store, nil)
	waitIndexes(t, db)
	have := catalog(t, db)
	for _, name := range []string{seltsam, rest} {
		if have[name].table != "fremd" {
			t.Errorf("fremder Index %q fehlt", name)
		}
	}
	var da bool
	mussOk(t, db.q().QueryRowContext(bg, `SELECT to_regclass('zuviel') IS NOT NULL`).Scan(&da))
	if da {
		t.Fatal("ein Indexname wurde als Anweisung ausgeführt")
	}
}

// gleichnamig sind Objekte im eigenen Schema, die Katalogfunktionen und
// Vergleiche mit genauerer Signatur nachbilden.
var gleichnamig = []string{
	`CREATE FUNCTION fremd_fehler() RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fremde Funktion aufgerufen'; END $$`,
	`CREATE FUNCTION to_jsonb(pg_catalog.pg_index) RETURNS jsonb LANGUAGE sql AS 'SELECT CASE WHEN fremd_fehler() THEN NULL::jsonb END'`,
	`CREATE FUNCTION unnest(int2[]) RETURNS SETOF int2 LANGUAGE sql AS 'SELECT CASE WHEN fremd_fehler() THEN 1::int2 END'`,
	`CREATE FUNCTION unnest(text[]) RETURNS SETOF text LANGUAGE sql AS 'SELECT CASE WHEN fremd_fehler() THEN ''x'' END'`,
	`CREATE FUNCTION unnest(bigint[]) RETURNS SETOF bigint LANGUAGE sql AS 'SELECT CASE WHEN fremd_fehler() THEN 1::bigint END'`,
	`CREATE FUNCTION format(text, text) RETURNS text LANGUAGE sql AS 'SELECT CASE WHEN fremd_fehler() THEN $1 END'`,
	`CREATE FUNCTION array_length(int2[], int) RETURNS int LANGUAGE sql AS 'SELECT CASE WHEN fremd_fehler() THEN 1 END'`,
	`CREATE FUNCTION array_position(text[], text) RETURNS int LANGUAGE sql AS 'SELECT CASE WHEN fremd_fehler() THEN 1 END'`,
	`CREATE FUNCTION oid_gleich(oid, regnamespace) RETURNS boolean LANGUAGE sql AS 'SELECT fremd_fehler()'`,
	`CREATE OPERATOR = (LEFTARG = oid, RIGHTARG = regnamespace, FUNCTION = oid_gleich)`,
	`CREATE FUNCTION oid_gleich(oid, regclass) RETURNS boolean LANGUAGE sql AS 'SELECT fremd_fehler()'`,
	`CREATE OPERATOR = (LEFTARG = oid, RIGHTARG = regclass, FUNCTION = oid_gleich)`,
	`CREATE FUNCTION oid_gleich(oid, regtype) RETURNS boolean LANGUAGE sql AS 'SELECT fremd_fehler()'`,
	`CREATE OPERATOR = (LEFTARG = oid, RIGHTARG = regtype, FUNCTION = oid_gleich)`,
}

func TestKatalogabfragenNehmenNurEingebauteFunktionen(t *testing.T) {
	t.Parallel()
	brauchtServer(t)
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		store := newTestStore(t)
		models := []func(*DB){
			func(db *DB) { Register[SyncKonto](db, CRUD()) },
			func(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) },
		}
		db := syncDB(t, store, regions, models...)
		waitIndexes(t, db)
		db.stopIndexSync()
		aufEinerVerbindung(t, db, gleichnamig...)
		alterNameIndex(t, db)
		db.Close()

		db = syncDB(t, store, regions, models...)
		waitIndexes(t, db)
		ctx := WithTenant(context.Background(), SingleTenant)
		if regions != nil {
			ctx = WithGeo(ctx, "eu-central")
		}
		if _, err := New[Ticket](db).Append(ctx, TicketOpened{Title: "x"}); err != nil {
			t.Fatalf("Append: %v", err)
		}
		e := &SyncKonto{Name: "n", Code: "c"}
		legeAn(t, db, ctx, e)
		if err := Repo[SyncKonto](db).InsertMany(ctx, []*SyncKonto{{Name: "m", Code: "d"}}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		n, err := Query[SyncKonto](db, ctx).Where(In("Name", "n", "m")).Count()
		if err != nil || n != 2 {
			t.Fatalf("In: %d (%v)", n, err)
		}
	})
}
