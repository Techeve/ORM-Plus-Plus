package orm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
)

// Plattformmodelle wechseln von GeoScoped (partitioniert) auf GeoGlobal
// (eine Tabelle, Standardplatzierung): Migrate baut die Bestands-Tabelle um
// (Umkehrung von rebuildPartitioned) oder bricht verständlich ab.

func globalTestDB(t *testing.T, store func() Driver, global bool, version int) (*DB, context.Context) {
	t.Helper()
	db, err := Open(store())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	var opts []ModelOption
	if global {
		opts = append(opts, GeoGlobal())
	}
	Register[GeoFirma](db, CRUD(), opts...)
	Register[GeoVertrag](db, CRUD())
	Topology(db, Region("eu-central"), Region("na"))
	SchemaVersion(db, version)
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate (global=%t): %v", global, err)
	}
	return db, WithTenant(context.Background(), SingleTenant)
}

func TestGeoGlobalUmbauBestehenderTabelle(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)

	db1, ctx1 := globalTestDB(t, store, false, 1)
	a, b := &GeoFirma{Name: "A"}, &GeoFirma{Name: "B"}
	if err := Repo[GeoFirma](db1).Insert(WithGeo(ctx1, "eu-central"), a); err != nil {
		t.Fatal(err)
	}
	if err := Repo[GeoFirma](db1).Insert(WithGeo(ctx1, "na"), b); err != nil {
		t.Fatal(err)
	}
	v := &GeoVertrag{FirmaID: a.ID, Nummer: "V-1"}
	if err := Repo[GeoVertrag](db1).Insert(WithGeo(ctx1, "eu-central"), v); err != nil {
		t.Fatal(err)
	}
	if partitioniert(db1) {
		if kind, _ := db1.dial.tableKind(db1.q(), "geo_firma"); kind != 'p' {
			t.Fatalf("Ausgangslage: relkind %q, erwartet 'p'", kind)
		}
	}
	db1.Close()

	db2, ctx2 := globalTestDB(t, store, true, 2)
	if partitioniert(db2) {
		if kind, _ := db2.dial.tableKind(db2.q(), "geo_firma"); kind != 'r' {
			t.Fatalf("nach dem Umbau: relkind %q, erwartet 'r' (unpartitioniert)", kind)
		}
		if kind, _ := db2.dial.tableKind(db2.q(), "geo_firma_vorglobal"); kind != 0 {
			t.Fatal("Umbau-Rest geo_firma_vorglobal existiert noch")
		}
	}
	var n int
	if err := db2.q().QueryRowContext(bg, `SELECT COUNT(*) FROM geo_firma`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("Zeilen nach Umbau = %d (%v)", n, err)
	}
	// Die Zeilen behalten ihr Geo-Etikett.
	var geo string
	if err := db2.q().QueryRowContext(bg, `SELECT geo FROM geo_firma WHERE id = ?`, b.ID.String()).Scan(&geo); err != nil || geo != "na" {
		t.Fatalf("Geo von B = %q (%v)", geo, err)
	}
	// Lesen und Schreiben ohne Rücksicht auf die Region der Zeile.
	if got, err := Repo[GeoFirma](db2).Get(WithGeo(ctx2, "eu-central"), b.ID); err != nil || got.Name != "B" {
		t.Fatalf("Get von B unter eu-central: %v (%v)", got, err)
	}
	if err := Repo[GeoFirma](db2).Upsert(WithGeo(ctx2, "eu-central"), &GeoFirma{ID: b.ID, Name: "B2"}); err != nil {
		t.Fatalf("Upsert nach Umbau: %v", err)
	}
	if err := Repo[GeoFirma](db2).Insert(WithGeo(ctx2, "na"), &GeoFirma{Name: "A"}); err == nil {
		t.Fatal("Unique über Regionen: doppelter Name wurde angenommen")
	}
	// Die Kaskade läuft über den nachgezogenen Fremdschlüssel.
	if err := Repo[GeoFirma](db2).Delete(ctx2, a.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := Repo[GeoVertrag](db2).Get(ctx2, v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Kaskade nach Umbau: %v", err)
	}
}

// Verletzen Bestandszeilen die jetzt globale Eindeutigkeit (zwei Regionen,
// derselbe Name), bricht Migrate verständlich ab und setzt nach der
// Bereinigung fort.
func TestGeoGlobalUmbauBrichtBeiDublettenAbUndSetztFort(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	db1, ctx1 := globalTestDB(t, store, false, 1)
	if !partitioniert(db1) {
		t.Skip("Dubletten über Regionen gibt es nur auf partitionierten Backends")
	}
	if err := Repo[GeoFirma](db1).Insert(WithGeo(ctx1, "eu-central"), &GeoFirma{Name: "Doppelt"}); err != nil {
		t.Fatal(err)
	}
	// Am Engine-Check vorbei, wie bei einem Wettlauf zweier Knoten.
	if _, err := db1.q().ExecContext(bg, `INSERT INTO geo_firma (id, name, tenant_id, geo) VALUES (?, 'Doppelt', ?, 'na')`,
		NewID().String(), SingleTenant.String()); err != nil {
		t.Fatal(err)
	}
	db1.Close()

	db2, err := Open(store())
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	Register[GeoFirma](db2, CRUD(), GeoGlobal())
	Register[GeoVertrag](db2, CRUD())
	Topology(db2, Region("eu-central"), Region("na"))
	SchemaVersion(db2, 2)
	err = db2.Migrate(bg)
	if err == nil {
		t.Fatal("Migrate lief trotz Dubletten durch")
	}
	for _, want := range []string{"geo_firma", "geo_firma_vorglobal", "Eindeutigkeit"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("Fehlermeldung nennt %q nicht: %v", want, err)
		}
	}
	// Bereinigen und fortsetzen.
	if _, err := db2.q().ExecContext(bg, `DELETE FROM geo_firma_vorglobal WHERE geo = 'na'`); err != nil {
		t.Fatal(err)
	}
	if err := db2.Migrate(bg); err != nil {
		t.Fatalf("Migrate nach Bereinigung: %v", err)
	}
	var n int
	if err := db2.q().QueryRowContext(bg, `SELECT COUNT(*) FROM geo_firma`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("Zeilen nach Fortsetzung = %d (%v)", n, err)
	}
	if kind, _ := db2.dial.tableKind(db2.q(), "geo_firma_vorglobal"); kind != 0 {
		t.Fatal("Umbau-Rest geo_firma_vorglobal existiert noch")
	}
}

// Event-sourced Tabellen baut ORM++ nicht um: klare Meldung statt stiller
// Fehlfunktion auf halb partitionierten Tabellen.
func TestGeoGlobalAufPartitioniertemEventSourcedModellBricht(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db1, _ := geoTestDB(t, store, Region("eu-central"), Region("na"))
	if !partitioniert(db1) {
		t.Skip("nur auf partitionierten Backends")
	}
	db1.Close()
	db2, err := Open(store())
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	Register[Ticket](db2, EventSourced(), ticketEvents(), GeoGlobal())
	Register[Note](db2, CRUD())
	Topology(db2, Region("eu-central"), Region("na"))
	SchemaVersion(db2, 2)
	err = db2.Migrate(context.Background())
	if err == nil || !strings.Contains(err.Error(), "ticket") || !strings.Contains(err.Error(), "GeoGlobal") {
		t.Fatalf("Migrate auf partitioniertem ES-Modell mit GeoGlobal: %v", err)
	}
}

func firmenEinfuegen(t *testing.T, db *DB, n int) {
	t.Helper()
	bg := context.Background()
	geos := []string{"eu-central", "na"}
	err := db.Tx(bg, func(tx Tx) error {
		for i := range n {
			if _, err := tx.q().ExecContext(bg, `INSERT INTO geo_firma (id, name, tenant_id, geo) VALUES (?, ?, ?, ?)`,
				NewID().String(), fmt.Sprintf("Firma %05d", i), SingleTenant.String(), geos[i%2]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Große Tabellen: das Kopieren läuft in Stapeln (jeder ein eigener, kurzer
// Befehl — statement_timeout und Sperrdauer bleiben klein), ein Abbruch
// mittendrin verliert nichts, und der nächste Migrate setzt fort.
func TestGeoGlobalUmbauKopiertInStapelnUndSetztNachAbbruchFort(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	const rows = 450
	db1, _ := globalTestDB(t, store, false, 1)
	if !partitioniert(db1) {
		t.Skip("ohne Partitionen gibt es nichts umzubauen")
	}
	firmenEinfuegen(t, db1, rows)
	db1.Close()

	open := func() *DB {
		db, err := Open(store())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		Register[GeoFirma](db, CRUD(), GeoGlobal())
		Register[GeoVertrag](db, CRUD())
		Topology(db, Region("eu-central"), Region("na"))
		SchemaVersion(db, 2)
		db.copyBatch = 100
		return db
	}
	db2 := open()
	batches := 0
	db2.afterCopyBatch = func() error {
		batches++
		if batches == 2 {
			return errors.New("Abbruch mitten im Kopieren")
		}
		return nil
	}
	if err := db2.Migrate(bg); err == nil || !strings.Contains(err.Error(), "Abbruch mitten") {
		t.Fatalf("Migrate: %v", err)
	}
	if kind, _ := db2.dial.tableKind(db2.q(), "geo_firma_vorglobal"); kind == 0 {
		t.Fatal("Alt-Tabelle fehlt nach dem Abbruch — Datenverlust")
	}
	var n int
	if err := db2.q().QueryRowContext(bg, `SELECT COUNT(*) FROM geo_firma`).Scan(&n); err != nil || n >= rows || n == 0 {
		t.Fatalf("Teilstand = %d (%v), erwartet zwischen 0 und %d", n, err, rows)
	}

	db3 := open()
	db3.afterCopyBatch = func() error { batches++; return nil }
	if err := db3.Migrate(bg); err != nil {
		t.Fatalf("Fortsetzung: %v", err)
	}
	if err := db3.q().QueryRowContext(bg, `SELECT COUNT(*) FROM geo_firma`).Scan(&n); err != nil || n != rows {
		t.Fatalf("Zeilen nach Fortsetzung = %d (%v), erwartet %d", n, err, rows)
	}
	if kind, _ := db3.dial.tableKind(db3.q(), "geo_firma_vorglobal"); kind != 0 {
		t.Fatal("Umbau-Rest geo_firma_vorglobal existiert noch")
	}
	if batches < 5 {
		t.Fatalf("nur %d Stapel für %d Zeilen bei Stapelgröße 100", batches, rows)
	}
}

// Ein abgebrochener Indexaufbau bleibt ungültig, bis jemand den Index
// verwirft (PostgreSQL nach gescheitertem CREATE INDEX CONCURRENTLY,
// YugabyteDB nach gescheitertem Backfill). ensureDeclaredIndexes darf darauf
// nicht bis zur Frist warten, sondern legt ihn neu an.
func TestGeoGlobalUngueltigerIndexWirdNeuAngelegt(t *testing.T) {
	t.Parallel()
	if b := os.Getenv("ORMPP_TEST_BACKEND"); b != "postgres" {
		t.Skip("braucht PostgreSQL (CREATE INDEX CONCURRENTLY)")
	}
	db, _ := globalTestDB(t, newTestStore(t), true, 1)
	m := db.reg.models[reflect.TypeFor[GeoFirma]()]
	stmts := map[string]string{}
	for _, stmt := range indexStmts(m, false) {
		if g := indexNameRE.FindStringSubmatch(stmt); g != nil && strings.Contains(stmt, "UNIQUE") {
			stmts[g[1]] = stmt
		}
	}
	if len(stmts) != 1 {
		t.Fatalf("erwartet genau einen Unique-Index, gefunden %v", stmts)
	}
	bg := context.Background()
	for ix, stmt := range stmts {
		mustExec(t, db, fmt.Sprintf(`DROP INDEX %q`, ix))
		for range 2 {
			mustExec(t, db, `INSERT INTO "geo_firma" ("id", "tenant_id", "geo", "name") VALUES (?, ?, 'na', 'Doppelt')`, NewID().String(), SingleTenant.String())
		}
		concurrent := strings.Replace(stmt, "INDEX", "INDEX CONCURRENTLY", 1)
		if _, err := db.q().ExecContext(bg, concurrent); err == nil {
			t.Fatal("Indexaufbau trotz Dublette erfolgreich")
		}
		if bad, err := db.unusableIndexes(m, stmts); err != nil || len(bad) != 1 {
			t.Fatalf("Vorbedingung: ungültiger Index erwartet, %v (%v)", bad, err)
		}
		mustExec(t, db, `DELETE FROM "geo_firma" WHERE "id" = (SELECT min("id") FROM "geo_firma")`)
	}
	if err := db.ensureDeclaredIndexes(bg, m); err != nil {
		t.Fatalf("ensureDeclaredIndexes: %v", err)
	}
}

func mustExec(t *testing.T, db *DB, query string, args ...any) {
	t.Helper()
	if _, err := db.q().ExecContext(context.Background(), query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// GeoKonto trägt ein eindeutiges lookup-Feld: dessen Index existiert auf der
// partitionierten Bestands-Tabelle schon (mit geo), bevor das Model auf
// GeoGlobal wechselt.
type GeoKonto struct {
	ID    ID     `orm:"pk"`
	Login string `orm:"encrypted,lookup,unique"`
}

func kontoTestDB(t *testing.T, store func() Driver, global bool, version int) (*DB, context.Context) {
	t.Helper()
	db, err := Open(store(), Encryption(StaticKey(testKey(7))))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	var opts []ModelOption
	if global {
		opts = append(opts, GeoGlobal())
	}
	Register[GeoKonto](db, CRUD(), opts...)
	Topology(db, Region("eu-central"), Region("na"))
	SchemaVersion(db, version)
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate (global=%t): %v", global, err)
	}
	return db, WithTenant(context.Background(), SingleTenant)
}

// Beim Wechsel auf GeoGlobal läuft das additive Schema vor dem Umbau. Der
// Lookup-Index muss dort die Form der noch partitionierten Tabelle haben,
// sonst scheitert Migrate an der fehlenden Partitionsspalte.
func TestGeoGlobalUmbauMitLookupIndex(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)

	db1, ctx1 := kontoTestDB(t, store, false, 1)
	if err := Repo[GeoKonto](db1).Insert(WithGeo(ctx1, "eu-central"), &GeoKonto{Login: "anna"}); err != nil {
		t.Fatal(err)
	}
	if err := Repo[GeoKonto](db1).Insert(WithGeo(ctx1, "na"), &GeoKonto{Login: "ben"}); err != nil {
		t.Fatal(err)
	}
	db1.Close()

	db2, ctx2 := kontoTestDB(t, store, true, 2)
	if partitioniert(db2) {
		if kind, _ := db2.dial.tableKind(db2.q(), "geo_konto"); kind != 'r' {
			t.Fatalf("nach dem Umbau: relkind %q, erwartet 'r' (unpartitioniert)", kind)
		}
	}
	got, err := Query[GeoKonto](db2, ctx2).Where(Eq("Login", "ben")).First()
	if err != nil || got.Login != "ben" {
		t.Fatalf("Lookup nach Umbau: %+v (%v)", got, err)
	}
	if err := Repo[GeoKonto](db2).Insert(WithGeo(ctx2, "eu-central"), &GeoKonto{Login: "ben"}); err == nil {
		t.Fatal("Unique über Regionen: doppelter Login wurde angenommen")
	}
}
