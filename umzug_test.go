package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// umzugMitBestand legt je eine Notiz und ein Ticket in eu-central an.
func umzugMitBestand(t *testing.T) (*DB, ID) {
	t.Helper()
	db, _ := geoTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))
	tenant := neuerTenant(t, db, "Zieht")
	schreibeAltBestand(t, db, tenant)
	return db, tenant
}

func schreibeAltBestand(t *testing.T, db *DB, tenant ID) {
	t.Helper()
	ctx := inRegion(tenant, "eu-central")
	if err := Repo[Note](db).Insert(ctx, &Note{Text: "alt"}); err != nil {
		t.Fatal(err)
	}
	ticketMitNotiz(t, db, ctx)
}

// erwarteAllesIn prüft, dass keine Zeile des Mandanten außerhalb der Region liegt.
func erwarteAllesIn(t *testing.T, db *DB, tenant ID, geo string) {
	t.Helper()
	for _, table := range []string{"note", "ticket", "ticket_events", "ticket_events_archive", "ticket_snapshots"} {
		var n int
		if err := db.q().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM `+table+
			` WHERE tenant_id = ? AND geo <> ?`, tenant.String(), geo).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Errorf("%s: %d Zeilen außerhalb von %s", table, n, geo)
		}
	}
}

func TestUmzugHoltNachzueglerNach(t *testing.T) {
	t.Parallel()
	db, tenant := umzugMitBestand(t)
	geschrieben := false
	db.afterModelMove = func(model string) {
		if model == "Note" && !geschrieben {
			geschrieben = true
			schreibeAltBestand(t, db, tenant) // beide Models sind hier schon durch
		}
	}
	if err := db.MoveTenant(context.Background(), tenant, "na"); err != nil {
		t.Fatalf("MoveTenant: %v", err)
	}
	if !geschrieben {
		t.Fatal("Vorlauf: während des Umzugs wurde nichts geschrieben")
	}
	erwarteAllesIn(t, db, tenant, "na")
}

func TestUmzugMeldetAnhaltendesSchreiben(t *testing.T) {
	t.Parallel()
	db, tenant := umzugMitBestand(t)
	db.afterModelMove = func(model string) {
		if model == "Note" {
			schreibeAltBestand(t, db, tenant)
		}
	}
	err := db.MoveTenant(context.Background(), tenant, "na")
	if !errors.Is(err, ErrRegionHasData) || !strings.Contains(err.Error(), "note") {
		t.Fatalf("MoveTenant: %v, erwartet ErrRegionHasData mit Tabellennamen", err)
	}
}

// Import, Purge und Umzug desselben Mandanten schließen sich aus.
func TestUmzugBelegtDenMandanten(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, tenant := umzugMitBestand(t)
	_, frei, err := db.tenants.claimTenant(bg, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MoveTenant(bg, tenant, "na"); !errors.Is(err, ErrTenantBusy) {
		t.Errorf("MoveTenant neben Import oder Purge: %v, erwartet ErrTenantBusy", err)
	}
	frei()
	belegt := error(nil)
	db.afterModelMove = func(string) { belegt = db.tenants.Purge(bg, tenant) }
	if err := db.MoveTenant(bg, tenant, "na"); err != nil {
		t.Fatalf("MoveTenant: %v", err)
	}
	if !errors.Is(belegt, ErrTenantBusy) {
		t.Errorf("Purge während des Umzugs: %v, erwartet ErrTenantBusy", belegt)
	}
}

// Alt-Tabellen eines offenen ReplaceModel ziehen nicht mit um, der Nachlauf
// holte die Zeilen in die alte Region zurück.
func TestUmzugWartetAufDasEndeVonReplaceModel(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	alt := oeffne(t, store, 1, func(db *DB) { Register[Customer](db, CRUD()) })
	tenant := neuerTenant(t, alt, "Zieht")
	ctx := inRegion(tenant, "eu-central")
	kunde := &Customer{Name: "Alba"}
	if err := Repo[Customer](alt).Insert(ctx, kunde); err != nil {
		t.Fatal(err)
	}
	neu := oeffne(t, store, 2, func(db *DB) {
		Register[Account](db, CRUD())
		MigrationTo(db, 2, ReplaceModel[CustomerV1, Account](func(_ context.Context, old CustomerV1) (Account, error) {
			return Account{Name: old.Name}, nil
		}))
	})

	for name, db := range map[string]*DB{"alt": alt, "neu": neu} {
		if err := db.MoveTenant(bg, tenant, "na"); !errors.Is(err, ErrMigrationPending) {
			t.Errorf("MoveTenant (%s): %v, erwartet ErrMigrationPending", name, err)
		}
	}
	konten := Repo[Account](neu)
	if err := konten.SetGeo(ctx, kunde.ID, "na"); !errors.Is(err, ErrMigrationPending) {
		t.Errorf("SetGeo: %v, erwartet ErrMigrationPending", err)
	}
	err := neu.Tx(bg, func(tx Tx) error { return Repo[Account](tx).SetGeo(ctx, kunde.ID, "eu-central") })
	if err != nil {
		t.Errorf("SetGeo ohne Umzug: %v", err)
	}

	alt.Close()
	if err := neu.FinalizeMigration(bg, 2); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if err := neu.MoveTenant(bg, tenant, "na"); err != nil {
		t.Errorf("MoveTenant nach Finalize: %v", err)
	}
}

// oeffne startet eine App-Generation mit zwei Regionen.
func oeffne(t *testing.T, store func() Driver, version int, declare func(*DB)) *DB {
	t.Helper()
	db, err := Open(store())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	declare(db)
	SchemaVersion(db, version)
	Topology(db, Region("eu-central"), Region("na"))
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate v%d: %v", version, err)
	}
	return db
}
