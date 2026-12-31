package orm

import (
	"context"
	"errors"
	"testing"
	"time"
)

func erwarteStatus(t *testing.T, db *DB, tenant ID, status string) {
	t.Helper()
	info, err := db.Tenants().Get(context.Background(), tenant)
	mussOk(t, err)
	if info.Status != status {
		t.Fatalf("Status %q, erwartet %q", info.Status, status)
	}
}

// Ein aktivierter Tenant hat seine Daten noch und ist auf jeder Instanz sofort schreibbar.
func TestActivateNachArchive(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	a, b := pruefDB(t, store), pruefDB(t, store)
	tenant, ctx := pruefTenant(t, a)
	mussOk(t, Repo[ImportAkte](a).Insert(ctx, &ImportAkte{}))
	mussOk(t, a.Tenants().Archive(bg, tenant))
	for name, db := range map[string]*DB{"dieselbe Instanz": a, "andere Instanz": b} {
		if err := Repo[ImportAkte](db).Insert(ctx, &ImportAkte{}); !errors.Is(err, ErrUnknownTenant) {
			t.Fatalf("%s, archiviert: %v, erwartet ErrUnknownTenant", name, err)
		}
	}

	mussOk(t, a.Tenants().Activate(bg, tenant))
	erwarteStatus(t, b, tenant, "active")
	mussOk(t, Repo[ImportAkte](a).Insert(ctx, &ImportAkte{}))
	mussOk(t, Repo[ImportAkte](b).Insert(ctx, &ImportAkte{}))
	if n := zaehle(t, a, "import_akte", tenant); n != 3 {
		t.Fatalf("%d Akten, erwartet 3", n)
	}
	mussOk(t, a.Tenants().Activate(bg, tenant)) // schon aktiv
	if err := a.Tenants().Purge(bg, tenant); !errors.Is(err, ErrTenantNotArchived) {
		t.Fatalf("Purge nach Activate: %v, erwartet ErrTenantNotArchived", err)
	}
}

func TestActivateUnbekannterTenant(t *testing.T) {
	t.Parallel()
	db := pruefDB(t, newTestStore(t))
	if err := db.Tenants().Activate(context.Background(), NewID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("%v, erwartet ErrNotFound", err)
	}
}

// Lehnt Import den Strom ab, führt Activate zurück zum alten Stand.
func TestActivateNachAbgelehntemImport(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	mussOk(t, Repo[ImportAkte](db).Insert(ctx, &ImportAkte{}))
	mussOk(t, db.Tenants().Archive(bg, tenant))
	if err := importiere(db, tenant, ohneSchlusszeile(sicherung(t, db, eroeffnet(db, NewID())))); err == nil {
		t.Fatal("Import nahm einen Strom ohne Schlusszeile an")
	}
	erwarteStatus(t, db, tenant, "archived")

	mussOk(t, db.Tenants().Activate(bg, tenant))
	mussOk(t, Repo[ImportAkte](db).Insert(ctx, &ImportAkte{}))
	if n := zaehle(t, db, "import_akte", tenant); n != 2 {
		t.Fatalf("%d Akten, erwartet 2", n)
	}
}

// Ein halb importierter Tenant wird nicht aktiv, auch wenn er zuletzt archiviert wurde.
func TestActivateNachAbgebrochenemImport(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	var saetze []satz
	for range importBatch + 1 {
		saetze = append(saetze, eroeffnet(db, NewID()))
	}
	if err := importiere(db, tenant, ohneSchlusszeile(sicherung(t, db, saetze...))); !errors.Is(err, ErrImportIncomplete) {
		t.Fatalf("abgeschnittener Strom: %v", err)
	}
	for _, schritt := range []string{"abgebrochen", "danach archiviert"} {
		if err := db.Tenants().Activate(bg, tenant); !errors.Is(err, ErrImportIncomplete) {
			t.Fatalf("%s: %v, erwartet ErrImportIncomplete", schritt, err)
		}
		erwarteStatus(t, db, tenant, "importing")
		mussOk(t, db.Tenants().Archive(bg, tenant))
	}
	if err := Repo[ImportAkte](db).Insert(ctx, &ImportAkte{}); !errors.Is(err, ErrImportIncomplete) {
		t.Fatalf("Schreiben: %v, erwartet ErrImportIncomplete", err)
	}
}

// Läuft für den Tenant schon ein Import, wartet Activate nicht und ändert nichts.
func TestActivateNebenImport(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	a, b := pruefDB(t, store), pruefDB(t, store)
	a.Tenants().maxAge = 100 * time.Millisecond
	tenant, _ := pruefTenant(t, a)
	r, ende := importiereAngehalten(t, a, tenant, sicherung(t, a, eroeffnet(a, NewID())))
	mussOk(t, a.Tenants().Archive(bg, tenant))
	for name, db := range map[string]*DB{"dieselbe Instanz": a, "andere Instanz": b} {
		if err := db.Tenants().Activate(bg, tenant); !errors.Is(err, ErrTenantBusy) {
			t.Errorf("%s: %v, erwartet ErrTenantBusy", name, err)
		}
	}
	close(r.weiter)
	mussOk(t, <-ende)
	erwarteStatus(t, a, tenant, "archived")
}
