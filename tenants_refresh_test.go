package orm

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Mandantenregister über mehrere Instanzen: zwei DB-Instanzen
// teilen sich eine Datenbank, wie zwei Knoten einer Region.

func zweiInstanzen(t *testing.T) (a, b *DB) {
	t.Helper()
	store := newTestStore(t)
	open := func() *DB {
		db, err := Open(store())
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { db.Close() })
		Register[Note](db, CRUD())
		if err := db.Migrate(context.Background()); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		return db
	}
	return open(), open()
}

func schreibeNotiz(db *DB, tenant ID) error {
	return Repo[Note](db).Insert(WithTenant(context.Background(), tenant), &Note{Text: "x"})
}

// Ein auf Instanz A angelegter Tenant ist auf B sofort schreibbar.
func TestTenantAufAnlegenAnderenInstanzSofortSchreibbar(t *testing.T) {
	t.Parallel()
	a, b := zweiInstanzen(t)
	tn, err := a.Tenants().Create(context.Background(), TenantInfo{Name: "neu"})
	if err != nil {
		t.Fatal(err)
	}
	if err := schreibeNotiz(b, tn.ID); err != nil {
		t.Fatalf("Schreiben auf B: %v", err)
	}
}

// Ein auf A archivierter Tenant ist auf B nach tenantMaxAge gesperrt.
func TestArchivierterTenantAufAnderenInstanzGesperrt(t *testing.T) {
	t.Parallel()
	a, b := zweiInstanzen(t)
	b.Tenants().refreshAfter, b.Tenants().maxAge = 20*time.Millisecond, 100*time.Millisecond
	tn, err := a.Tenants().Create(context.Background(), TenantInfo{Name: "alt"})
	if err != nil {
		t.Fatal(err)
	}
	if err := schreibeNotiz(b, tn.ID); err != nil {
		t.Fatalf("Schreiben auf B vor dem Archivieren: %v", err)
	}
	if err := a.Tenants().Archive(context.Background(), tn.ID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := schreibeNotiz(b, tn.ID)
		if errors.Is(err, ErrUnknownTenant) {
			return
		}
		if err != nil {
			t.Fatalf("Schreiben auf B: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatal("B lässt den auf A archivierten Tenant nach 2 s noch schreiben")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Erfundene IDs fluten die Datenbank nicht: das Nachschlagen ist gedrosselt,
// und jede ID bleibt unbekannt.
func TestUnbekannteTenantsDrosselnDasNachschlagen(t *testing.T) {
	t.Parallel()
	a, _ := zweiInstanzen(t)
	for range 200 {
		if err := schreibeNotiz(a, NewID()); !errors.Is(err, ErrUnknownTenant) {
			t.Fatalf("unbekannter Tenant: %v", err)
		}
	}
	if n := a.Tenants().lookups.Load(); n > tenantLookupBurst+tenantLookupRate*2 {
		t.Fatalf("%d Nachschlagen für 200 erfundene IDs, erwartet höchstens ~%d", n, tenantLookupBurst)
	}
}

// Ein veralteter Cache entscheidet nicht allein: ohne Hintergrundladung
// lädt das Register vor der Antwort neu.
func TestVeralteterCacheLaedtVorDerAntwortNeu(t *testing.T) {
	t.Parallel()
	a, b := zweiInstanzen(t)
	b.Tenants().refreshAfter, b.Tenants().maxAge = time.Hour, 50*time.Millisecond
	tn, _ := a.Tenants().Create(context.Background(), TenantInfo{Name: "x"})
	if err := schreibeNotiz(b, tn.ID); err != nil {
		t.Fatal(err)
	}
	if err := a.Tenants().Archive(context.Background(), tn.ID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	if err := schreibeNotiz(b, tn.ID); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("Schreiben auf B mit veraltetem Cache: %v", err)
	}
}

// Insert in einer Transaktion: Registerlesen darf nicht auf die
// Schreibverbindung warten, die die Transaktion selbst hält (SQLite: genau
// eine). Fremder Tenant (Nachschlagen) und veralteter Cache (Neuladen).
func TestInsertInTxMitFremdemOderVeraltetemTenant(t *testing.T) {
	t.Parallel()
	a, b := zweiInstanzen(t)
	insertInTx := func(tenant ID) error {
		ctx, cancel := context.WithTimeout(WithTenant(context.Background(), tenant), 3*time.Second)
		defer cancel()
		return a.Tx(ctx, func(tx Tx) error { return Repo[Note](tx).Insert(ctx, &Note{Text: "y"}) })
	}
	// Auf einem langsamen Server lüde das Register sonst von selbst neu.
	a.Tenants().refreshAfter, a.Tenants().maxAge = time.Hour, time.Hour
	fremd, _ := b.Tenants().Create(context.Background(), TenantInfo{Name: "fremd"})
	if err := insertInTx(fremd.ID); err != nil {
		t.Fatalf("fremder Tenant: %v", err)
	}
	if a.Tenants().lookups.Load() == 0 {
		t.Fatal("fremder Tenant ohne Nachschlagen")
	}
	alt, _ := a.Tenants().Create(context.Background(), TenantInfo{Name: "alt"})
	a.Tenants().refreshAfter, a.Tenants().maxAge = time.Hour, 50*time.Millisecond
	time.Sleep(80 * time.Millisecond)
	if err := insertInTx(alt.ID); err != nil {
		t.Fatalf("veralteter Cache: %v", err)
	}
}
