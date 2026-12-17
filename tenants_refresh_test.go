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
