package orm

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// beimLesen führt fn beim nächsten Lesen aus dem Register aus, genau einmal.
func beimLesen(db *DB, fn func()) {
	var einmal atomic.Bool
	db.Tenants().afterRead = func() {
		if einmal.CompareAndSwap(false, true) {
			fn()
		}
	}
}

// Eine lokale Änderung während des Neuladens lässt keinen alten Stand gelten.
func TestNeuladenTrotzLokalerAenderung(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	a, b := zweiInstanzen(t)
	b.Tenants().refreshAfter, b.Tenants().maxAge = time.Hour, 50*time.Millisecond
	tn, err := a.Tenants().Create(bg, TenantInfo{Name: "x"})
	mussOk(t, err)
	mussOk(t, schreibeNotiz(b, tn.ID))
	mussOk(t, a.Tenants().Archive(bg, tn.ID))
	time.Sleep(80 * time.Millisecond) // der Cache ist jetzt zu alt
	beimLesen(b, func() {
		if _, err := b.Tenants().Create(bg, TenantInfo{Name: "nebenbei"}); err != nil {
			t.Error(err)
		}
	})
	if err := schreibeNotiz(b, tn.ID); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("Schreiben nach Archive: %v", err)
	}
}

// Ein Nachschlagen überschreibt keine neuere lokale Änderung.
func TestNachschlagenBehaeltNeuereAenderung(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	a, b := zweiInstanzen(t)
	tn, err := a.Tenants().Create(bg, TenantInfo{Name: "x"})
	mussOk(t, err)
	beimLesen(b, func() {
		if err := b.Tenants().Archive(bg, tn.ID); err != nil {
			t.Error(err)
		}
	})
	_ = schreibeNotiz(b, tn.ID) // liest noch „active“, während archiviert wird
	if err := schreibeNotiz(b, tn.ID); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("Schreiben nach Archive: %v", err)
	}
}

// Schreibversuche archivierter Tenants verbrauchen nicht das Budget unbekannter IDs.
func TestBekannteInaktiveTenantsLassenNeueDurch(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	a, b := zweiInstanzen(t)
	alt, err := a.Tenants().Create(bg, TenantInfo{Name: "alt"})
	mussOk(t, err)
	mussOk(t, a.Tenants().Archive(bg, alt.ID))
	for range 5 * tenantLookupBurst {
		if err := schreibeNotiz(b, alt.ID); !errors.Is(err, ErrUnknownTenant) {
			t.Fatalf("archivierter Tenant: %v", err)
		}
	}
	neu, err := a.Tenants().Create(bg, TenantInfo{Name: "neu"})
	mussOk(t, err)
	if err := schreibeNotiz(b, neu.ID); err != nil {
		t.Fatalf("neuer Tenant: %v", err)
	}
}
