package orm

import (
	"context"
	"errors"
	"testing"
	"time"
)

// leeresBudget sperrt das Nachschlagen, wie es eine Flut fremder IDs täte.
func leeresBudget(r *TenantRegistry) {
	r.tokenMu.Lock()
	defer r.tokenMu.Unlock()
	leer := tokenBucket{at: time.Now().Add(time.Hour)}
	r.unknown, r.inactive = leer, leer
}

func schreibbarBinnen(t *testing.T, db *DB, tenant ID) {
	t.Helper()
	frist := time.Now().Add(10 * time.Second)
	for {
		err := schreibeNotiz(db, tenant)
		if err == nil {
			return
		}
		if !errors.Is(err, ErrUnknownTenant) || time.Now().After(frist) {
			t.Fatalf("Tenant nicht schreibbar: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Ohne Budget für einzelne Nachschläge lädt das Register höchstens einmal je
// Frist (recheck) neu, statt beim alten Stand zu bleiben.
func TestNeuerUndAktivierterTenantTrotzLeeremBudget(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	a, b := zweiInstanzen(t)
	b.Tenants().refreshAfter, b.Tenants().maxAge = time.Hour, time.Hour
	b.Tenants().recheck = 200 * time.Millisecond

	tn, err := a.Tenants().Create(bg, TenantInfo{Name: "neu"})
	mussOk(t, err)
	leeresBudget(b.Tenants())
	schreibbarBinnen(t, b, tn.ID)

	mussOk(t, a.Tenants().Archive(bg, tn.ID))
	mussOk(t, b.Tenants().reload(bg))
	mussOk(t, a.Tenants().Activate(bg, tn.ID))
	leeresBudget(b.Tenants())
	schreibbarBinnen(t, b, tn.ID)
}

// Dieselbe erfundene ID kostet nur ein Nachschlagen.
func TestUnbekannteIDWirdKurzGemerkt(t *testing.T) {
	t.Parallel()
	a, _ := zweiInstanzen(t)
	id, start := NewID(), time.Now()
	for range 50 {
		if err := schreibeNotiz(a, id); !errors.Is(err, ErrUnknownTenant) {
			t.Fatalf("unbekannter Tenant: %v", err)
		}
	}
	erlaubt := 1 + int64(time.Since(start)/time.Second)
	if n := a.Tenants().lookups.Load(); n > erlaubt {
		t.Fatalf("%d Nachschlagen für eine ID, erwartet höchstens %d", n, erlaubt)
	}
}

// Die gemerkte Antwort weicht dem Anlegen auf derselben Instanz sofort.
func TestGemerkteUnbekannteIDWeichtDemAnlegen(t *testing.T) {
	t.Parallel()
	a, _ := zweiInstanzen(t)
	id := NewID()
	if err := schreibeNotiz(a, id); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("unbekannter Tenant: %v", err)
	}
	_, err := a.Tenants().Create(context.Background(), TenantInfo{ID: id, Name: "nachgereicht"})
	mussOk(t, err)
	mussOk(t, schreibeNotiz(a, id))
}
