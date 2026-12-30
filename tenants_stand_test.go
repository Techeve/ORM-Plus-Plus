package orm

import (
	"bytes"
	"context"
	"errors"
	"sync"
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

// Mehr Transaktionen als Verbindungen: die Tenant-Prüfung wartet nicht auf den Pool.
func TestTenantPruefungInTransaktionenBlockiertDenPoolNicht(t *testing.T) {
	t.Parallel()
	drv, gleichzeitig := newTestStore(t)(), 1
	if pg, ok := drv.(pgDriver); ok {
		pg.dsn += "&pool_max_conns=2"
		drv, gleichzeitig = pg, 2
	}
	db, err := Open(drv)
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Note](db, CRUD())
	mussOk(t, db.Migrate(context.Background()))
	tenant, ctx := pruefTenant(t, db)
	db.Tenants().maxAge = 0 // jede Prüfung lädt neu

	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var belegt atomic.Int32
	voll := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			err := db.Tx(ctx, func(tx Tx) error {
				// Erst wenn alle Verbindungen an Transaktionen vergeben sind, prüfen.
				if belegt.Add(1) == int32(gleichzeitig) {
					close(voll)
				}
				select {
				case <-voll:
				case <-ctx.Done():
					return ctx.Err()
				}
				return Repo[Note](tx).Insert(ctx, &Note{Text: "x"})
			})
			if err != nil {
				t.Errorf("Insert: %v", err)
			}
		})
	}
	wg.Wait()
	if n := zaehle(t, db, "note", tenant); n != 8 {
		t.Errorf("%d Notizen", n)
	}
}

// Ein halb importierter Tenant lässt sich nicht als Sicherung ausgeben.
func TestExportEinesHalbImportiertenTenants(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, _ := pruefTenant(t, db)
	r, ende := importiereAngehalten(t, db, tenant, sicherung(t, db, eroeffnet(db, NewID())))
	var strom bytes.Buffer
	err := db.Tenants().Export(bg, tenant, &strom)
	close(r.weiter)
	mussOk(t, <-ende)
	if !errors.Is(err, ErrImportIncomplete) || strom.Len() != 0 {
		t.Fatalf("Export: %v, %d Byte", err, strom.Len())
	}
}
