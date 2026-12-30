package orm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// Purge und Ersetzen kommen mit Verweisen eines Models auf sich selbst zurecht.
func TestLeerenMitSelbstverweisen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	// Die Eltern stehen vor den Kindern: SQLite löscht sie in dieser Folge.
	eltern := &Akte{ID: NewID()}
	kind := &Akte{ID: NewID(), Eltern: &eltern.ID}
	mussOk(t, Repo[Akte](db).InsertMany(ctx, []*Akte{eltern, kind}))

	var strom bytes.Buffer
	mussOk(t, db.Tenants().Export(bg, tenant, &strom))
	mussOk(t, db.Tenants().Archive(bg, tenant))
	mussOk(t, db.Tenants().Import(bg, tenant, strings.NewReader(strom.String())))
	if n := zaehle(t, db, "akte", tenant); n != 2 {
		t.Fatalf("%d Akten nach Import", n)
	}
	mussOk(t, db.Tenants().Archive(bg, tenant))
	mussOk(t, db.Tenants().Purge(bg, tenant))
	if n := zaehle(t, db, "akte", tenant); n != 0 {
		t.Fatalf("%d Akten nach Purge", n)
	}
}

// angehalten hält den Import beim ersten Lesen an, bis weiter geschlossen ist.
type angehalten struct {
	r             io.Reader
	liest, weiter chan struct{}
	once          sync.Once
}

func haltend(strom []byte) *angehalten {
	return &angehalten{r: bytes.NewReader(strom), liest: make(chan struct{}), weiter: make(chan struct{})}
}

func (a *angehalten) Read(p []byte) (int, error) {
	a.once.Do(func() { close(a.liest); <-a.weiter })
	return a.r.Read(p)
}

// importiereAngehalten startet einen Import und kehrt zurück, sobald er liest.
func importiereAngehalten(t *testing.T, db *DB, tenant ID, strom []byte) (r *angehalten, ende chan error) {
	t.Helper()
	r, ende = haltend(strom), make(chan error, 1)
	go func() { ende <- db.Tenants().Import(context.Background(), tenant, r) }()
	select {
	case <-r.liest:
	case err := <-ende:
		t.Fatalf("Import endete vor dem Lesen: %v", err)
	}
	return r, ende
}

// Während ein Import läuft, bekommt ein zweiter einen Fehler, auch auf anderen Instanzen.
func TestImportNurEinerJeTenant(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	a, b := pruefDB(t, store), pruefDB(t, store)
	a.Tenants().maxAge, b.Tenants().maxAge = 100*time.Millisecond, 100*time.Millisecond
	tenant, _ := pruefTenant(t, a)
	strom := sicherung(t, a, eroeffnet(a, NewID()))

	r, ende := importiereAngehalten(t, a, tenant, strom)
	for name, db := range map[string]*DB{"dieselbe Instanz": a, "andere Instanz": b} {
		if err := importiere(db, tenant, strom); !errors.Is(err, ErrTenantBusy) {
			t.Errorf("%s: %v, erwartet ErrTenantBusy", name, err)
		}
	}
	close(r.weiter)
	mussOk(t, <-ende)
}

// Die Belegung einer verschwundenen Instanz läuft ab, der Import ist wiederholbar.
func TestImportNachVerschwundenerInstanz(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	a, b := pruefDB(t, store), pruefDB(t, store)
	a.Tenants().maxAge = 50 * time.Millisecond
	tenant, _ := pruefTenant(t, a)
	strom := sicherung(t, a, eroeffnet(a, NewID()))
	name := "tenant-import:" + tenant.String()

	_, err := b.acquireLease(bg, name, time.Hour)
	mussOk(t, err)
	if err := importiere(a, tenant, strom); !errors.Is(err, ErrTenantBusy) {
		t.Fatalf("belegt: %v, erwartet ErrTenantBusy", err)
	}
	_, err = b.acquireLease(bg, name, -time.Second)
	mussOk(t, err)
	mussOk(t, importiere(a, tenant, strom))
}

// Ein Archive während des Imports bleibt bestehen.
func TestImportBehaeltArchive(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)

	r, ende := importiereAngehalten(t, db, tenant, sicherung(t, db, eroeffnet(db, NewID())))
	mussOk(t, db.Tenants().Archive(bg, tenant))
	close(r.weiter)
	mussOk(t, <-ende)

	info, err := db.Tenants().Get(bg, tenant)
	mussOk(t, err)
	if info.Status != "archived" {
		t.Fatalf("Status %q, erwartet archived", info.Status)
	}
	if err := Repo[Akte](db).Insert(ctx, &Akte{}); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("Schreiben nach Archive: %v", err)
	}
}

// Ein alter Cache einer anderen Instanz schreibt nicht in den laufenden Import.
func TestImportWartetAufAlteCaches(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	a, b := pruefDB(t, store), pruefDB(t, store)
	a.Tenants().maxAge = 200 * time.Millisecond
	b.Tenants().maxAge, b.Tenants().refreshAfter = 200*time.Millisecond, time.Hour
	tenant, ctx := pruefTenant(t, a)
	mussOk(t, b.Tenants().verify(bg, tenant))

	r, ende := importiereAngehalten(t, a, tenant, sicherung(t, a, eroeffnet(a, NewID())))
	err := Repo[Akte](b).Insert(ctx, &Akte{})
	close(r.weiter)
	mussOk(t, <-ende)
	if !errors.Is(err, ErrImportIncomplete) {
		t.Fatalf("Schreiben auf der zweiten Instanz: %v, erwartet ErrImportIncomplete", err)
	}
}
