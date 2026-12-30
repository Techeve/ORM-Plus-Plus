package orm

import (
	"context"
	"strings"
	"testing"
	"time"
)

// nlBis wartet, bis fertig zutrifft.
func nlBis(t *testing.T, was string, fertig func() bool) {
	t.Helper()
	frist := time.Now().Add(20 * time.Second)
	for !fertig() {
		if time.Now().After(frist) {
			t.Fatalf("Frist abgelaufen: %s", was)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func nlLeases(t *testing.T, db *DB) string {
	t.Helper()
	namen, err := queryStrings(context.Background(), db.q(),
		`SELECT name FROM ormpp_leases WHERE name LIKE 'worker:dualwrite%' ORDER BY name`, nil)
	mussOk(t, err)
	return strings.Join(namen, " ")
}

func TestNachlaufNurMitEigenenSchritten(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	alt := mussStarten(t, store, kundenGen1())

	alt.processDualWrite(bg)

	if namen := nlLeases(t, alt); namen != "" {
		t.Fatalf("Instanz ohne Replace-Schritte hält %q", namen)
	}
}

// Ausgerollte Bibliotheksstände halten die Lease unter dem Namen ohne Version,
// auch wenn sie selbst nichts abzuarbeiten haben.
func TestNachlaufNebenAlterGeneration(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	neu := mussStarten(t, store, kundenGen2())
	ok, err := alt.acquireLease(bg, "worker:dualwrite", time.Hour)
	if err != nil || !ok {
		t.Fatalf("Lease: %v %v", ok, err)
	}
	mussOk(t, neu.StartWorkers(bg))

	c := &Customer{Name: "Cesar"}
	mussEinfuegen(t, alt, ctx, c)

	nlBis(t, "Nachlauf neben der alten Generation", func() bool {
		_, err := Repo[Account](neu).Get(ctx, c.ID)
		return err == nil
	})
}

func TestNachlaufGenauEineInstanz(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	mussStarten(t, store, kundenGen1())
	a := mussStarten(t, store, kundenGen2())
	b := mussStarten(t, store, kundenGen2())

	if !a.mayDrain(bg) || b.mayDrain(bg) {
		t.Fatal("genau die erste Instanz der Zielversion führt den Nachlauf")
	}
	if namen := nlLeases(t, a); namen != "worker:dualwrite worker:dualwrite:v2" {
		t.Fatalf("Leases: %q", namen)
	}
}

func TestNachlaufWartetAufAelterenStandDerZielversion(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	mussStarten(t, store, kundenGen1())
	alterStand := mussStarten(t, store, kundenGen2())
	neu := mussStarten(t, store, kundenGen2())
	ok, err := alterStand.acquireLease(bg, "worker:dualwrite", time.Hour)
	if err != nil || !ok {
		t.Fatalf("Lease: %v %v", ok, err)
	}

	if neu.mayDrain(bg) {
		t.Fatal("zwei Instanzen derselben Zielversion arbeiten zugleich ab")
	}
}
