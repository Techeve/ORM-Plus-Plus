package orm

import (
	"context"
	"sync/atomic"
	"testing"
)

// RebuildProjection schreibt die Zeile in die Region, in der das Aggregat beim
// Schreiben liegt, auch wenn es während des Faltens umgezogen ist.

type Wanderer struct {
	Aggregate
	Name string
}

type WandererBenannt struct{ Name string }

// beimFalten läuft einmal beim nächsten Apply eines Wanderers.
var beimFalten atomic.Pointer[func()]

func (w *Wanderer) Apply(e Event) error {
	w.Name = e.Payload.(WandererBenannt).Name
	if haken := beimFalten.Swap(nil); haken != nil {
		(*haken)()
	}
	return nil
}

func TestRebuildProjectionFolgtEinemUmzug(t *testing.T) {
	db := syncDB(t, newTestStore(t), syncRegionen, func(db *DB) {
		Register[Wanderer](db, EventSourced(), Events(E[WandererBenannt]("wanderer.benannt")))
	})
	if db.dial.name() == "sqlite" {
		t.Skip("der Umzug während des Faltens braucht einen zweiten Schreiber")
	}
	tenant := neuerTenant(t, db, "A")
	bg, ctx := context.Background(), inRegion(tenant, "eu-central")
	w := New[Wanderer](db)
	_, err := w.Append(ctx, WandererBenannt{Name: "A"})
	mussOk(t, err)

	umzug := func() { mussOk(t, db.MoveTenant(bg, tenant, "na")) }
	beimFalten.Store(&umzug)
	mussOk(t, RebuildProjection[Wanderer](bg, db))

	got := zeilen(t, db, "wanderer", "id", w.ID())
	if len(got) != 1 || got[0] != "na/1" {
		t.Fatalf("Read-Model %q, erwartet eine Zeile in na", got)
	}
}
