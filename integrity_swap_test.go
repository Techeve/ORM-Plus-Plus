package orm

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
)

// Ändern ohne Sperre: gelesen, geprüft und nur geschrieben, wenn dort noch der
// gelesene Hash steht.

func gleichzeitig(t *testing.T, clients int, fn func() error) {
	t.Helper()
	errs := make(chan error, clients)
	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() { errs <- fn() })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		mussOk(t, err)
	}
}

// Kein Update geht verloren, und jeder Hash bleibt gültig.
func TestSiegelGleichzeitigesUpdate(t *testing.T) {
	t.Parallel()
	db, ctx := siegelDB(t)
	x := neuesSiegel("x")
	x.Zahl = 0
	mussEinfuegen(t, db, ctx, x)
	const clients, each = 8, 5
	gleichzeitig(t, clients, func() error {
		for done := 0; done < each; {
			y, err := Repo[Siegel](db).Get(ctx, x.ID)
			if err != nil {
				return err
			}
			y.Zahl++
			err = Repo[Siegel](db).Update(ctx, y)
			if err != nil && !errors.Is(err, ErrVersionConflict) {
				return err
			}
			if err == nil {
				done++
			}
		}
		return nil
	})
	if got := mussLesen[Siegel](t, db, ctx, x.ID); got.Zahl != clients*each {
		t.Fatalf("Zahl = %d, erwartet %d", got.Zahl, clients*each)
	}
	ohneFunde(t, db)
}

func TestSiegelGleichzeitigesUpsert(t *testing.T) {
	t.Parallel()
	db, ctx := siegelDB(t)
	upsertGleichzeitig(t, db, ctx, 8, 5)
}

// Unter Snapshot-Isolation bricht die Datenbank einen der Schreiber ab; ORM++
// wiederholt ihn. Jeder Abbruch setzt eine fremde Änderung voraus: Einen Schreiber
// treffen hier höchstens acht, weniger als retryAttempts.
func TestSiegelGleichzeitigesUpsertSnapshot(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := mussStarten(t, func() Driver {
		driver := store()
		if pg, ok := driver.(pgDriver); ok {
			pg.dsn += dsnSep(pg.dsn) + "default_transaction_isolation=repeatable%20read"
			return pg
		}
		return driver
	}, siegelSetup(Verified()), siegelSchluessel)
	upsertGleichzeitig(t, db, WithTenant(context.Background(), SingleTenant), 3, 4)
}

func upsertGleichzeitig(t *testing.T, db *DB, ctx context.Context, clients, each int) {
	t.Helper()
	id := NewID()
	gleichzeitig(t, clients, func() error {
		for range each {
			x := neuesSiegel("x")
			x.ID = id
			if err := Repo[Siegel](db).Upsert(ctx, x); err != nil {
				return err
			}
		}
		return nil
	})
	// Der erste legt an, jeder weitere zählt die Version hoch.
	if got := mussLesen[Siegel](t, db, ctx, id); got.Version != clients*each-1 {
		t.Fatalf("Version = %d, erwartet %d", got.Version, clients*each-1)
	}
	ohneFunde(t, db)
}

func TestSiegelAenderungZwischenLesenUndSchreiben(t *testing.T) {
	t.Parallel()
	db, ctx := siegelDB(t)
	x := neuesSiegel("x")
	mussEinfuegen(t, db, ctx, x)
	r := &repo[Siegel]{h: db, m: modelVon[Siegel](db)}
	schreibeNach := func(dazwischen func()) bool {
		t.Helper()
		row, seen, err := db.readForSwap(ctx, r.m, x.ID.String(), SingleTenant)
		mussOk(t, err)
		vals, err := r.prepareWrite(ctx, x, SingleTenant, "local")
		mussOk(t, err)
		dazwischen()
		hit, err := r.rewrite(ctx, db, reflect.ValueOf(x).Elem(), row, SingleTenant, vals, seen)
		mussOk(t, err)
		return hit
	}

	// An ORM++ vorbei: Der Schreiber merkt es nicht, aber er segnet es auch nicht ab.
	if !schreibeNach(func() { setzeSpalte(t, db, "siegel", "fest", x.ID, "fremd") }) {
		t.Fatal("nicht geschrieben")
	}
	_, err := Repo[Siegel](db).Get(ctx, x.ID)
	mussIntegritaet(t, "fremde Änderung zwischen Lesen und Schreiben", err)
	setzeSpalte(t, db, "siegel", "fest", x.ID, "bleibt")

	// Über ORM++: Der Hash ist erneuert, der Schreiber trifft nichts.
	if schreibeNach(func() {
		y := mussLesen[Siegel](t, db, ctx, x.ID)
		y.Name = "schneller"
		mussOk(t, Repo[Siegel](db).Update(context.WithoutCancel(ctx), y))
	}) {
		t.Fatal("hat eine neuere Zeile überschrieben")
	}
	if got := mussLesen[Siegel](t, db, ctx, x.ID); got.Name != "schneller" {
		t.Fatalf("Name = %q", got.Name)
	}
}
