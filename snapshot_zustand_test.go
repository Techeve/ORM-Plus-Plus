package orm

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"
)

// Trägt der Zustand Felder, die der Standard-Snapshot verliert, gibt es für das
// Modell keine Snapshots: Geladen wird aus den Events.

type fachInhalt struct {
	Offen   int
	Zuletzt time.Time
	Zahl    int `json:"-"`
}

type Schliessfach struct {
	Aggregate
	Name     string
	gesperrt bool
	Inhalt   fachInhalt `orm:"json"`
	Intern   int        `orm:"-" json:"-"`
}

type FachVermietet struct{ Name string }

func (s *Schliessfach) Apply(e Event) error {
	s.Name, s.gesperrt, s.Intern = e.Payload.(FachVermietet).Name, true, s.Intern+1
	s.Inhalt.Zahl++
	return nil
}

func TestSnapshotOhneVerlustfreienStandWirdNichtGenutzt(t *testing.T) {
	t.Parallel()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Schliessfach](db, EventSourced(), SnapshotEvery(1), Events(E[FachVermietet]("fach.vermietet")))
	mussOk(t, db.Migrate(context.Background()))
	ctx, m := WithTenant(context.Background(), SingleTenant), modelVon[Schliessfach](db)
	s := New[Schliessfach](db)
	_, err = s.Append(ctx, FachVermietet{Name: "7"})
	mussOk(t, err)
	mussOk(t, db.maybeSnapshot(ctx, m, ""))
	var staende int
	mussOk(t, db.q().QueryRowContext(ctx, `SELECT COUNT(*) FROM schliessfach_snapshots`).Scan(&staende))
	if staende != 0 {
		t.Fatalf("%d Snapshots angelegt", staende)
	}
	// Ein Stand einer älteren Instanz zählt nicht.
	_, err = db.q().ExecContext(ctx, `INSERT INTO schliessfach_snapshots
		(aggregate_id, aggregate_seq, geo, taken_at, state, tenant_id) VALUES (?, 1, 'local', ?, ?, ?)`,
		s.ID().String(), nowUTC().Format(timeFormat), []byte(`{"Name":"7"}`), SingleTenant.String())
	mussOk(t, err)
	geladen, err := Load[Schliessfach](ctx, db, s.ID())
	mussOk(t, err)
	if !geladen.gesperrt || geladen.Intern != 1 || geladen.Inhalt.Zahl != 1 {
		t.Fatalf("Stand: %+v", geladen)
	}
}

type eingebettet struct{ Frei string }

type vollstaendig struct {
	Aggregate
	eingebettet
	mu    sync.Mutex //nolint:unused // zählt nicht zum Stand
	_     struct{}
	ID2   ID
	Zeit  *time.Time
	Liste []eingebettet
	Karte map[string]eingebettet
}

type lueckig struct {
	Aggregate
	Liste []struct{ geheim int }
	Karte map[string]*fachInhalt
	eigen int //nolint:unused // geht im Snapshot verloren
}

func TestSnapshotNenntVerloreneFelder(t *testing.T) {
	t.Parallel()
	if got := unsavedState(&model{goType: reflect.TypeFor[vollstaendig]()}); len(got) != 0 {
		t.Errorf("vollständiger Stand: %q", got)
	}
	got := unsavedState(&model{goType: reflect.TypeFor[lueckig]()})
	if want := []string{"Liste.geheim", "Karte.Zahl", "eigen"}; !slices.Equal(got, want) {
		t.Errorf("verlorene Felder %q, erwartet %q", got, want)
	}
}
