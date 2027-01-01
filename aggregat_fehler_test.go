package orm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

// Ein Aggregat, das sich nicht falten oder speichern lässt, hält die übrigen
// nicht auf, und eine Panik in fremdem Code beendet den Prozess nicht.

type Messreihe struct {
	Aggregate
	Name  string `orm:"unique"`
	Summe int64
}

type MessungErfasst struct {
	Name string
	Wert int64
}

func (m *Messreihe) Apply(e Event) error {
	ev := e.Payload.(MessungErfasst)
	if ev.Wert < 0 {
		panic("negativer Messwert")
	}
	m.Name, m.Summe = ev.Name, m.Summe+ev.Wert
	return nil
}

const (
	unlesbar = `kaputt`
	panisch  = `{"Name":"b","Wert":-1}`
	doppelt  = `{"Name":"a","Wert":1}` // der Name ist am Read-Model vergeben
)

type messreihen struct {
	db   *DB
	m    *model
	ids  map[string]string // Name → Aggregat-ID
	gute []byte            // Payload von b vor dem Verderben
}

// messreihenDB legt die Aggregate a, b, c an und verdirbt das Event von b.
func messreihenDB(t *testing.T, verdorben string) messreihen {
	t.Helper()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Messreihe](db, EventSourced(), SnapshotEvery(1), Events(E[MessungErfasst]("messung.erfasst")))
	mussOk(t, db.Migrate(context.Background()))
	r := messreihen{db: db, m: modelVon[Messreihe](db), ids: map[string]string{}}
	ctx := WithTenant(context.Background(), SingleTenant)
	for _, name := range []string{"a", "b", "c"} {
		agg := New[Messreihe](db)
		_, err := agg.Append(ctx, MessungErfasst{Name: name, Wert: 1})
		mussOk(t, err)
		r.ids[name] = agg.ID().String()
	}
	mussOk(t, db.q().QueryRowContext(ctx, `SELECT data FROM messreihe_events WHERE aggregate_id = ?`, r.ids["b"]).Scan(&r.gute))
	r.setzePayload(t, []byte(verdorben))
	return r
}

func (r messreihen) setzePayload(t *testing.T, data []byte) {
	t.Helper()
	_, err := r.db.q().ExecContext(context.Background(),
		`UPDATE messreihe_events SET data = ? WHERE aggregate_id = ?`, data, r.ids["b"])
	mussOk(t, err)
}

func (r messreihen) namen(t *testing.T, query string) []string {
	t.Helper()
	got, err := queryStrings(context.Background(), r.db.q(), query, nil)
	mussOk(t, err)
	slices.Sort(got)
	return got
}

func (r messreihen) meldetB(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), r.ids["b"]) {
		t.Errorf("Fehler nennt b nicht: %v", err)
	}
}

func TestProjektionUeberspringtKaputteAggregate(t *testing.T) {
	t.Parallel()
	for fall, verdorben := range map[string]string{"unlesbar": unlesbar, "Panik": panisch, "Unique": doppelt} {
		t.Run(fall, func(t *testing.T) {
			t.Parallel()
			r := messreihenDB(t, verdorben)
			ctx := context.Background()
			_, err := r.db.q().ExecContext(ctx, `DELETE FROM messreihe`)
			mussOk(t, err)

			w := r.db.newRegionWorker("")
			w.reconciled[r.m] = true
			mussOk(t, w.processProjection(ctx, r.m))
			if got := r.namen(t, `SELECT name FROM messreihe`); !slices.Equal(got, []string{"a", "c"}) {
				t.Fatalf("Read-Model %q", got)
			}
			if cp, top := checkpointVon(t, r.db, "projection:messreihe", "local"), maxSeq(t, r.db); cp != top {
				t.Errorf("Checkpoint %d, erwartet %d", cp, top)
			}
			if n := len(r.db.work.deferred[workKey{"project", "messreihe", "local"}]); n != 1 {
				t.Errorf("%d Aggregate zum Nachholen vorgemerkt", n)
			}
			r.meldetB(t, r.db.reconcileProjection(ctx, r.m, ""))

			r.setzePayload(t, r.gute)
			mussOk(t, r.db.reconcileProjection(ctx, r.m, ""))
			if got := r.namen(t, `SELECT name FROM messreihe`); !slices.Equal(got, []string{"a", "b", "c"}) {
				t.Errorf("nach dem Nachholen %q", got)
			}
		})
	}
}

func maxSeq(t *testing.T, db *DB) (seq int64) {
	t.Helper()
	mussOk(t, db.q().QueryRowContext(context.Background(), `SELECT MAX(seq) FROM messreihe_events`).Scan(&seq))
	return seq
}

func TestSnapshotsUndRebuildLaufenWeiter(t *testing.T) {
	t.Parallel()
	for fall, verdorben := range map[string]string{"unlesbar": unlesbar, "Panik": panisch} {
		t.Run(fall, func(t *testing.T) {
			t.Parallel()
			r := messreihenDB(t, verdorben)
			ctx := context.Background()
			r.meldetB(t, r.db.maybeSnapshot(ctx, r.m, ""))
			want := []string{r.ids["a"], r.ids["c"]}
			slices.Sort(want)
			if got := r.namen(t, `SELECT aggregate_id FROM messreihe_snapshots`); !slices.Equal(got, want) {
				t.Errorf("Snapshots für %q", got)
			}

			_, err := r.db.q().ExecContext(ctx, `UPDATE messreihe SET summe = 99`)
			mussOk(t, err)
			r.meldetB(t, RebuildProjection[Messreihe](ctx, r.db))
			// b behält seinen letzten Stand, a und c sind neu gefaltet.
			if got := r.namen(t, `SELECT name FROM messreihe WHERE summe = 1`); !slices.Equal(got, []string{"a", "c"}) {
				t.Errorf("neu gebaut %q", got)
			}
		})
	}
}

func TestArchivLaeuftWeiter(t *testing.T) {
	t.Parallel()
	r := messreihenDB(t, unlesbar)
	if r.db.dial.name() != "sqlite" {
		t.Skip("der Trigger ist SQLite-Syntax")
	}
	r.setzePayload(t, r.gute)
	ctx := WithTenant(context.Background(), SingleTenant)
	for range 2 {
		mussOk(t, r.db.maybeSnapshot(ctx, r.m, ""))
		for _, id := range r.ids {
			agg, err := Load[Messreihe](ctx, r.db, mustID(t, id))
			mussOk(t, err)
			_, err = agg.Append(ctx, MessungErfasst{Name: agg.Name, Wert: 1})
			mussOk(t, err)
		}
	}
	projiziere(t, r.db, "Messreihe")
	_, err := r.db.q().ExecContext(ctx, `CREATE TRIGGER nein BEFORE INSERT ON messreihe_events_archive
		WHEN NEW.aggregate_id = '`+r.ids["b"]+`' BEGIN SELECT RAISE(ABORT, 'nein'); END`)
	mussOk(t, err)
	r.meldetB(t, r.db.maybeArchive(context.Background(), r.m, ""))
	if got := r.namen(t, `SELECT DISTINCT aggregate_id FROM messreihe_events_archive`); len(got) != 2 {
		t.Errorf("archiviert %q", got)
	}
}

func mustID(t *testing.T, s string) ID {
	t.Helper()
	id, err := ParseID(s)
	mussOk(t, err)
	return id
}

func TestReaktorUeberlebtEinePanik(t *testing.T) {
	t.Parallel()
	r := messreihenDB(t, unlesbar)
	ctx := context.Background()
	calls := 0
	OnEvent[Messreihe](r.db, "messung.*", func(context.Context, CloudEvent, Tx) error {
		if calls++; calls == 1 {
			panic("Handler kaputt")
		}
		return nil
	}, Named("zaehlt"))

	err := r.db.newRegionWorker("").processReactor(ctx, r.db.reactors[0])
	if err == nil || !strings.Contains(err.Error(), "Panik") || !strings.Contains(err.Error(), "aggregat_fehler_test.go") {
		t.Fatalf("Meldung ohne Stelle: %v", err)
	}
	if cp := checkpointVon(t, r.db, "view:zaehlt", "local"); cp != 0 {
		t.Errorf("Checkpoint %d trotz Panik", cp)
	}
	mussOk(t, r.db.newRegionWorker("").processReactor(ctx, r.db.reactors[0]))
	if calls != 4 {
		t.Errorf("%d Zustellungen, erwartet 4", calls)
	}
}

func TestPanikImWorkerWirdZumFehler(t *testing.T) {
	t.Parallel()
	db, _ := esTestDB(t)
	err := db.newRegionWorker("").bounded(context.Background(), "aufgabe", "", func(context.Context) error {
		panic("irgendwo")
	})
	if err == nil || !strings.Contains(err.Error(), "Panik: irgendwo") {
		t.Fatalf("Fehler: %v", err)
	}
}

func TestVerbindungsfehlerSindKeineAggregatfehler(t *testing.T) {
	t.Parallel()
	for _, err := range []error{context.Canceled, context.DeadlineExceeded, errors.New("Verbindung weg")} {
		if isAggregateError(err) || (err.Error() != "Verbindung weg" && isAggregateError(aggregateFault(err))) {
			t.Errorf("%v gilt als Aggregatfehler", err)
		}
	}
}
