package orm

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

// Ein Reaktor bekommt mehrere Events je Transaktion und kommt auch dann voran,
// wenn die Frist des Laufs abläuft.

func ticketsMitReaktor(t *testing.T, n int, fn func(ctx context.Context, ce CloudEvent, tx Tx) error) (*DB, *regionWorker) {
	t.Helper()
	db, ctx := esTestDB(t)
	tk := New[Ticket](db)
	for range n {
		_, err := tk.Append(ctx, NoteAdded{Note: "n"})
		mussOk(t, err)
	}
	OnEvent[Ticket](db, "*", fn, Named("folge"))
	return db, db.newRegionWorker("")
}

func TestReaktorFasstEventsZusammen(t *testing.T) {
	t.Parallel()
	transaktionen := map[Tx]bool{}
	var folge []int64
	db, w := ticketsMitReaktor(t, 10, func(_ context.Context, ce CloudEvent, tx Tx) error {
		transaktionen[tx], folge = true, append(folge, ce.AggregateSeq)
		return nil
	})
	mussOk(t, w.processReactor(context.Background(), db.reactors[0]))
	if len(transaktionen) > 2 || !slices.Equal(folge, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}) {
		t.Fatalf("%d Transaktionen, Zustellung %v", len(transaktionen), folge)
	}
}

// Scheitert ein Event, bleiben die davor zugestellt und seine Wirkungen nicht.
func TestReaktorFehlerBehaeltDenFortschritt(t *testing.T) {
	t.Parallel()
	kaputt := errors.New("kaputt")
	var folge []int64
	var db *DB
	db, w := ticketsMitReaktor(t, 6, func(ctx context.Context, ce CloudEvent, tx Tx) error {
		folge = append(folge, ce.AggregateSeq)
		if _, err := tx.q().ExecContext(ctx, `INSERT INTO folgen (n) VALUES (?)`, ce.AggregateSeq); err != nil {
			return err
		}
		if ce.AggregateSeq == 4 && len(folge) == 4 {
			return kaputt
		}
		return nil
	})
	bg := context.Background()
	_, err := db.q().ExecContext(bg, `CREATE TABLE folgen (n BIGINT)`)
	mussOk(t, err)
	w.regionPause = 0
	db.regionPause = 0
	wantErr(t, "erster Lauf", w.processReactor(bg, db.reactors[0]), kaputt)
	mussOk(t, w.processReactor(bg, db.reactors[0]))
	if !slices.Equal(folge, []int64{1, 2, 3, 4, 4, 5, 6}) {
		t.Errorf("Zustellung %v", folge)
	}
	var n int
	mussOk(t, db.q().QueryRowContext(bg, `SELECT COUNT(*) FROM folgen`).Scan(&n))
	if n != 6 {
		t.Errorf("%d Wirkungen, erwartet 6", n)
	}
}

func TestReaktorPausiertNichtNachFortschritt(t *testing.T) {
	t.Parallel()
	db, w := ticketsMitReaktor(t, 20, func(context.Context, CloudEvent, Tx) error {
		time.Sleep(100 * time.Millisecond)
		return nil
	})
	db.regionTimeout = 1200 * time.Millisecond
	mussOk(t, w.processReactor(context.Background(), db.reactors[0]))
	cp := checkpointVon(t, db, "view:folge", "local")
	if cp == 0 || cp >= 20 || w.paused(taskKey("view:folge", "local")) {
		t.Fatalf("Checkpoint %d, pausiert: %v", cp, w.paused(taskKey("view:folge", "local")))
	}
}

// Ein Event, das die Frist sprengt, hält die davor nicht zurück.
func TestReaktorSchreibtVorEinemHaengendenEventFest(t *testing.T) {
	t.Parallel()
	db, w := ticketsMitReaktor(t, 6, func(_ context.Context, ce CloudEvent, _ Tx) error {
		if ce.AggregateSeq == 4 {
			time.Sleep(500 * time.Millisecond)
		}
		return nil
	})
	db.regionTimeout, db.regionPause, w.regionPause = 450*time.Millisecond, 0, 0
	bg := context.Background()
	for range 3 {
		_ = w.processReactor(bg, db.reactors[0])
	}
	if cp := checkpointVon(t, db, "view:folge", "local"); cp != 3 {
		t.Fatalf("Checkpoint %d, erwartet 3", cp)
	}
}
