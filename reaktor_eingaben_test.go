package orm

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
)

// Fehler in Registrierungen fallen beim Start auf, nicht als stilles Nichtstun.

func TestUngueltigesMusterIstEinFehler(t *testing.T) {
	t.Parallel()
	for _, pattern := range []string{"ticket.[", `ticket.\`, "[]", "x[a-"} {
		db, ctx := esTestDB(t)
		OnEvent[Ticket](db, pattern, func(context.Context, CloudEvent, Tx) error { return nil })
		if err := db.StartWorkers(ctx); err == nil || !strings.Contains(err.Error(), "Muster") {
			t.Errorf("StartWorkers mit %q: %v", pattern, err)
		}
		_, err := New[Ticket](db).Append(ctx, TicketOpened{Title: "A"})
		mussOk(t, err)
		if err := db.newRegionWorker("").processReactor(ctx, db.reactors[0]); err == nil {
			t.Errorf("Reaktor mit %q meldet nichts", pattern)
		}
		if cp := checkpointVon(t, db, "view:Ticket:"+pattern, "local"); cp != 0 {
			t.Errorf("Checkpoint %d mit %q", cp, pattern)
		}
	}
}

func TestDoppelterUpcasterIstEinFehler(t *testing.T) {
	t.Parallel()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Ticket](db, EventSourced(), ticketEvents())
	type alt struct{ Note string }
	um := func(a alt) (NoteAdded, error) { return NoteAdded{Note: a.Note}, nil }
	Upcast(db, "ticket.note_added", 1, um)
	Upcast(db, "ticket.note_added", 1, um)
	err = db.Migrate(context.Background())
	if err == nil || !strings.Contains(err.Error(), `"ticket.note_added" v1`) || !strings.Contains(err.Error(), "eindeutig") {
		t.Fatalf("Migrate: %v", err)
	}
}

func TestAtVersionUnterEinsIstNichtGefunden(t *testing.T) {
	t.Parallel()
	db, ctx := esTestDB(t)
	tk := New[Ticket](db)
	_, err := tk.Append(ctx, TicketOpened{Title: "A"}, NoteAdded{Note: "1"})
	mussOk(t, err)
	for _, v := range []int64{0, -1, math.MinInt64} {
		if got, err := tk.AtVersion(ctx, v); !errors.Is(err, ErrNotFound) {
			t.Errorf("AtVersion(%d): %v, %v", v, got, err)
		}
	}
}
