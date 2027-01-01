package orm

import (
	"context"
	"testing"
	"time"
)

// Events anderer Mandanten belegen den Puffer eines Watchers nicht.

func TestWatchPuffertNurEigeneEvents(t *testing.T) {
	t.Parallel()
	db, _ := esTestDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := WithTenant(ctx, neuerTenant(t, db, "A"))
	b := WithTenant(ctx, neuerTenant(t, db, "B"))
	out := Watch[Ticket](b, db)

	schreibe := func(ctx context.Context, n int) {
		payloads := make([]any, n)
		for i := range payloads {
			payloads[i] = NoteAdded{Note: "x"}
		}
		_, err := New[Ticket](db).Append(ctx, payloads...)
		mussOk(t, err)
	}
	const eigene = 70 // mehr als der Ausgangskanal fasst: der Rest wartet im Watcher
	schreibe(b, eigene)
	for frist := time.Now().Add(10 * time.Second); len(out) < cap(out); time.Sleep(time.Millisecond) {
		if time.Now().After(frist) {
			t.Fatalf("Ausgang füllt sich nicht: %d", len(out))
		}
	}
	for range 3 {
		schreibe(a, 100)
	}
	schreibe(b, 1)

	for got := 0; got < eigene+1; got++ {
		select {
		case <-out:
		case <-time.After(5 * time.Second):
			t.Fatalf("%d von %d eigenen Events", got, eigene+1)
		}
	}
}
