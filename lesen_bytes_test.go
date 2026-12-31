package orm

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Events werden nach Bytes begrenzt gelesen, mindestens eines je Seite.
func TestEventsWerdenNachBytesGelesen(t *testing.T) {
	t.Parallel()
	db, ctx := esTestDB(t)
	bg, m := context.Background(), modelVon[Ticket](db)
	const anzahl = 12
	gross := strings.Repeat("n", 1<<20)
	tk := New[Ticket](db)
	_, err := tk.Append(ctx, TicketOpened{Title: "groß"})
	mussOk(t, err)
	for i := range anzahl {
		_, err := tk.Append(ctx, NoteAdded{Note: fmt.Sprintf("%02d%s", i, gross)})
		mussOk(t, err)
	}
	query := fmt.Sprintf(`SELECT %s FROM %q ORDER BY aggregate_seq`, esEventSelect(m), esEventsTable(m))
	seite, err := fetchEventRows(bg, db.qr(), m, query, nil)
	mussOk(t, err)
	if len(seite) == 0 || len(seite) > 10 {
		t.Fatalf("eine Seite mit %d Events zu je 1 MiB", len(seite))
	}

	var gelesen int64
	for ce, err := range tk.History(ctx) {
		mussOk(t, err)
		if ce.AggregateSeq != gelesen+1 {
			t.Fatalf("Reihenfolge: %d nach %d", ce.AggregateSeq, gelesen)
		}
		gelesen = ce.AggregateSeq
	}
	if gelesen != anzahl+1 {
		t.Fatalf("History liefert %d Events", gelesen)
	}
	var gestroemt int
	for _, err := range Stream[Ticket](ctx, db) {
		mussOk(t, err)
		gestroemt++
	}
	if gestroemt != anzahl+1 {
		t.Fatalf("Stream liefert %d Events", gestroemt)
	}
}
