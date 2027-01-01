package orm

import (
	"context"
	"testing"
)

// Snapshot- und Archivlauf arbeiten in begrenzten Stapeln und setzen beim
// nächsten Lauf fort.

func TestSnapshotsUndArchivInStapeln(t *testing.T) {
	t.Parallel()
	const stapel, aggregate = 5, 8
	db, ctx := esTestDB(t, ticketEvents(), SnapshotEvery(1))
	db.maintainBatch, db.rebuildBatch = stapel, stapel
	bg, m := context.Background(), modelVon[Ticket](db)
	tickets := make([]*Ticket, aggregate)
	for i := range tickets {
		tickets[i] = New[Ticket](db)
		_, err := tickets[i].Append(ctx, TicketOpened{Title: "A"})
		mussOk(t, err)
	}
	erwarte := func(query string, want int) {
		t.Helper()
		var n int
		mussOk(t, db.q().QueryRowContext(bg, query).Scan(&n))
		if n != want {
			t.Fatalf("%s: %d, erwartet %d", query, n, want)
		}
	}
	mussOk(t, db.maybeSnapshot(bg, m, ""))
	erwarte(`SELECT COUNT(*) FROM ticket_snapshots`, stapel)
	mussOk(t, db.maybeSnapshot(bg, m, ""))
	erwarte(`SELECT COUNT(*) FROM ticket_snapshots`, aggregate)

	for _, tk := range tickets {
		_, err := tk.Append(ctx, NoteAdded{Note: "1"})
		mussOk(t, err)
	}
	mussOk(t, db.maybeSnapshot(bg, m, ""))
	mussOk(t, db.maybeSnapshot(bg, m, ""))
	projiziere(t, db, "Ticket")
	mussOk(t, db.maybeArchive(bg, m, ""))
	erwarte(`SELECT COUNT(*) FROM ticket_events_archive`, stapel)
	mussOk(t, db.maybeArchive(bg, m, ""))
	erwarte(`SELECT COUNT(*) FROM ticket_events_archive`, aggregate)
	jobs, err := db.archiveCandidates(bg, m, "", "", "")
	mussOk(t, err)
	if len(jobs) != 0 {
		t.Errorf("%d Aggregate bleiben Kandidaten", len(jobs))
	}

	// Auch der Rebuild geht über mehrere Stapel.
	_, err = db.q().ExecContext(bg, `UPDATE ticket SET title = 'x'`)
	mussOk(t, err)
	mussOk(t, RebuildProjection[Ticket](bg, db))
	erwarte(`SELECT COUNT(*) FROM ticket WHERE title = 'A'`, aggregate)
}
