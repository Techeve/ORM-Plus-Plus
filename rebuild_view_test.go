package orm

import (
	"context"
	"testing"
)

// RebuildView nimmt den Lesezeiger nur zurück, wenn es den Strom auch neu zustellen kann.
func TestRebuildViewBehaeltOhneVoraussetzungenDenLesezeiger(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	setup := func(db *DB) {
		Register[Ticket](db, EventSourced(), ticketEvents())
		nichts := func(context.Context, CloudEvent, Tx) error { return nil }
		OnEvent[Ticket](db, "ticket.*", nichts, Named("sicht"))
		OnEvent[Schloss](db, "schloss.*", nichts, Named("fremd")) // Schloss ist nicht registriert
	}
	db := mussStarten(t, store, setup)
	_, err := New[Ticket](db).Append(einzelTenant, TicketOpened{Title: "x"})
	mussOk(t, err)
	mussOk(t, RebuildView(bg, db, "sicht"))
	mustExec(t, db, `INSERT INTO ormpp_checkpoints (consumer, geo, seq, model) VALUES ('view:fremd', 'local', 5, 'schloss')`)

	bleibt := func(fall string, instanz *DB, view string, stand int) {
		t.Helper()
		if err := RebuildView(bg, instanz, view); err == nil {
			t.Errorf("%s: RebuildView ohne Fehler", fall)
		}
		var seq int
		mussOk(t, db.q().QueryRowContext(bg,
			`SELECT COALESCE(SUM(seq), 0) FROM ormpp_checkpoints WHERE consumer = ?`, "view:"+view).Scan(&seq))
		if seq != stand {
			t.Errorf("%s: Lesezeiger %d, erwartet %d", fall, seq, stand)
		}
	}
	neu, err := Open(store())
	mussOk(t, err)
	t.Cleanup(func() { neu.Close() })
	setup(neu)
	bleibt("ohne Migrate", neu, "sicht", 1)
	bleibt("ohne Model", db, "fremd", 5)
	mustExec(t, db, `ALTER TABLE ticket_events_archive RENAME TO ticket_events_archive_weg`)
	bleibt("Log nicht lesbar", db, "sicht", 1)
}
