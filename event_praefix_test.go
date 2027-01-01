package orm

import (
	"bytes"
	"errors"
	"log"
	"log/slog"
	"strings"
	"testing"
)

func ticketModell(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) }

// Ereignisse unter einem anderen Präfix wären nach dem Start nicht mehr lesbar.
func TestMigrateLehntFremdesEreignisPraefixAb(t *testing.T) {
	t.Parallel()
	for _, quelle := range []string{"ticket_events", "ticket_events_archive"} {
		t.Run(quelle, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			db := mussStarten(t, store, ticketModell, EventTypePrefix("de.alt"))
			a := New[Ticket](db)
			_, err := a.Append(einzelTenant, TicketOpened{Title: "x"})
			mussOk(t, err)
			if quelle == "ticket_events_archive" {
				for _, stmt := range []string{
					`INSERT INTO ticket_events_archive SELECT * FROM ticket_events`, `DELETE FROM ticket_events`} {
					_, err := db.q().ExecContext(einzelTenant, stmt)
					mussOk(t, err)
				}
			}
			typen := anzahl(t, db, "ormpp_event_types")
			mussOk(t, db.Close())

			zwei, err := startDB(t, store, ticketModell, EventTypePrefix("de.neu"))
			if !errors.Is(err, ErrUnknownEventType) || !strings.Contains(err.Error(), `orm.EventTypePrefix("de.alt")`) {
				t.Fatalf("Migrate: %v", err)
			}
			if n := anzahl(t, zwei, "ormpp_event_types"); n != typen {
				t.Fatalf("Typ-Wörterbuch: %d Einträge, vor dem abgelehnten Start %d", n, typen)
			}
			mussOk(t, zwei.Close())
			db = mussStarten(t, store, ticketModell, EventTypePrefix("de.alt"))
			if quelle == "ticket_events" {
				_, err = Load[Ticket](einzelTenant, db, a.ID())
				mussOk(t, err)
			}
		})
	}
}

// Auch ein kürzeres Präfix, unter dem die alten Typen scheinbar passen, fällt auf.
func TestMigrateLehntGekuerztesEreignisPraefixAb(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := mussStarten(t, store, ticketModell, EventTypePrefix("de.app.modelle"))
	_, err := New[Ticket](db).Append(einzelTenant, TicketOpened{Title: "x"})
	mussOk(t, err)
	mussOk(t, db.Close())
	_, err = startDB(t, store, ticketModell, EventTypePrefix("de.app"))
	if !errors.Is(err, ErrUnknownEventType) || !strings.Contains(err.Error(), `orm.EventTypePrefix("de.app.modelle")`) {
		t.Fatalf("Migrate: %v", err)
	}
}

// Ohne Ereignisse darf das Präfix wechseln.
func TestMigrateErlaubtNeuesPraefixOhneEreignisse(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	mussOk(t, mussStarten(t, store, ticketModell, EventTypePrefix("de.alt")).Close())
	mussStarten(t, store, ticketModell, EventTypePrefix("de.neu"))
}

// Ein unbekannter Name mit passendem Präfix stammt von einer neueren Instanz.
// Nicht parallel: fängt das Standard-Log ein.
func TestMigrateWarntBeiUnbekanntemEreignisNamen(t *testing.T) {
	store := newTestStore(t)
	db := mussStarten(t, store, ticketModell, EventTypePrefix("de.alt"))
	// Auch ein Name, der auf einen deklarierten endet, ist bei benutztem Präfix nur neu.
	_, err := db.q().ExecContext(einzelTenant, `INSERT INTO ormpp_event_types (type_id, type)
		VALUES (900, 'de.alt.verschoben.ticket.opened.v1')`)
	mussOk(t, err)
	a := New[Ticket](db)
	_, err = a.Append(einzelTenant, TicketOpened{Title: "x"})
	mussOk(t, err)
	_, err = db.q().ExecContext(einzelTenant, `UPDATE ticket_events SET type_id = 900`)
	mussOk(t, err)
	mussOk(t, db.Close())

	var buf bytes.Buffer
	vorher, ziel, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(vorher); log.SetOutput(ziel); log.SetFlags(flags) })
	mussStarten(t, store, ticketModell, EventTypePrefix("de.alt"))
	if !strings.Contains(buf.String(), "de.alt.verschoben.ticket.opened.v1") {
		t.Fatalf("keine Warnung: %q", buf.String())
	}
}
