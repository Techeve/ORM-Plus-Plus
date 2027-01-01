package orm

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

// ticketAuszug ist der Export eines Tenants mit einem Ticket.
func ticketAuszug(t *testing.T, notizen int) (string, ID) {
	t.Helper()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) })
	tenant := neuerTenant(t, db, "Quelle")
	ereignisse := []any{TicketOpened{Title: "x"}}
	for range notizen {
		ereignisse = append(ereignisse, NoteAdded{Note: "n"})
	}
	a := New[Ticket](db)
	_, err := a.Append(WithTenant(context.Background(), tenant), ereignisse...)
	mussOk(t, err)
	var out bytes.Buffer
	mussOk(t, db.Tenants().Export(context.Background(), tenant, &out))
	return out.String(), a.ID()
}

// ticketInVersion deklariert ticket.opened in der genannten Version, mit Upcastern ab den Versionen von.
func ticketInVersion(version int, von ...int) func(*DB) {
	return func(db *DB) {
		Register[Ticket](db, EventSourced(), Events(E[TicketOpened]("ticket.opened", V(version)),
			E[NoteAdded]("ticket.note_added"), E[TicketClosed]("ticket.closed")))
		for _, v := range von {
			Upcast(db, "ticket.opened", v, func(o TicketOpened) (TicketOpened, error) {
				return TicketOpened{Title: o.Title + " gehoben"}, nil
			})
		}
	}
}

func TestImportHebtAeltereEreignisse(t *testing.T) {
	t.Parallel()
	strom, agg := ticketAuszug(t, 0)
	store := newTestStore(t)
	db := mussStarten(t, store, ticketInVersion(2, 1))
	tenant := neuerTenant(t, db, "Ziel")
	mussOk(t, db.Tenants().Import(context.Background(), tenant, strings.NewReader(strom), AllowUnsigned()))

	got, err := Load[Ticket](WithTenant(context.Background(), tenant), db, agg)
	mussOk(t, err)
	if got.Title != "x gehoben" {
		t.Errorf("Titel %q", got.Title)
	}
	mussStarten(t, store, ticketInVersion(2, 1)) // der Bestand bleibt startfähig
}

func TestImportOhneUpcasterKetteLaesstDenTenantWieErWar(t *testing.T) {
	t.Parallel()
	strom, _ := ticketAuszug(t, 0)
	bg := context.Background()
	for fall, setup := range map[string]func(*DB){
		"ohne Upcaster": ticketInVersion(2),
		"Kette lückig":  ticketInVersion(3, 2),
	} {
		db := mussStarten(t, newTestStore(t), setup)
		tenant := neuerTenant(t, db, "Ziel")
		_, err := New[Ticket](db).Append(WithTenant(bg, tenant), TicketOpened{Title: "Bestand"})
		mussOk(t, err)
		mussOk(t, db.Tenants().Archive(bg, tenant))

		err = db.Tenants().Import(bg, tenant, strings.NewReader(strom), AllowUnsigned())
		if !errors.Is(err, ErrUnknownEventType) {
			t.Errorf("%s: %v, erwartet ErrUnknownEventType", fall, err)
		}
		info, err := db.Tenants().Get(bg, tenant)
		mussOk(t, err)
		var alte int
		mussOk(t, db.q().QueryRowContext(bg, `SELECT COUNT(*) FROM ormpp_event_types WHERE type LIKE '%ticket.opened.v1'`).Scan(&alte))
		if n := zaehle(t, db, "ticket_events", tenant); n != 1 || info.Status != "archived" || alte != 0 {
			t.Errorf("%s: %d Ereignisse, Status %q, %d alte Typen", fall, n, info.Status, alte)
		}
	}
}
