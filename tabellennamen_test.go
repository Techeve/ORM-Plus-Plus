package orm

import (
	"strings"
	"testing"
)

// Zwei Modelle dürfen keine Tabelle teilen, auch keine Neben- oder Partitionstabelle.
func TestMigrateLehntDoppeltBelegteTabellenAb(t *testing.T) {
	t.Parallel()
	type TicketEvents struct {
		ID ID `orm:"pk"`
	}
	type TicketSnapshots struct {
		ID ID `orm:"pk"`
	}
	type TicketGeoEu struct {
		ID ID `orm:"pk"`
	}
	type TicketEventsArchiveGeoDefault struct {
		ID ID `orm:"pk"`
	}
	faelle := map[string]func(*DB){
		"ticket_events":    func(db *DB) { Register[TicketEvents](db, CRUD()) },
		"ticket_snapshots": func(db *DB) { Register[TicketSnapshots](db, CRUD()) },
		"ticket_geo_eu":    func(db *DB) { Register[TicketGeoEu](db, CRUD()) },
		"ticket_events_archive_geo_default": func(db *DB) {
			Register[TicketEventsArchiveGeoDefault](db, CRUD())
		},
	}
	for tabelle, zweites := range faelle {
		t.Run(tabelle, func(t *testing.T) {
			t.Parallel()
			db, err := startDB(t, newTestStore(t), func(db *DB) {
				Register[Ticket](db, EventSourced(), ticketEvents())
				zweites(db)
				Topology(db, Region("eu"), Region("na"))
			})
			if err == nil || !strings.Contains(err.Error(), tabelle) {
				t.Fatalf("Migrate: %v, erwartet Meldung mit %s", err, tabelle)
			}
			spalten, err := db.dial.tableColumns(db.q(), "ormpp_tenants")
			mussOk(t, err)
			if len(spalten) != 0 {
				t.Fatal("Migrate hat vor der Ablehnung Tabellen angelegt")
			}
		})
	}
}
