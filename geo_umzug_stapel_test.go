package orm

import (
	"context"
	"errors"
	"testing"
)

// Ein Umzug hält die Sperren beider Regionen nur für begrenzte Stapel und endet
// auch gegen laufende Schreibzugriffe.

func TestUmzugZaehltDasArchivInDenStapel(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := umzugsDB(t)
	db.moveBatch = 50
	m := db.reg.byName["Ticket"]
	tenant := neuerTenant(t, db, "Zieht")
	alt := inRegion(tenant, "eu-central")
	tickets := []*Ticket{New[Ticket](db), New[Ticket](db)}
	for range 3 { // Snapshots, danach wandert der Anfang ins Archiv
		for _, tk := range tickets {
			ticketMitEreignissen(t, db, alt, tk, 20)
		}
		mussOk(t, db.maybeSnapshot(bg, m, "eu-central"))
	}
	projiziere(t, db, "Ticket")
	mussOk(t, db.maybeArchive(bg, m, "eu-central"))
	if n := len(zeilen(t, db, "ticket_events_archive", "aggregate_id", tickets[0].ID())); n < 30 {
		t.Fatalf("Vorlauf: nur %d Events archiviert", n)
	}

	stapel := 0
	db.afterMoveBatch = func() error { stapel++; return nil }
	mussOk(t, db.MoveTenant(bg, tenant, "na"))
	if stapel != 2 {
		t.Errorf("%d Stapel für zwei Aggregate mit je 60 Events, erwartet 2", stapel)
	}
	for _, tk := range tickets {
		geladen, err := Load[Ticket](inRegion(tenant, "na"), db, tk.ID())
		mussOk(t, err)
		if geladen.Version() != 60 {
			t.Errorf("Version %d, erwartet 60", geladen.Version())
		}
	}
}

func TestUmzugEndetGegenNeueAggregate(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := umzugsDB(t)
	db.moveBatch = 20
	tenant := neuerTenant(t, db, "Zieht")
	alt := inRegion(tenant, "eu-central")
	ticketMitEreignissen(t, db, alt, New[Ticket](db), db.moveBatch)

	stapel := 0
	db.afterMoveBatch = func() error {
		if stapel++; stapel < 20 { // je Stapel ein neues, so groß wie ein Stapel
			ticketMitEreignissen(t, db, alt, New[Ticket](db), db.moveBatch)
		}
		return nil
	}
	err := db.MoveTenant(bg, tenant, "na")
	if !errors.Is(err, ErrRegionHasData) {
		t.Fatalf("MoveTenant: %v, erwartet ErrRegionHasData", err)
	}
	if stapel > 2*geoMovePasses {
		t.Errorf("%d Stapel: Der Durchgang läuft den neuen Aggregaten hinterher", stapel)
	}
}
