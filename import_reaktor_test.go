package orm

import (
	"bytes"
	"context"
	"testing"
	"time"
)

// Reaktoren bekommen die Events eines Imports erst, wenn er fertig ist. Was ein
// abgebrochener hinterließ, überspringen sie; der nächste Versuch ersetzt es.
func TestReaktorWartetAufImport(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	db.importBatch = 5
	var bekommen []string
	OnEvent[Ticket](db, "*", func(_ context.Context, e CloudEvent, _ Tx) error {
		bekommen = append(bekommen, e.Subject)
		return nil
	}, Named("pruefer"))
	m := db.reg.byName["Ticket"]
	geo, err := db.defaultGeo()
	mussOk(t, err)
	reagiere := func(erwartet int, schritt string) {
		t.Helper()
		bekommen = nil
		mussOk(t, db.reactRegion(bg, m, db.reactors[0], "pruefer", geo))
		if len(bekommen) != erwartet {
			t.Errorf("%s: %d Events, erwartet %d", schritt, len(bekommen), erwartet)
		}
	}
	stand := func() int64 {
		cp, err := getCheckpoint(bg, db.qr(), "pruefer", geo)
		mussOk(t, err)
		return cp
	}

	tenant, _ := pruefTenant(t, db)
	var saetze []satz
	for range db.importBatch + 1 {
		saetze = append(saetze, eroeffnet(db, NewID()))
	}
	strom := sicherung(t, db, saetze...)
	// Verschwindet die Instanz mitten im Schreiben, räumt niemand auf.
	job, err := db.Tenants().newImportJob(bg, tenant, nil)
	mussOk(t, err)
	job.previous = "active"
	mussOk(t, job.mark(bg))
	if job.load(bg, bytes.NewReader(ohneSchlusszeile(strom))) == nil {
		t.Fatal("abgeschnittener Strom angenommen")
	}
	if zaehle(t, db, "ticket_events", tenant) == 0 {
		t.Fatal("kein Teilstand")
	}

	belege := func(ttl time.Duration) {
		_, err := db.acquireLease(bg, importLeaseName(tenant), ttl)
		mussOk(t, err)
	}
	belege(time.Minute)
	if reagiere(0, "laufend"); stand() != 0 {
		t.Error("der Checkpoint wartet nicht auf den laufenden Import")
	}
	belege(-time.Second)
	if reagiere(0, "abgebrochen"); stand() == 0 {
		t.Error("der abgebrochene Import hält den Checkpoint auf")
	}
	marks, err := db.importMarks(bg)
	mussOk(t, err)
	if mark, ok := marks[tenant.String()]; !ok || mark.token != "" {
		t.Errorf("Marke nach dem Überspringen: %+v, vorhanden %v", mark, ok)
	}

	_, ctx := pruefTenant(t, db)
	ticket := New[Ticket](db)
	_, err = ticket.Append(ctx, TicketOpened{Title: "neu"})
	mussOk(t, err)
	reagiere(1, "anderer Tenant")

	mussOk(t, importiere(db, tenant, strom))
	reagiere(len(saetze), "fertig")
}

// Ein Purge nimmt auch vorgemerkte Änderungen und Zuordnungen des Tenants mit.
func TestPurgeLeertNachlauf(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	weg, _ := pruefTenant(t, db)
	bleibt, _ := pruefTenant(t, db)
	for _, tenant := range []ID{weg, bleibt} {
		for _, stmt := range []string{
			`INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, changed_at) VALUES ('alt', 'x', 'update', ?, '')`,
			`INSERT INTO ormpp_dualwrite_ids (tbl, tenant_id, old_id, new_id) VALUES ('alt', ?, 'a', 'b')`,
		} {
			_, err := db.q().ExecContext(bg, stmt, tenant.String())
			mussOk(t, err)
		}
	}
	mussOk(t, db.Tenants().Archive(bg, weg))
	mussOk(t, db.Tenants().Purge(bg, weg))
	for _, table := range []string{"ormpp_dualwrite_queue", "ormpp_dualwrite_ids"} {
		if a, b := zaehle(t, db, table, weg), zaehle(t, db, table, bleibt); a != 0 || b != 1 {
			t.Errorf("%s: %d Zeilen des gelöschten Tenants, %d des anderen", table, a, b)
		}
	}
}
