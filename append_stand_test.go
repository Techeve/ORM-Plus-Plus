package orm

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// Ein Append setzt nur auf dem Log fort, aus dem der Stand geladen wurde.

// ruecksicherung spielt den Tenant auf den Stand der Sicherung zurück.
func ruecksicherung(t *testing.T, db *DB, tenant ID, sicherung []byte) {
	t.Helper()
	bg := context.Background()
	mussOk(t, db.Tenants().Archive(bg, tenant))
	mussOk(t, db.Tenants().Import(bg, tenant, bytes.NewReader(sicherung)))
}

func exportiert(t *testing.T, db *DB, tenant ID) []byte {
	t.Helper()
	var out bytes.Buffer
	mussOk(t, db.Tenants().Export(context.Background(), tenant, &out))
	return out.Bytes()
}

// erwarteUnveraendert: Der Append meldet den Konflikt und hinterlässt keine Lücke.
func erwarteUnveraendert(t *testing.T, db *DB, ctx context.Context, tk *Ticket, notizen int) {
	t.Helper()
	_, err := tk.Append(ctx, NoteAdded{Note: "spät"})
	wantErr(t, "Append auf verändertem Log", err, ErrVersionConflict)
	geladen, err := Load[Ticket](ctx, db, tk.ID())
	mussOk(t, err)
	if len(geladen.Notes) != notizen {
		t.Fatalf("Notizen %q, erwartet %d", geladen.Notes, notizen)
	}
}

func TestAppendNachRuecksicherungAufKuerzerenStandIstEinKonflikt(t *testing.T) {
	t.Parallel()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	tk := New[Ticket](db)
	_, err := tk.Append(ctx, TicketOpened{Title: "x"})
	mussOk(t, err)
	alt := exportiert(t, db, tenant)
	_, err = tk.Append(ctx, NoteAdded{Note: "1"}, NoteAdded{Note: "2"})
	mussOk(t, err)
	ruecksicherung(t, db, tenant, alt)

	erwarteUnveraendert(t, db, ctx, tk, 0)
	wantErr(t, "auch beim zweiten Versuch", appendNotiz(ctx, tk), ErrVersionConflict)
	mussOk(t, tk.Refresh(ctx))
	mussOk(t, appendNotiz(ctx, tk))
}

func appendNotiz(ctx context.Context, tk *Ticket) error {
	_, err := tk.Append(ctx, NoteAdded{Note: "neu"})
	return err
}

func TestAppendOhneEreignisImLogIstEinKonflikt(t *testing.T) {
	t.Parallel()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	leer := exportiert(t, db, tenant)
	tk := New[Ticket](db)
	_, err := tk.Append(ctx, TicketOpened{Title: "x"})
	mussOk(t, err)
	ruecksicherung(t, db, tenant, leer)

	wantErr(t, "Append ohne Log", appendNotiz(ctx, tk), ErrVersionConflict)
	_, err = Load[Ticket](ctx, db, tk.ID())
	wantErr(t, "Load", err, ErrNotFound)
	list, err := Query[Ticket](db, ctx).All()
	mussOk(t, err)
	if len(list) != 0 {
		t.Fatalf("%d Read-Models nach der Rücksicherung", len(list))
	}
}

// Ist das Log wieder gleich lang, aber ein anderes, gilt der geladene Stand
// auch nicht mehr.
func TestAppendAufAnderemGleichLangemLogIstEinKonflikt(t *testing.T) {
	t.Parallel()
	for name, snapshot := range map[string]bool{"aus Events geladen": false, "aus Snapshot geladen": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ctx := esTestDB(t, ticketEvents(), SnapshotEvery(1))
			tk := New[Ticket](db)
			_, err := tk.Append(ctx, TicketOpened{Title: "x"}, NoteAdded{Note: "1"})
			mussOk(t, err)
			if snapshot {
				mussOk(t, db.maybeSnapshot(ctx, modelVon[Ticket](db), ""))
			}
			geladen, err := Load[Ticket](ctx, db, tk.ID())
			mussOk(t, err)
			tauscheSpitze(t, db, tk.ID())
			erwarteUnveraendert(t, db, ctx, geladen, 1)
		})
	}
}

// tauscheSpitze stellt nach, dass unter derselben Nummer ein anderes Ereignis liegt.
func tauscheSpitze(t *testing.T, db *DB, id ID) {
	t.Helper()
	_, err := db.q().ExecContext(context.Background(), `UPDATE ticket_events SET event_id = ?
		WHERE aggregate_id = ? AND aggregate_seq = (SELECT MAX(e.aggregate_seq) FROM ticket_events e WHERE e.aggregate_id = ?)`,
		NewID().String(), id.String(), id.String())
	mussOk(t, err)
}

// Zwischen Prüfung und Schreiben wird die Region noch einmal gesperrt geprüft.
func TestAppendPrueftDasLogUnterDerSperre(t *testing.T) {
	t.Parallel()
	for name, inTx := range map[string]bool{"gemeinsam": false, "in einer Tx": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ctx := bulkDB(t)
			tk := New[Ticket](db)
			_, err := tk.Append(ctx, TicketOpened{Title: "x"})
			mussOk(t, err)
			appendIt := func() error { return appendNotiz(ctx, tk) }
			if inTx {
				appendIt = func() error {
					return db.Tx(ctx, func(tx Tx) error {
						in, err := Load[Ticket](ctx, tx, tk.ID())
						if err != nil {
							return err
						}
						return appendNotiz(ctx, in)
					})
				}
			}
			err = unterRegionssperre(t, db, ctx, modelVon[Ticket](db), appendIt,
				func() { tauscheSpitze(t, db, tk.ID()) })
			wantErr(t, "Append", err, ErrVersionConflict)
		})
	}
}

// unterRegionssperre lässt run an der Sperre der Region warten, führt dabei
// vorher aus und gibt die Sperre dann frei.
func unterRegionssperre(t *testing.T, db *DB, ctx context.Context, m *model, run func() error, vorher func()) error {
	t.Helper()
	if !db.dial.serializesAppends() {
		t.Skip("braucht Advisory-Sperren")
	}
	done := make(chan error, 1)
	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		if err := db.dial.lockGeoSeq(ctx, tx.q(), esEventsTable(m), "local"); err != nil {
			return err
		}
		go func() { done <- run() }()
		wartetAufSperre(db, nil)
		vorher()
		return nil
	}))
	err := <-done
	if errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	return err
}
