package orm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

// Gleiche Aggregat-IDs verschiedener Mandanten sind verschiedene Aggregate.
// Zeilen mit fremder ID entstehen hier direkt in den Tabellen.

// ticketBeiZweien legt ein Ticket des ersten Mandanten an und liefert einen
// zweiten, dessen Zeilen dieselbe Aggregat-ID tragen dürfen.
func ticketBeiZweien(t *testing.T, opts ...ModelOption) (*DB, context.Context, *Ticket, ID) {
	t.Helper()
	db, _ := esTestDB(t, append([]ModelOption{ticketEvents()}, opts...)...)
	ctx := WithTenant(context.Background(), neuerTenant(t, db, "A"))
	tk := New[Ticket](db)
	_, err := tk.Append(ctx, TicketOpened{Title: "eigen"})
	mussOk(t, err)
	return db, ctx, tk, neuerTenant(t, db, "B")
}

// fremdesEreignis schreibt ein Ereignis eines anderen Mandanten in den Log.
func fremdesEreignis(t *testing.T, db *DB, tenant ID, aggID ID, aggSeq int64) {
	t.Helper()
	m := modelVon[Ticket](db)
	typeID, ok := db.esTypes.idOf(m.es.fullType("ticket.opened", 1))
	if !ok {
		t.Fatal("Event-Typ fehlt")
	}
	last, err := db.lastGeoSeq(context.Background(), db.q(), m, "local")
	mussOk(t, err)
	_, err = db.q().ExecContext(context.Background(), `INSERT INTO ticket_events
		(aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, seq)
		VALUES (?, ?, 'local', ?, ?, ?, ?, ?, ?)`,
		aggID.String(), aggSeq, NewID().String(), nowUTC().Format(timeFormat), typeID,
		`{"Title":"fremd"}`, tenant.String(), last+1)
	mussOk(t, err)
}

// erwarteLuecke: Dem fremden Ereignis fehlt der Anfang, das wird gemeldet.
func erwarteLuecke(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "Ereignis 1 fehlt") {
		t.Fatalf("erwartet ein fehlendes Ereignis, war %v", err)
	}
}

func fremderSnapshot(t *testing.T, db *DB, tenant ID, aggID ID, aggSeq int64) {
	t.Helper()
	_, err := db.q().ExecContext(context.Background(), `INSERT INTO ticket_snapshots
		(aggregate_id, aggregate_seq, geo, taken_at, state, tenant_id) VALUES (?, ?, 'local', ?, ?, ?)`,
		aggID.String(), aggSeq, nowUTC().Format(timeFormat), []byte(`{}`), tenant.String())
	mussOk(t, err)
}

// werte liest eine Spalte der Zeilen eines Mandanten zu einem Aggregat.
func werte(t *testing.T, db *DB, table, column, idColumn string, id, tenant ID) []string {
	t.Helper()
	out, err := queryStrings(context.Background(), db.q(), `SELECT CAST("`+column+`" AS TEXT) FROM `+table+
		` WHERE `+idColumn+` = ? AND tenant_id = ? ORDER BY 1`, []any{id.String(), tenant.String()})
	mussOk(t, err)
	return out
}

func erwarteWerte(t *testing.T, was string, ist []string, erwartet ...string) {
	t.Helper()
	if !slices.Equal(ist, erwartet) {
		t.Errorf("%s: %v, erwartet %v", was, ist, erwartet)
	}
}

func tenantVon(ctx context.Context) ID {
	tenant, _ := tenantFrom(ctx)
	return tenant
}

func TestAppendUebergehtFremdeZeilenGleicherID(t *testing.T) {
	t.Parallel()
	db, ctx, tk, fremd := ticketBeiZweien(t)
	fremdesEreignis(t, db, fremd, tk.ID(), 1000000)

	_, err := tk.Append(ctx, NoteAdded{Note: "weiter"})
	mussOk(t, err)
	geladen, err := Load[Ticket](ctx, db, tk.ID())
	mussOk(t, err)
	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		in, err := Load[Ticket](ctx, tx, tk.ID())
		if err != nil {
			return err
		}
		_, err = in.Append(ctx, NoteAdded{Note: "in der Tx"})
		return err
	}))
	if geladen.Title != "eigen" || geladen.Version() != 2 {
		t.Fatalf("Stand %q v%d", geladen.Title, geladen.Version())
	}
}

func TestAppendUnterFremdemMandantenBleibtNichtGefunden(t *testing.T) {
	t.Parallel()
	db, ctx, tk, fremd := ticketBeiZweien(t)

	_, err := tk.Append(WithTenant(context.Background(), fremd), NoteAdded{Note: "fremd"})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Append unter fremdem Mandanten: %v", err)
	}
	erwarteWerte(t, "Events B", werte(t, db, "ticket_events", "aggregate_seq", "aggregate_id", tk.ID(), fremd))
	erwarteWerte(t, "Events A", werte(t, db, "ticket_events", "aggregate_seq", "aggregate_id", tk.ID(), tenantVon(ctx)), "1")
}

func TestProjektionHaeltZeileBeimEigenenMandanten(t *testing.T) {
	t.Parallel()
	db, _ := esTestDB(t)
	ctx := WithTenant(context.Background(), neuerTenant(t, db, "A"))
	fremd := neuerTenant(t, db, "B")
	tk := New[Ticket](db)
	// Das fremde Ereignis liegt in der Log-Reihenfolge vor den eigenen.
	fremdesEreignis(t, db, fremd, tk.ID(), 1000000)
	_, err := tk.Append(ctx, TicketOpened{Title: "eigen"})
	mussOk(t, err)
	veralte := func() {
		_, err := db.q().ExecContext(ctx, `UPDATE ticket SET title = 'alt', aggregate_seq = 0 WHERE id = ?`, tk.ID().String())
		mussOk(t, err)
	}
	titel := func(was string) {
		erwarteWerte(t, was, werte(t, db, "ticket", "title", "id", tk.ID(), tenantVon(ctx)), "eigen")
	}

	veralte()
	projiziere(t, db, "Ticket")
	titel("nach der Projektion")

	veralte()
	erwarteLuecke(t, db.reconcileProjection(context.Background(), modelVon[Ticket](db), ""))
	titel("nach der Nachprojektion")
}

func TestRebuildBehandeltJedenMandantenFuerSich(t *testing.T) {
	t.Parallel()
	db, ctx, tk, fremd := ticketBeiZweien(t, SnapshotEvery(1))
	mussOk(t, db.maybeSnapshot(context.Background(), modelVon[Ticket](db), ""))
	fremdesEreignis(t, db, fremd, tk.ID(), 1000000)

	erwarteLuecke(t, RebuildProjection[Ticket](context.Background(), db))
	erwarteWerte(t, "Titel A", werte(t, db, "ticket", "title", "id", tk.ID(), tenantVon(ctx)), "eigen")
	erwarteWerte(t, "Snapshots A", werte(t, db, "ticket_snapshots", "aggregate_seq", "aggregate_id", tk.ID(), tenantVon(ctx)), "1")
	erwarteWerte(t, "Snapshots B", werte(t, db, "ticket_snapshots", "aggregate_seq", "aggregate_id", tk.ID(), fremd))
}

// Fremde Snapshot-Stände bestimmen weder, wann ein Aggregat seinen Snapshot
// bekommt, noch was davon bleibt oder ins Archiv wandert.
func TestSnapshotsUndArchivBleibenBeimMandanten(t *testing.T) {
	t.Parallel()
	db, ctx, tk, fremd := ticketBeiZweien(t, SnapshotEvery(1))
	m := modelVon[Ticket](db)
	bg := context.Background()
	fremderSnapshot(t, db, fremd, tk.ID(), 1000000)
	fremderSnapshot(t, db, fremd, tk.ID(), 2000000)

	mussOk(t, db.maybeSnapshot(bg, m, ""))
	eigene := func(was string, erwartet ...string) {
		erwarteWerte(t, was, werte(t, db, "ticket_snapshots", "aggregate_seq", "aggregate_id", tk.ID(), tenantVon(ctx)), erwartet...)
	}
	eigene("erster Snapshot", "1")
	projiziere(t, db, "Ticket")
	mussOk(t, db.maybeArchive(bg, m, ""))
	erwarteWerte(t, "Hot-Log A", werte(t, db, "ticket_events", "aggregate_seq", "aggregate_id", tk.ID(), tenantVon(ctx)), "1")

	for range 2 {
		_, err := tk.Append(ctx, NoteAdded{Note: "x"})
		mussOk(t, err)
		mussOk(t, db.maybeSnapshot(bg, m, ""))
	}
	eigene("aufgeräumt", "2", "3")
	erwarteWerte(t, "Snapshots B", werte(t, db, "ticket_snapshots", "aggregate_seq", "aggregate_id", tk.ID(), fremd), "1000000", "2000000")
	projiziere(t, db, "Ticket")
	mussOk(t, db.maybeArchive(bg, m, ""))
	erwarteWerte(t, "Hot-Log A", werte(t, db, "ticket_events", "aggregate_seq", "aggregate_id", tk.ID(), tenantVon(ctx)), "3")
	erwarteWerte(t, "Archiv A", werte(t, db, "ticket_events_archive", "aggregate_seq", "aggregate_id", tk.ID(), tenantVon(ctx)), "1", "2")
}

// Liegt im Archiv schon eine fremde Zeile mit demselben Schlüssel, bleibt das
// eigene Ereignis im Hot-Log.
func TestArchivLoeschtNurWasEsKopiertHat(t *testing.T) {
	t.Parallel()
	db, ctx, tk, fremd := ticketBeiZweien(t, SnapshotEvery(1))
	m := modelVon[Ticket](db)
	bg := context.Background()
	mussOk(t, db.maybeSnapshot(bg, m, ""))
	_, err := tk.Append(ctx, NoteAdded{Note: "x"})
	mussOk(t, err)
	mussOk(t, db.maybeSnapshot(bg, m, ""))
	_, err = db.q().ExecContext(bg, `INSERT INTO ticket_events_archive
		(aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, seq)
		SELECT aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, ?, seq
		FROM ticket_events WHERE aggregate_seq = 1`, fremd.String())
	mussOk(t, err)

	projiziere(t, db, "Ticket")
	mussOk(t, db.maybeArchive(bg, m, ""))
	erwarteWerte(t, "Hot-Log A", werte(t, db, "ticket_events", "aggregate_seq", "aggregate_id", tk.ID(), tenantVon(ctx)), "1", "2")
}

// Ein Umzug nummeriert nur das Archiv des umziehenden Mandanten neu.
func TestUmzugLaesstFremdesArchivLiegen(t *testing.T) {
	t.Parallel()
	db := umzugsDB(t)
	a, b := neuerTenant(t, db, "A"), neuerTenant(t, db, "B")
	tk := ticketMitNotiz(t, db, inRegion(a, "eu-central"))
	bg := context.Background()
	_, err := db.q().ExecContext(bg, `INSERT INTO ticket_events_archive
		(aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, seq)
		SELECT aggregate_id, 1000000, geo, event_id, occurred_at, type_id, data, ?, seq
		FROM ticket_events WHERE aggregate_seq = 1`, b.String())
	mussOk(t, err)

	mussOk(t, db.MoveTenant(bg, a, "na"))
	erwarteWerte(t, "Archiv B", werte(t, db, "ticket_events_archive", "geo", "aggregate_id", tk.ID(), b), "eu-central")
}

// Auf partitionierten Tabellen räumt ein Umzug nur eigene ältere Stände ab.
func TestUmzugRaeumtKeineFremdenStaendeAb(t *testing.T) {
	t.Parallel()
	db, _ := geoTestDB(t, newTestStore(t), Region("ap"), Region("eu"), Region("na"))
	if !db.geoPartitioned() {
		t.Skip("braucht partitionierte Tabellen")
	}
	a, b := neuerTenant(t, db, "A"), neuerTenant(t, db, "B")
	tk := New[Ticket](db)
	_, err := tk.Append(inRegion(a, "eu"), TicketOpened{Title: "eigen"})
	mussOk(t, err)
	_, err = db.q().ExecContext(context.Background(), `INSERT INTO ticket
		(id, title, status, notes, tenant_id, geo, aggregate_seq) VALUES (?, 'fremd', 'open', '[]', ?, 'na', 1000000)`,
		tk.ID().String(), b.String())
	mussOk(t, err)

	mussOk(t, db.MoveTenant(context.Background(), a, "ap"))
	erwarteWerte(t, "Zeile A", werte(t, db, "ticket", "geo", "id", tk.ID(), a), "ap")
	erwarteWerte(t, "Zeile B", werte(t, db, "ticket", "geo", "id", tk.ID(), b), "na")
}
