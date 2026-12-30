package orm

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

// Jeder Satz wird geprüft, bevor er geschrieben wird.
func TestImportLehntUnlesbareSaetzeAb(t *testing.T) {
	t.Parallel()
	db := pruefDB(t, newTestStore(t))
	agg := NewID()
	feld := func(s satz, name string, value any) satz {
		s["data"].(satz)[name] = value
		return s
	}
	ok := func() satz { return eroeffnet(db, agg) }
	notiz := func(seq int) satz { return ereignisSatz(db, agg, seq, "ticket.note_added", satz{"Note": "n"}) }
	doppelt := notiz(2)
	erstes := ok()
	feld(doppelt, "id", erstes["data"].(satz)["id"])
	crud := ok()
	crud["model"] = "Vault"
	crudStand := standSatz(agg, 1, satz{})
	crudStand["model"] = "Vault"

	faelle := map[string][]satz{
		"Aggregat-ID":               {feld(ok(), "subject", "x")},
		"Jahr nach UTC über 9999":   {feld(ok(), "time", "9999-12-31T23:00:00-02:00")},
		"Jahr nach UTC vor 0":       {feld(ok(), "time", "0000-01-01T00:00:00+02:00")},
		"Payload passt nicht":       {feld(ok(), "data", satz{"Title": 7})},
		"Payload ist eine Liste":    {ok(), feld(notiz(2), "data", []int{1})},
		"Ereignis für CRUD-Model":   {crud},
		"Snapshot für CRUD-Model":   {crudStand},
		"Ereignis-ID doppelt":       {erstes, doppelt},
		"Ereignisse ab 2":           {notiz(2)},
		"Lücke":                     {ok(), notiz(3)},
		"Sequenz doppelt":           {ok(), notiz(1)},
		"Snapshot ohne Ereignisse":  {standSatz(agg, 1, satz{"Title": "x"})},
		"Snapshot hinter dem Log":   {ok(), standSatz(agg, 2, satz{"Title": "x"})},
		"Snapshot-Zustand unlesbar": {ok(), standSatz(agg, 1, []int{1})},
		"Snapshot-ID ungültig":      {ok(), feld(standSatz(agg, 1, satz{}), "aggregate_id", "x")},
		"Snapshot-Zeit unlesbar":    {ok(), feld(standSatz(agg, 1, satz{}), "taken_at", "gestern")},
		"Snapshot doppelt":          {ok(), standSatz(agg, 1, satz{}), standSatz(agg, 1, satz{})},
		"Zeile doppelt":             {akteSatz(Akte{ID: agg}), akteSatz(Akte{ID: agg})},
		"Zeile ohne ID":             {satz{"type": "row", "model": "Akte", "data": satz{}}},
	}
	for name, saetze := range faelle {
		ziel, _ := pruefTenant(t, db)
		err := importiere(db, ziel, sicherung(t, db, saetze...))
		if !errors.Is(err, ErrInvalidExport) {
			t.Errorf("%s: %v, erwartet ErrInvalidExport", name, err)
		}
		unveraendert(t, db, ziel)
		agg = NewID()
	}
}

// BinTicket speichert seinen Snapshot binär.
type BinTicket struct {
	Aggregate
	Title string
}

func (b *BinTicket) Apply(e Event) error {
	if ev, ok := e.Payload.(TicketOpened); ok {
		b.Title = ev.Title
	}
	return nil
}

func (b *BinTicket) SnapshotMarshal() ([]byte, error) {
	return append([]byte{0xff, 0x00}, b.Title...), nil
}

func (b *BinTicket) SnapshotUnmarshal(state []byte) error {
	rest, ok := bytes.CutPrefix(state, []byte{0xff, 0x00})
	if !ok {
		return errors.New("kein BinTicket-Stand")
	}
	b.Title = string(rest)
	return nil
}

// Binäre Snapshots überstehen Export und Import, auch aus Strömen älterer Stände.
func TestImportBinaererSnapshot(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[BinTicket](db, EventSourced(), ticketEvents(), SnapshotEvery(1))
	mussOk(t, db.Migrate(bg))
	tenant, ctx := pruefTenant(t, db)
	tk := New[BinTicket](db)
	_, err = tk.Append(ctx, TicketOpened{Title: "binär"})
	mussOk(t, err)
	mussOk(t, db.maybeSnapshot(bg, db.reg.byName["BinTicket"], ""))

	var strom bytes.Buffer
	mussOk(t, db.Tenants().Export(bg, tenant, &strom))
	// Ältere Stände schrieben denselben Zustand als Base64-Text in "state".
	alt := strings.Replace(strom.String(), `"state_base64":`, `"state":`, 1)

	for name, s := range map[string]string{"neu": strom.String(), "alt": alt} {
		mussOk(t, db.Tenants().Archive(bg, tenant))
		if err := importiere(db, tenant, []byte(s)); err != nil {
			t.Fatalf("%s: Import: %v", name, err)
		}
		var state []byte
		mussOk(t, db.q().QueryRowContext(bg, `SELECT state FROM bin_ticket_snapshots WHERE aggregate_id = ?`,
			tk.ID().String()).Scan(&state))
		if !bytes.HasPrefix(state, []byte{0xff, 0x00}) {
			t.Fatalf("%s: Zustand %q", name, state)
		}
		geladen, err := Load[BinTicket](ctx, db, tk.ID())
		if err != nil || geladen.Title != "binär" {
			t.Fatalf("%s: Load: %v", name, err)
		}
	}
}

// Die Aggregat-ID eines anderen Tenants nimmt ein Import nicht an.
func TestImportAggregatEinesAnderenTenants(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	_, besitzer := pruefTenant(t, db)
	tk := New[Ticket](db)
	_, err := tk.Append(besitzer, TicketOpened{Title: "bleibt"})
	mussOk(t, err)

	pruefen := func(name string, saetze ...satz) {
		t.Helper()
		ziel, _ := pruefTenant(t, db)
		if err := importiere(db, ziel, sicherung(t, db, saetze...)); !errors.Is(err, ErrUniqueConflict) {
			t.Errorf("%s: %v, erwartet ErrUniqueConflict", name, err)
		}
		unveraendert(t, db, ziel)
	}
	spaeter := ereignisSatz(db, tk.ID(), 1, "ticket.opened", satz{"Title": "fremd"})
	pruefen("Hot-Log", spaeter)
	pruefen("Snapshot", spaeter, standSatz(tk.ID(), 1, satz{"Title": "fremd"}))

	// Nur noch im Archiv bzw. nur noch im Read-Model.
	_, err = db.q().ExecContext(bg, `INSERT INTO ticket_events_archive SELECT * FROM ticket_events`)
	mussOk(t, err)
	_, err = db.q().ExecContext(bg, `DELETE FROM ticket_events`)
	mussOk(t, err)
	pruefen("Archiv", spaeter)
	_, err = db.q().ExecContext(bg, `DELETE FROM ticket_events_archive`)
	mussOk(t, err)
	pruefen("Read-Model", spaeter)

	var titel string
	mussOk(t, db.q().QueryRowContext(bg, `SELECT title FROM ticket WHERE id = ?`, tk.ID().String()).Scan(&titel))
	if titel != "bleibt" {
		t.Errorf("Read-Model des Besitzers: %q", titel)
	}
}

// Auch die Region schützt nicht: das Aggregat gehört über alle Regionen nur einem Tenant.
func TestImportAggregatAusAndererRegion(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t), Region("eu"), Region("na"))
	_, besitzer := pruefTenant(t, db)
	tk := New[Ticket](db)
	_, err := tk.Append(WithGeo(besitzer, "eu"), TicketOpened{Title: "in eu"})
	mussOk(t, err)

	ziel, _ := pruefTenant(t, db)
	strom := sicherung(t, db, eroeffnet(db, tk.ID()))
	err = db.Tenants().Import(WithGeo(bg, "na"), ziel, bytes.NewReader(strom))
	if !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("Import: %v, erwartet ErrUniqueConflict", err)
	}
}

// Zwei gleichzeitige Importe mit derselben Aggregat-ID: nur einer gelingt.
func TestImportGleicheAggregatIDGleichzeitig(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t), Region("eu"), Region("na"))
	for range 5 {
		agg := NewID()
		errs := make(chan error, 2)
		for _, geo := range []string{"eu", "na"} {
			ziel, _ := pruefTenant(t, db)
			strom := sicherung(t, db, eroeffnet(db, agg))
			go func() { errs <- db.Tenants().Import(WithGeo(bg, geo), ziel, bytes.NewReader(strom)) }()
		}
		a, b := <-errs, <-errs
		if (a == nil) == (b == nil) {
			t.Fatalf("genau ein Import sollte gelingen: %v / %v", a, b)
		}
	}
}
