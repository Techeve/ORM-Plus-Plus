package orm

import (
	"bytes"
	"context"
	"errors"
	"log"
	"log/slog"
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
		"Zeile doppelt":             {akteSatz(ImportAkte{ID: agg}), akteSatz(ImportAkte{ID: agg})},
		"Zeile ohne ID":             {satz{"type": "row", "model": "ImportAkte", "data": satz{}}},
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

// Verweise importierter Zeilen gelten nur innerhalb des Tenants.
func TestImportPrueftVerweise(t *testing.T) {
	t.Parallel()
	db := pruefDB(t, newTestStore(t))
	_, anderer := pruefTenant(t, db)
	tresor := &Vault{Name: "fremd", APIKey: "k"}
	mussOk(t, Repo[Vault](db).Insert(anderer, tresor))
	import_akte := &ImportAkte{}
	mussOk(t, Repo[ImportAkte](db).Insert(anderer, import_akte))
	tk := New[Ticket](db)
	_, err := tk.Append(anderer, TicketOpened{Title: "fremd"})
	mussOk(t, err)
	vorgang := tk.ID()

	faelle := map[string]ImportAkte{
		"CRUD-Ziel":     {ID: NewID(), Tresor: &tresor.ID},
		"ES-Ziel":       {ID: NewID(), Vorgang: &vorgang},
		"Selbstverweis": {ID: NewID(), Eltern: &import_akte.ID},
	}
	for name, zeile := range faelle {
		ziel, _ := pruefTenant(t, db)
		err := importiere(db, ziel, sicherung(t, db, akteSatz(zeile)))
		if !errors.Is(err, ErrInvalidReference) {
			t.Errorf("%s: %v, erwartet ErrInvalidReference", name, err)
		}
		if n := zaehle(t, db, "import_akte", ziel); n != 0 && name != "Selbstverweis" {
			t.Errorf("%s: %d Zeilen mit fremdem Verweis geschrieben", name, n)
		}
		var gesetzt int
		mussOk(t, db.q().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM import_akte
			WHERE tenant_id = ? AND (tresor IS NOT NULL OR vorgang IS NOT NULL OR eltern IS NOT NULL)`,
			ziel.String()).Scan(&gesetzt))
		if gesetzt != 0 {
			t.Errorf("%s: fremder Verweis steht in der Datenbank", name)
		}
	}
}

// Verweise im eigenen Bestand kommen an, auch über Stapelgrenzen und vorwärts.
func TestImportEigeneVerweise(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	tresor := &Vault{Name: "da", APIKey: "k"}
	mussOk(t, Repo[Vault](db).Insert(ctx, tresor))
	tk := New[Ticket](db)
	_, err := tk.Append(ctx, TicketOpened{Title: "da"})
	mussOk(t, err)
	vorgang := tk.ID()
	akten := make([]*ImportAkte, importBatch+10)
	for i := range akten {
		akten[i] = &ImportAkte{Tresor: &tresor.ID, Vorgang: &vorgang}
	}
	mussOk(t, Repo[ImportAkte](db).InsertMany(ctx, akten))
	akten[0].Eltern = &akten[len(akten)-1].ID
	mussOk(t, Repo[ImportAkte](db).Update(ctx, akten[0]))

	var strom bytes.Buffer
	mussOk(t, db.Tenants().Export(bg, tenant, &strom))
	mussOk(t, db.Tenants().Archive(bg, tenant))
	mussOk(t, importiere(db, tenant, strom.Bytes()))
	erste, err := Repo[ImportAkte](db).Get(ctx, akten[0].ID)
	mussOk(t, err)
	if erste.Eltern == nil || *erste.Eltern != akten[len(akten)-1].ID || zaehle(t, db, "import_akte", tenant) != len(akten) {
		t.Fatalf("Akten nach Import: %+v", erste)
	}
}

// Selbstverweise setzt der Import nur in Zeilen des eigenen Tenants und seiner Region.
func TestImportSelbstverweisNurImEigenenTenant(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t), Region("eu"), Region("na"))
	_, besitzer := pruefTenant(t, db)
	eu := WithGeo(besitzer, "eu")
	import_akte := &ImportAkte{}
	mussOk(t, Repo[ImportAkte](db).Insert(eu, import_akte))

	ziel, _ := pruefTenant(t, db)
	neu := NewID()
	strom := sicherung(t, db, akteSatz(ImportAkte{ID: import_akte.ID, Eltern: &neu}), akteSatz(ImportAkte{ID: neu}))
	// Ohne Partitionen ist der Schlüssel global, dann scheitert schon das Einfügen.
	_ = db.Tenants().Import(WithGeo(bg, "na"), ziel, bytes.NewReader(strom))

	var gesetzt int
	mussOk(t, db.q().QueryRowContext(bg, `SELECT COUNT(*) FROM import_akte WHERE id = ? AND geo = 'eu' AND eltern IS NOT NULL`,
		import_akte.ID.String()).Scan(&gesetzt))
	if gesetzt != 0 {
		t.Fatal("der Import hat die Zeile eines anderen Tenants geändert")
	}
}

// protokoll fängt die Meldungen ab. Der Logger ist global: nur ohne t.Parallel.
func protokoll(t *testing.T) *bytes.Buffer {
	var buf bytes.Buffer
	vorher, ziel, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(vorher); log.SetOutput(ziel); log.SetFlags(flags) })
	return &buf
}

// Ein Ziel, das es nirgends gibt und auf das kein Fremdschlüssel zeigt, ist ein
// verwaister Verweis aus dem Bestand: die Sicherung bleibt einspielbar.
func TestImportVerwaisteVerweise(t *testing.T) {
	meldungen := protokoll(t)
	bg := context.Background()
	db := pruefDB(t, newTestStore(t), Region("eu"), Region("na"))
	importiereEU := func(tenant ID, saetze ...satz) error {
		return db.Tenants().Import(WithGeo(bg, "eu"), tenant, bytes.NewReader(sicherung(t, db, saetze...)))
	}
	fehlt := NewID()

	ziel, _ := pruefTenant(t, db)
	mussOk(t, importiereEU(ziel, akteSatz(ImportAkte{ID: NewID(), Vorgang: &fehlt}), akteSatz(ImportAkte{ID: NewID(), Vorgang: &fehlt})))
	if n := zaehle(t, db, "import_akte", ziel); n != 2 || !strings.Contains(meldungen.String(), "ImportAkte.Vorgang:2") {
		t.Fatalf("ES-Ziel: %d Akten, Meldung %q", n, meldungen)
	}

	// Auch die Prüfung vor dem Leeren lässt ihn durch.
	mussOk(t, db.Tenants().Archive(bg, ziel))
	mussOk(t, importiereEU(ziel, akteSatz(ImportAkte{ID: NewID(), Vorgang: &fehlt})))
	if n := zaehle(t, db, "import_akte", ziel); n != 1 {
		t.Fatalf("gefüllter Tenant: %d Akten", n)
	}

	// Auf CRUD-Ziele liegt ein Fremdschlüssel, außer sie sind partitioniert.
	partitioniert := db.partModel(db.reg.byName["Vault"])
	for feld, zeile := range map[string]ImportAkte{
		"ImportAkte.Tresor": {ID: NewID(), Tresor: &fehlt},
		"ImportAkte.Eltern": {ID: NewID(), Eltern: &fehlt},
	} {
		ziel, ctx := pruefTenant(t, db)
		mussOk(t, Repo[ImportAkte](db).Insert(WithGeo(ctx, "eu"), &ImportAkte{}))
		mussOk(t, db.Tenants().Archive(bg, ziel))
		meldungen.Reset()
		err := importiereEU(ziel, akteSatz(zeile))
		gemeldet := strings.Contains(meldungen.String(), feld+":1")
		if partitioniert && (err != nil || !gemeldet) {
			t.Errorf("%s: %v, Meldung %q", feld, err, meldungen)
		}
		if !partitioniert && (!errors.Is(err, ErrInvalidReference) || gemeldet) {
			t.Errorf("%s: %v, erwartet ErrInvalidReference", feld, err)
		}
	}
}

// Was einem anderen Tenant gehört, ist nicht verwaist, auch ohne Fremdschlüssel.
func TestImportVerweisInAndereRegion(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t), Region("eu"), Region("na"))
	_, anderer := pruefTenant(t, db)
	na := WithGeo(anderer, "na")
	tresor := &Vault{Name: "fremd", APIKey: "k"}
	mussOk(t, Repo[Vault](db).Insert(na, tresor))
	import_akte := &ImportAkte{}
	mussOk(t, Repo[ImportAkte](db).Insert(na, import_akte))
	tk := New[Ticket](db)
	_, err := tk.Append(na, TicketOpened{Title: "fremd"})
	mussOk(t, err)
	vorgang := tk.ID()

	for name, zeile := range map[string]ImportAkte{
		"CRUD-Ziel":     {ID: NewID(), Tresor: &tresor.ID},
		"ES-Ziel":       {ID: NewID(), Vorgang: &vorgang},
		"Selbstverweis": {ID: NewID(), Eltern: &import_akte.ID},
	} {
		ziel, _ := pruefTenant(t, db)
		err := db.Tenants().Import(WithGeo(bg, "eu"), ziel, bytes.NewReader(sicherung(t, db, akteSatz(zeile))))
		if !errors.Is(err, ErrInvalidReference) {
			t.Errorf("%s: %v, erwartet ErrInvalidReference", name, err)
		}
	}
}
