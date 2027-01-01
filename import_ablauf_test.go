package orm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// Purge und Ersetzen kommen mit Verweisen eines Models auf sich selbst zurecht.
func TestLeerenMitSelbstverweisen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	// Die Eltern stehen vor den Kindern: SQLite löscht sie in dieser Folge.
	eltern := &ImportAkte{ID: NewID()}
	kind := &ImportAkte{ID: NewID(), Eltern: &eltern.ID}
	mussOk(t, Repo[ImportAkte](db).InsertMany(ctx, []*ImportAkte{eltern, kind}))

	var strom bytes.Buffer
	mussOk(t, db.Tenants().Export(bg, tenant, &strom))
	mussOk(t, db.Tenants().Archive(bg, tenant))
	mussOk(t, db.Tenants().Import(bg, tenant, strings.NewReader(strom.String())))
	if n := zaehle(t, db, "import_akte", tenant); n != 2 {
		t.Fatalf("%d Akten nach Import", n)
	}
	mussOk(t, db.Tenants().Archive(bg, tenant))
	mussOk(t, db.Tenants().Purge(bg, tenant))
	if n := zaehle(t, db, "import_akte", tenant); n != 0 {
		t.Fatalf("%d Akten nach Purge", n)
	}
}

// haltenderLeser hält den Import beim Einspielen an, also beim ersten Lesen nach dem
// Zurückspulen, bis weiter geschlossen ist.
type haltenderLeser struct {
	*bytes.Reader
	zurueck       bool
	liest, weiter chan struct{}
	once          sync.Once
}

func haltend(strom []byte) *haltenderLeser {
	return &haltenderLeser{Reader: bytes.NewReader(strom), liest: make(chan struct{}), weiter: make(chan struct{})}
}

func (a *haltenderLeser) Read(p []byte) (int, error) {
	if a.zurueck {
		a.once.Do(func() { close(a.liest); <-a.weiter })
	}
	return a.Reader.Read(p)
}

func (a *haltenderLeser) Seek(offset int64, whence int) (int64, error) {
	a.zurueck = a.zurueck || whence == io.SeekStart
	return a.Reader.Seek(offset, whence)
}

// importiereAngehalten startet einen Import und kehrt zurück, sobald er einspielt.
func importiereAngehalten(t *testing.T, db *DB, tenant ID, strom []byte) (r *haltenderLeser, ende chan error) {
	t.Helper()
	r, ende = haltend(strom), make(chan error, 1)
	go func() { ende <- db.Tenants().Import(context.Background(), tenant, r) }()
	select {
	case <-r.liest:
	case err := <-ende:
		t.Fatalf("Import endete vor dem Lesen: %v", err)
	}
	return r, ende
}

// Während ein Import läuft, bekommt ein zweiter einen Fehler, auch auf anderen Instanzen.
func TestImportNurEinerJeTenant(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	a, b := pruefDB(t, store), pruefDB(t, store)
	a.Tenants().maxAge, b.Tenants().maxAge = 100*time.Millisecond, 100*time.Millisecond
	tenant, _ := pruefTenant(t, a)
	strom := sicherung(t, a, eroeffnet(a, NewID()))

	r, ende := importiereAngehalten(t, a, tenant, strom)
	for name, db := range map[string]*DB{"dieselbe Instanz": a, "andere Instanz": b} {
		if err := importiere(db, tenant, strom); !errors.Is(err, ErrTenantBusy) {
			t.Errorf("%s: %v, erwartet ErrTenantBusy", name, err)
		}
	}
	if err := b.Tenants().Purge(context.Background(), tenant); !errors.Is(err, ErrTenantBusy) {
		t.Errorf("Purge: %v, erwartet ErrTenantBusy", err)
	}
	close(r.weiter)
	mussOk(t, <-ende)
}

// Die Belegung einer verschwundenen Instanz läuft ab, der Import ist wiederholbar.
func TestImportNachVerschwundenerInstanz(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	a, b := pruefDB(t, store), pruefDB(t, store)
	a.Tenants().maxAge = 50 * time.Millisecond
	tenant, _ := pruefTenant(t, a)
	strom := sicherung(t, a, eroeffnet(a, NewID()))
	name := "tenant-import:" + tenant.String()

	_, err := b.acquireLease(bg, name, time.Hour)
	mussOk(t, err)
	if err := importiere(a, tenant, strom); !errors.Is(err, ErrTenantBusy) {
		t.Fatalf("belegt: %v, erwartet ErrTenantBusy", err)
	}
	_, err = b.acquireLease(bg, name, -time.Second)
	mussOk(t, err)
	mussOk(t, importiere(a, tenant, strom))
}

// Ein Archive während des Imports bleibt bestehen.
func TestImportBehaeltArchive(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)

	r, ende := importiereAngehalten(t, db, tenant, sicherung(t, db, eroeffnet(db, NewID())))
	mussOk(t, db.Tenants().Archive(bg, tenant))
	close(r.weiter)
	mussOk(t, <-ende)

	info, err := db.Tenants().Get(bg, tenant)
	mussOk(t, err)
	if info.Status != "archived" {
		t.Fatalf("Status %q, erwartet archived", info.Status)
	}
	if err := Repo[ImportAkte](db).Insert(ctx, &ImportAkte{}); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("Schreiben nach Archive: %v", err)
	}
}

// Ein alter Cache einer anderen Instanz schreibt nicht in den laufenden Import.
func TestImportWartetAufAlteCaches(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	a, b := pruefDB(t, store), pruefDB(t, store)
	a.Tenants().maxAge = 200 * time.Millisecond
	b.Tenants().maxAge, b.Tenants().refreshAfter = 200*time.Millisecond, time.Hour
	tenant, ctx := pruefTenant(t, a)
	mussOk(t, b.Tenants().verify(bg, tenant))

	r, ende := importiereAngehalten(t, a, tenant, sicherung(t, a, eroeffnet(a, NewID())))
	err := Repo[ImportAkte](b).Insert(ctx, &ImportAkte{})
	close(r.weiter)
	mussOk(t, <-ende)
	if !errors.Is(err, ErrImportIncomplete) {
		t.Fatalf("Schreiben auf der zweiten Instanz: %v, erwartet ErrImportIncomplete", err)
	}
}

func ohneSchlusszeile(strom []byte) []byte {
	return strom[:bytes.LastIndex(strom, []byte("\n{"))+1]
}

// Ein fehlerhafter Strom löscht nichts, gleich wo der Fehler steht.
func TestImportPrueftVorDemLeeren(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	db.importBatch = 5
	_, anderer := pruefTenant(t, db)
	fremd := New[Ticket](db)
	_, err := fremd.Append(anderer, TicketOpened{Title: "fremd"})
	mussOk(t, err)
	fremdTresor := &Vault{Name: "fremd", APIKey: "k"}
	mussOk(t, Repo[Vault](db).Insert(anderer, fremdTresor))

	tenant, ctx := pruefTenant(t, db)
	mussOk(t, Repo[Vault](db).Insert(ctx, &Vault{Name: "behalten", APIKey: "k"}))
	mussOk(t, db.Tenants().Archive(bg, tenant))

	// Genug gute Sätze für mehrere Stapel vor dem Fehler.
	var gut []satz
	for range 4 * db.importBatch {
		gut = append(gut, eroeffnet(db, NewID()))
	}
	mit := func(s satz) []byte { return sicherung(t, db, append(gut[:len(gut):len(gut)], s)...) }
	ganz := sicherung(t, db, gut...)
	fehlt := NewID()
	faelle := map[string][]byte{
		"kein JSON":               []byte("kaputt"),
		"leer":                    nil,
		"abgeschnitten":           ganz[:len(ganz)-40],
		"ohne Schlusszeile":       ohneSchlusszeile(ganz),
		"unlesbarer letzter Satz": mit(ereignisSatz(db, NewID(), 7, "ticket.closed", satz{})),
		"fremde Aggregat-ID":      mit(eroeffnet(db, fremd.ID())),
		"fremde Zeilen-ID":        mit(satz{"type": "row", "model": "Vault", "data": fremdTresor}),
		"Verweis ins Leere":       mit(akteSatz(ImportAkte{ID: NewID(), Tresor: &fehlt})),
		"Selbstverweis ins Leere": mit(akteSatz(ImportAkte{ID: NewID(), Eltern: &fehlt})),
	}
	for name, strom := range faelle {
		for art, r := range map[string]io.Reader{
			"spulbar":    bytes.NewReader(strom),
			"nur lesbar": io.MultiReader(bytes.NewReader(strom)),
		} {
			if err := db.Tenants().Import(bg, tenant, r); err == nil {
				t.Errorf("%s (%s): Import ohne Fehler", name, art)
			}
			info, err := db.Tenants().Get(bg, tenant)
			mussOk(t, err)
			if n := zaehle(t, db, "vault", tenant); n != 1 || info.Status != "archived" {
				t.Fatalf("%s (%s): %d Zeilen, Status %q", name, art, n, info.Status)
			}
		}
	}
	mussOk(t, db.Tenants().Import(bg, tenant, io.MultiReader(bytes.NewReader(ganz))))
	if zaehle(t, db, "vault", tenant) != 0 || zaehle(t, db, "ticket", tenant) != len(gut) {
		t.Fatal("der gute Strom hat den Bestand nicht ersetzt")
	}
}

// Die Zwischendatei hält den Strom nur verschlüsselt und ist danach weg.
func TestZwischendateiNurVerschluesselt(t *testing.T) {
	t.Parallel()
	klartext := bytes.Repeat([]byte("sehr-geheim "), spoolBlock/4) // mehrere Blöcke
	s, err := newSpool()
	mussOk(t, err)
	_, err = io.Copy(s, bytes.NewReader(klartext))
	mussOk(t, err)
	zurueck, err := s.replay()
	mussOk(t, err)

	platte, err := os.ReadFile(s.file.Name())
	mussOk(t, err)
	info, err := os.Stat(s.file.Name())
	mussOk(t, err)
	if bytes.Contains(platte, []byte("geheim")) || info.Mode().Perm() != 0o600 {
		t.Fatalf("Zwischendatei lesbar: %v", info.Mode())
	}
	gelesen, err := io.ReadAll(zurueck)
	mussOk(t, err)
	if !bytes.Equal(gelesen, klartext) {
		t.Fatalf("%d statt %d Byte zurück", len(gelesen), len(klartext))
	}
	s.remove()
	if _, err := os.Stat(s.file.Name()); !os.IsNotExist(err) {
		t.Fatalf("Zwischendatei bleibt liegen: %v", err)
	}
}

// Die Hintergrundarbeit unterscheidet einen laufenden von einem abgebrochenen Import.
func TestImportStand(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	stand := func(name string, tenant ID, importing, running bool) {
		t.Helper()
		marks, err := db.importMarks(bg)
		mussOk(t, err)
		mark, ok := marks[tenant.String()]
		if ok != importing || mark.running != running {
			t.Errorf("%s: importing %v, running %v", name, ok, mark.running)
		}
	}

	ganz, _ := pruefTenant(t, db)
	stand("kein Import", ganz, false, false)
	r, ende := importiereAngehalten(t, db, ganz, sicherung(t, db, eroeffnet(db, NewID())))
	stand("laufend", ganz, true, true)
	close(r.weiter)
	mussOk(t, <-ende)
	stand("fertig", ganz, false, false)

	halb, _ := pruefTenant(t, db)
	var saetze []satz
	for range importBatch + 1 {
		saetze = append(saetze, eroeffnet(db, NewID()))
	}
	err := importiereHalb(db, halb, sicherung(t, db, saetze...))
	if !errors.Is(err, ErrImportIncomplete) {
		t.Fatalf("abgeschnittener Strom: %v", err)
	}
	stand("abgebrochen", halb, true, false)

	// Eine abgelaufene Belegung zählt nicht, die Instanz dahinter ist verschwunden.
	_, err = db.acquireLease(bg, importLeaseName(halb), -time.Second)
	mussOk(t, err)
	stand("abgelaufen", halb, true, false)
}
