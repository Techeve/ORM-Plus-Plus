package orm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
)

// wechselnderStrom liefert nach dem Zurückspulen einen anderen Inhalt: So
// scheitert erst das Schreiben, obwohl die Prüfung bestanden ist.
type wechselnderStrom struct {
	*bytes.Reader
	danach []byte
}

func (w *wechselnderStrom) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekStart {
		w.Reader = bytes.NewReader(w.danach)
	}
	return w.Reader.Seek(offset, whence)
}

// importiereHalb besteht die Prüfung und scheitert beim Einspielen ohne Schlusszeile.
func importiereHalb(db *DB, tenant ID, strom []byte) error {
	r := &wechselnderStrom{Reader: bytes.NewReader(strom), danach: ohneSchlusszeile(strom)}
	return db.Tenants().Import(context.Background(), tenant, r)
}

// Bricht das Schreiben ab, bleiben keine Ereignisse des halben Imports im Log.
func TestAbgebrochenerImportRaeumtEreignisseWeg(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	db.importBatch = 5
	tenant, ctx := pruefTenant(t, db)
	_, err := New[Ticket](db).Append(ctx, TicketOpened{Title: "alt"})
	mussOk(t, err)
	mussOk(t, db.Tenants().Archive(bg, tenant))

	var saetze []satz
	for range db.importBatch + 3 {
		saetze = append(saetze, eroeffnet(db, NewID()))
	}
	ganz := sicherung(t, db, saetze...)
	err = db.Tenants().Import(bg, tenant, &wechselnderStrom{Reader: bytes.NewReader(ganz), danach: ganz[:len(ganz)-40]})
	if err == nil {
		t.Fatal("Import ohne Fehler")
	}
	info, err := db.Tenants().Get(bg, tenant)
	mussOk(t, err)
	if info.Status != "importing" {
		t.Errorf("Status %q", info.Status)
	}
	for _, table := range []string{"ticket", "ticket_events", "ticket_snapshots"} {
		if n := zaehle(t, db, table, tenant); n != 0 {
			t.Errorf("%s: %d Zeilen nach dem Abbruch", table, n)
		}
	}
	mussOk(t, importiere(db, tenant, ganz))
}

// vorDemLesen führt vor dem ersten Lesen einmal tu aus.
type vorDemLesen struct {
	io.ReadSeeker
	tu func()
}

func (b *vorDemLesen) Read(p []byte) (int, error) {
	if b.tu != nil {
		b.tu()
		b.tu = nil
	}
	return b.ReadSeeker.Read(p)
}

// Ändert sich der Status während der Prüfung, löscht der Import nichts.
func TestImportPrueftStatusVorDerMarke(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	mussOk(t, Repo[Vault](db).Insert(ctx, &Vault{Name: "behalten", APIKey: "k"}))
	mussOk(t, db.Tenants().Archive(bg, tenant))

	// So wirkt ein Activate einer Instanz, der die Belegung abgelaufen erschien.
	aktivieren := func() { mussOk(t, setTenantStatus(bg, db.q(), tenant, "active")) }
	strom := &vorDemLesen{ReadSeeker: bytes.NewReader(sicherung(t, db)), tu: aktivieren}
	if err := db.Tenants().Import(bg, tenant, strom); !errors.Is(err, ErrTenantBusy) {
		t.Errorf("Import: %v, erwartet ErrTenantBusy", err)
	}
	info, err := db.Tenants().Get(bg, tenant)
	mussOk(t, err)
	if n := zaehle(t, db, "vault", tenant); n != 1 || info.Status != "active" {
		t.Fatalf("%d Zeilen, Status %q", n, info.Status)
	}
}

// Schreibt während der Prüfung noch jemand in den leeren Tenant, bleibt er aktiv
// und behält die Zeile.
func TestImportLaesstSpaeteZeileStehen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)

	schreiben := func() { mussOk(t, Repo[Vault](db).Insert(ctx, &Vault{Name: "spät", APIKey: "k"})) }
	strom := &vorDemLesen{ReadSeeker: bytes.NewReader(sicherung(t, db)), tu: schreiben}
	if err := db.Tenants().Import(bg, tenant, strom); !errors.Is(err, ErrTenantNotEmpty) {
		t.Errorf("Import: %v, erwartet ErrTenantNotEmpty", err)
	}
	info, err := db.Tenants().Get(bg, tenant)
	mussOk(t, err)
	if n := zaehle(t, db, "vault", tenant); n != 1 || info.Status != "active" {
		t.Fatalf("%d Zeilen, Status %q", n, info.Status)
	}
}

// Endet der Import vor dem Leeren, gehört eine inzwischen geschriebene Zeile zum aktiven
// Tenant; bliebe er auf importing, löschte sie der nächste Versuch.
func TestImportAbbruchVorDemLeerenLaesstFremdeZeile(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	j, err := db.Tenants().newImportJob(bg, tenant, nil)
	mussOk(t, err)
	j.previous = "active"
	mussOk(t, Repo[Vault](db).Insert(ctx, &Vault{Name: "spät", APIKey: "k"}))
	mussOk(t, j.mark(bg))
	j.abandon(bg)
	info, err := db.Tenants().Get(bg, tenant)
	mussOk(t, err)
	if n := zaehle(t, db, "vault", tenant); n != 1 || info.Status != "active" {
		t.Fatalf("%d Zeilen, Status %q", n, info.Status)
	}
}

// Zeilen, die erst in der alten Tabelle eines Umbaus stehen, sind Daten des Tenants.
func TestImportSiehtDatenInDerAltenTabelle(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, kundenGen1())
	neu := mussStarten(t, store, kundenGen2())
	ctx := nlMandant(t, neu, "a")
	mussEinfuegen(t, alt, ctx, &Customer{Name: "nur alt"})
	tenant, _ := tenantFrom(ctx)

	err := importiere(neu, tenant, sicherung(t, neu))
	if !errors.Is(err, ErrTenantNotEmpty) {
		t.Fatalf("Import: %v, erwartet ErrTenantNotEmpty", err)
	}
}
