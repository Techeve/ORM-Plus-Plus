package orm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strconv"
	"testing"
)

// PrKunde trägt jede Regel, an der das Einfügen scheitern kann.
type PrKunde struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"unique"`
	Art  string `orm:"enum=a|b"`
	Mail string `orm:"encrypted,lookup,unique"`
}

// PrZaehler faltet Ablesungen; Apply lehnt Unlesbares ab oder bricht ab.
type PrZaehler struct {
	Aggregate
	Name  string `orm:"unique"`
	Stand int64
	Kunde *ID `orm:"ref=PrKunde"`
}

type PrAngelegt struct {
	Name  string
	Kunde *ID
}

type PrGelesen struct{ Text string }

func (z *PrZaehler) Apply(e Event) error {
	switch ev := e.Payload.(type) {
	case PrAngelegt:
		z.Name, z.Kunde = ev.Name, ev.Kunde
	case PrGelesen:
		if ev.Text == "abbruch" {
			panic("unlesbare Ablesung")
		}
		stand, err := strconv.ParseInt(ev.Text, 10, 64)
		z.Stand = stand
		return err
	}
	return nil
}

func prDB(t *testing.T, regions ...RegionDecl) *DB {
	t.Helper()
	db, err := Open(newTestStore(t)(), Encryption(StaticKey(testKey(9))))
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[PrKunde](db, CRUD())
	Register[PrZaehler](db, EventSourced(), Events(E[PrAngelegt]("angelegt"), E[PrGelesen]("gelesen")))
	if len(regions) > 0 {
		Topology(db, regions...)
	}
	mussOk(t, db.Migrate(context.Background()))
	return db
}

func prZeile(k PrKunde) satz { return satz{"type": "row", "model": "PrKunde", "data": k} }

func prEreignis(db *DB, agg ID, seq int, typ string, data any) satz {
	full := db.reg.byName["PrZaehler"].es.fullType(typ, 1)
	return satz{"type": "event", "model": "PrZaehler", "data": satz{"id": NewID().String(), "type": full,
		"subject": agg.String(), "time": "2026-01-01T00:00:00Z", "data": data, "aggregateseq": seq}}
}

func prNeu(db *DB, agg ID, name string) satz {
	return prEreignis(db, agg, 1, "angelegt", PrAngelegt{Name: name})
}

// Woran das Einspielen scheitern kann, fällt auf, bevor etwas gelöscht wird.
func TestImportPrueftAllesVorDemLeeren(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := prDB(t)
	_, anderer := pruefTenant(t, db)
	fremd := &PrKunde{Name: "fremd", Art: "a"}
	mussOk(t, Repo[PrKunde](db).Insert(anderer, fremd))
	tenant, ctx := pruefTenant(t, db)
	mussOk(t, Repo[PrKunde](db).Insert(ctx, &PrKunde{Name: "behalten", Art: "a"}))
	mussOk(t, db.Tenants().Archive(bg, tenant))

	kunde := func(name, art, mail string) satz {
		return prZeile(PrKunde{ID: NewID(), Name: name, Art: art, Mail: mail})
	}
	eins, zwei := NewID(), NewID()
	faelle := map[string]struct {
		saetze []satz
		soll   error
	}{
		"doppelter Name":     {[]satz{kunde("x", "a", ""), kunde("x", "a", "")}, ErrUniqueConflict},
		"doppelter Suchwert": {[]satz{kunde("x", "a", "a@b"), kunde("y", "a", " A@B")}, ErrUniqueConflict},
		"enum":               {[]satz{kunde("x", "c", "")}, ErrInvalidValue},
		"NUL im Text":        {[]satz{kunde("x\x00", "a", "")}, ErrInvalidValue},
		"Apply lehnt ab": {[]satz{prNeu(db, eins, "z"), prEreignis(db, eins, 2, "gelesen", PrGelesen{"abc"})},
			ErrInvalidExport},
		"Apply bricht ab": {[]satz{prNeu(db, eins, "z"), prEreignis(db, eins, 2, "gelesen", PrGelesen{"abbruch"})},
			ErrInvalidExport},
		"Stand nicht speicherbar": {[]satz{prNeu(db, eins, "z\x00")}, ErrInvalidValue},
		"Stand doppelt":           {[]satz{prNeu(db, eins, "z"), prNeu(db, zwei, "z")}, ErrUniqueConflict},
		"Ereignisse verschränkt": {[]satz{prNeu(db, eins, "y"), prNeu(db, zwei, "z"),
			prEreignis(db, eins, 2, "gelesen", PrGelesen{"1"})}, ErrInvalidExport},
		"Aggregat verweist auf fremde Zeile": {[]satz{prEreignis(db, eins, 1, "angelegt",
			PrAngelegt{Name: "z", Kunde: &fremd.ID})}, ErrInvalidReference},
	}
	if db.dial.keepsAnyText() { // dort kann solcher Text im Bestand stehen und muss zurück
		delete(faelle, "NUL im Text")
		delete(faelle, "Stand nicht speicherbar")
	}
	for name, f := range faelle {
		strom := sicherung(t, db, f.saetze...)
		for art, r := range map[string]io.Reader{
			"spulbar":    bytes.NewReader(strom),
			"nur lesbar": io.MultiReader(bytes.NewReader(strom)),
		} {
			if err := db.Tenants().Import(bg, tenant, r); !errors.Is(err, f.soll) {
				t.Errorf("%s (%s): %v, erwartet %v", name, art, err, f.soll)
			}
			info, err := db.Tenants().Get(bg, tenant)
			mussOk(t, err)
			if n := zaehle(t, db, "pr_kunde", tenant); n != 1 || info.Status != "archived" {
				t.Fatalf("%s (%s): %d Zeilen, Status %q", name, art, n, info.Status)
			}
		}
	}
}

type PrGlied struct {
	ID  ID `orm:"pk"`
	Vor ID `orm:"ref=PrGlied"`
}

// Ein Pflichtverweis auf eine Zeile, die im Strom erst später steht, wird eingespielt.
func TestImportPflichtverweisAufSpaetereZeile(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[PrGlied](db, CRUD()) })
	tenant, ctx := pruefTenant(t, db)
	erstes, zweites := NewID(), NewID()
	zeile := func(id, vor ID) satz {
		return satz{"type": "row", "model": "PrGlied", "data": PrGlied{ID: id, Vor: vor}}
	}

	mussOk(t, importiere(db, tenant, sicherung(t, db, zeile(erstes, zweites), zeile(zweites, zweites))))
	got, err := Repo[PrGlied](db).Get(ctx, erstes)
	mussOk(t, err)
	if got.Vor != zweites {
		t.Fatalf("Verweis %s, erwartet %s", got.Vor, zweites)
	}
}

// Snapshots der Datei werden nicht übernommen: Der Stand entsteht aus den Ereignissen.
func TestImportStandNurAusEreignissen(t *testing.T) {
	t.Parallel()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	agg := NewID()

	mussOk(t, importiere(db, tenant, sicherung(t, db, eroeffnet(db, agg), standSatz(agg, 1, satz{"Title": "anders"}))))
	got, err := Load[Ticket](ctx, db, agg)
	mussOk(t, err)
	if got.Title != "x" || zaehle(t, db, "ticket_snapshots", tenant) != 0 {
		t.Fatalf("Titel %q", got.Title)
	}
	zeile, err := Query[Ticket](db, ctx).First()
	mussOk(t, err)
	if zeile.Title != "x" {
		t.Fatalf("Read-Model %q", zeile.Title)
	}
}

// Ereignis-IDs sind gesetzt und gehören keinem anderen Tenant, auch nicht im Archiv.
func TestImportPrueftEreignisIDs(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	besitzer, _ := pruefTenant(t, db)
	alt := eroeffnet(db, NewID())
	mussOk(t, importiere(db, besitzer, sicherung(t, db, alt)))
	mitID := func(id any) satz {
		s := eroeffnet(db, NewID())
		s["data"].(satz)["id"] = id
		return s
	}
	pruefen := func(name string, s satz, soll error) {
		t.Helper()
		ziel, _ := pruefTenant(t, db)
		if err := importiere(db, ziel, sicherung(t, db, s)); !errors.Is(err, soll) {
			t.Errorf("%s: %v, erwartet %v", name, err, soll)
		}
		unveraendert(t, db, ziel)
	}
	vergeben := alt["data"].(satz)["id"]
	pruefen("Null-ID", mitID(ID{}.String()), ErrInvalidExport)
	pruefen("im Log", mitID(vergeben), ErrUniqueConflict)

	_, err := db.q().ExecContext(bg, `INSERT INTO ticket_events_archive SELECT * FROM ticket_events`)
	mussOk(t, err)
	_, err = db.q().ExecContext(bg, `DELETE FROM ticket_events`)
	mussOk(t, err)
	pruefen("im Archiv", mitID(vergeben), ErrUniqueConflict)
}

// Eine Zeilen-ID gehört über alle Regionen nur einem Tenant.
func TestImportZeilenIDAusAndererRegion(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := prDB(t, Region("eu"), Region("na"))
	_, besitzer := pruefTenant(t, db)
	fremd := &PrKunde{Name: "fremd", Art: "a"}
	mussOk(t, Repo[PrKunde](db).Insert(WithGeo(besitzer, "eu"), fremd))

	tenant, _ := pruefTenant(t, db)
	strom := sicherung(t, db, prZeile(PrKunde{ID: fremd.ID, Name: "x", Art: "a"}))
	err := db.Tenants().Import(WithGeo(bg, "na"), tenant, bytes.NewReader(strom))
	if !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("Import: %v, erwartet ErrUniqueConflict", err)
	}
	if n := zaehle(t, db, "pr_kunde", tenant); n != 0 {
		t.Fatalf("%d Zeilen", n)
	}
}
