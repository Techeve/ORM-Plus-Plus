package orm

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

type LangAkte struct {
	ID    ID     `orm:"pk"`
	Titel string `orm:"index"`
	Code  string `orm:"unique"`
	Kurz  string `orm:"prefix"`
	A     string
	B     string
	Frei  string
}

// Indexierter Text ist je Index zusammen auf 1500 Byte begrenzt, auf allen
// Backends: PostgreSQL fasst keine längeren Einträge.
func TestIndexierterTextHatEineGrenze(t *testing.T) {
	t.Parallel()
	db := syncDB(t, newTestStore(t), nil, func(db *DB) { Register[LangAkte](db, CRUD(), Index("A", "B")) })
	ctx := WithTenant(context.Background(), SingleTenant)
	repo := Repo[LangAkte](db)
	lang, halb := strings.Repeat("x", 1501), strings.Repeat("y", 800)
	basis := &LangAkte{Code: "basis", A: halb, Frei: strings.Repeat("f", 9000)}
	legeAn(t, db, ctx, basis)
	mussOk(t, repo.Insert(ctx, &LangAkte{Code: strings.Repeat("c", 1500), A: halb, B: halb[:700]}))

	for name, e := range map[string]LangAkte{
		"index": {Titel: lang}, "unique": {Code: lang}, "prefix": {Kurz: lang}, "zusammengesetzt": {A: halb, B: halb},
	} {
		neu, geaendert := e, e
		geaendert.ID = basis.ID
		for weg, err := range map[string]error{
			"Insert":     repo.Insert(ctx, &neu),
			"InsertMany": repo.InsertMany(ctx, []*LangAkte{&neu}),
			"Upsert":     repo.Upsert(ctx, &geaendert),
			"Update":     repo.Update(ctx, &geaendert),
		} {
			if !errors.Is(err, ErrInvalidValue) {
				t.Errorf("%s %s: %v, erwartet ErrInvalidValue", weg, name, err)
			}
		}
	}
	setze := func(a ...Assignment) error {
		_, err := repo.Query(ctx).Where(Eq("ID", basis.ID)).UpdateSet(a...)
		return err
	}
	for name, err := range map[string]error{
		"einzeln":                  setze(Set("Titel", lang)),
		"beide Teile":              setze(Set("A", halb), Set("B", halb)),
		"ein Teil neben dem alten": setze(Set("B", halb)),
	} {
		if !errors.Is(err, ErrInvalidValue) {
			t.Errorf("UpdateSet %s: %v, erwartet ErrInvalidValue", name, err)
		}
	}
	mussOk(t, setze(Set("B", halb[:700]), Set("Titel", "ok")))
}

// Schon gespeicherte längere Werte bleiben, solange sie sich nicht ändern.
func TestGespeicherterLangerTextBleibtAenderbar(t *testing.T) {
	t.Parallel()
	db := syncDB(t, newTestStore(t), nil, func(db *DB) { Register[LangAkte](db, CRUD(), Index("A", "B")) })
	ctx := WithTenant(context.Background(), SingleTenant)
	repo := Repo[LangAkte](db)
	e := &LangAkte{Code: "c"}
	legeAn(t, db, ctx, e)
	alt := strings.Repeat("t", 2000)
	mustExec(t, db, `UPDATE "lang_akte" SET "titel" = ?`, alt)

	e.Titel, e.Frei = alt, "neu"
	mussOk(t, repo.Update(ctx, e))
	e.Frei = "neuer"
	mussOk(t, repo.Upsert(ctx, e))
	_, err := repo.Query(ctx).UpdateSet(Set("Frei", "noch neuer"))
	mussOk(t, err)

	e.Titel = alt + "t"
	if err := repo.Update(ctx, e); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("geänderter Wert: %v, erwartet ErrInvalidValue", err)
	}
}

type LangTicket struct {
	Aggregate
	Title string `orm:"index"`
}

func (t *LangTicket) Apply(e Event) error {
	if ev, ok := e.Payload.(TicketOpened); ok {
		t.Title = ev.Title
	}
	return nil
}

func TestAppendBegrenztIndexiertenText(t *testing.T) {
	t.Parallel()
	db := syncDB(t, newTestStore(t), nil, func(db *DB) {
		Register[LangTicket](db, EventSourced(), Events(E[TicketOpened]("lang.opened")))
	})
	ctx := WithTenant(context.Background(), SingleTenant)
	tk := New[LangTicket](db)
	_, err := tk.Append(ctx, TicketOpened{Title: strings.Repeat("x", 1501)})
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Append: %v, erwartet ErrInvalidValue", err)
	}
	if _, err := tk.Append(ctx, TicketOpened{Title: "kurz"}); err != nil {
		t.Fatalf("danach: %v", err)
	}
	if _, err := tk.Append(ctx, TicketOpened{Title: strings.Repeat("x", 1501)}); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("zweites Append: %v, erwartet ErrInvalidValue", err)
	}
	got, err := Load[LangTicket](ctx, db, tk.ID())
	mussOk(t, err)
	if got.Title != "kurz" || got.Version() != 1 {
		t.Fatalf("Stand: %q, Version %d", got.Title, got.Version())
	}
}

// Was die Datenbank in keinen Index fasst, fällt beim Import auf, bevor etwas gelöscht ist.
func TestImportPrueftIndexlaengeVorDemLeeren(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := syncDB(t, newTestStore(t), nil, func(db *DB) { Register[LangAkte](db, CRUD(), Index("A", "B")) })
	tenant, ctx := pruefTenant(t, db)
	akte := &LangAkte{Code: "eins", Titel: "PLATZHALTER"}
	legeAn(t, db, ctx, akte)
	zufall := make([]byte, 4000) // lässt sich nicht verkürzen
	_, _ = rand.Read(zufall)
	strom := bytes.Replace(export(t, db, tenant), []byte("PLATZHALTER"), []byte(hex.EncodeToString(zufall)), 1)
	mussOk(t, db.Tenants().Archive(bg, tenant))

	err := db.Tenants().Import(bg, tenant, bytes.NewReader(strom))

	if db.dial.maxIndexEntry() > 0 && !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Import: %v, erwartet ErrInvalidValue", err)
	}
	if n, zaehlErr := queryStrings(bg, db.q(), `SELECT "id" FROM "lang_akte"`, nil); zaehlErr != nil || len(n) != 1 {
		t.Fatalf("Bestand nach dem Import (%v): %v %v", err, n, zaehlErr)
	}
}
