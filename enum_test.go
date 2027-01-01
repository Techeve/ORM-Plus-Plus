package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type Fahne struct {
	ID    ID      `orm:"pk"`
	Farbe string  `orm:"enum=rot|gruen"`
	Zweit *string `orm:"enum=rot|gruen"`
	Frei  string  `orm:"enum=|matt"`
}

func TestLeererEnumWertIstEinUnzulaessigerWert(t *testing.T) {
	t.Parallel()
	db := mussAnlage(t, newTestStore(t), 1, func(db *DB) { Register[Fahne](db, CRUD()) })
	ctx := einMandant(context.Background())
	repo := Repo[Fahne](db)
	leer := ""

	err := repo.Insert(ctx, &Fahne{})
	if !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "default") {
		t.Fatalf("Insert leer: %v, erwartet ErrInvalidValue mit Hinweis", err)
	}
	if err := repo.Insert(ctx, &Fahne{Farbe: "rot", Zweit: &leer}); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Insert Zeiger auf leer: %v, erwartet ErrInvalidValue", err)
	}
	f := &Fahne{Farbe: "rot"}
	if err := repo.Insert(ctx, f); err != nil {
		t.Fatalf("Insert mit nil und erlaubtem Leerwert: %v", err)
	}
	f.Farbe = ""
	if err := repo.Update(ctx, f); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Update leer: %v, erwartet ErrInvalidValue", err)
	}
	if _, err := repo.Query(ctx).UpdateSet(Set("Farbe", "")); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("UpdateSet leer: %v, erwartet ErrInvalidValue", err)
	}
}

type Wimpel struct {
	Aggregate

	Farbe string `orm:"enum=rot|gruen"`
}

type WimpelGehisst struct{ Name string }

func (w *Wimpel) Apply(Event) error { return nil }

func TestReadModelNimmtLeerenEnumWertWeiter(t *testing.T) {
	t.Parallel()
	db := mussAnlage(t, newTestStore(t), 1, func(db *DB) {
		Register[Wimpel](db, EventSourced(), Events(E[WimpelGehisst]("wimpel.gehisst")))
	})
	if _, err := New[Wimpel](db).Append(einMandant(context.Background()), WimpelGehisst{Name: "a"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
}

// Kiste in zwei Ausgaben: die zweite bekommt ein enum-Feld dazu.
func kisteOhneFarbe(db *DB) {
	type Kiste struct {
		ID ID `orm:"pk"`
	}
	Register[Kiste](db, CRUD())
}

func kisteMitFarbe(db *DB) {
	type Kiste struct {
		ID    ID     `orm:"pk"`
		Farbe string `orm:"enum=rot|gruen"`
	}
	Register[Kiste](db, CRUD())
}

func kisteMitVorgabe(db *DB) {
	type Kiste struct {
		ID    ID     `orm:"pk"`
		Farbe string `orm:"enum=rot|gruen,default=rot"`
	}
	Register[Kiste](db, CRUD())
}

func TestNeueEnumSpalteOhneVorgabeWirdVorDerAenderungGemeldet(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussAnlage(t, store, 1, kisteOhneFarbe)
	if _, err := alt.q().ExecContext(context.Background(),
		`INSERT INTO kiste (id, tenant_id) VALUES (?, ?)`, NewID().String(), SingleTenant.String()); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	_, err := anlage(t, store, 2, kisteMitFarbe)
	if err == nil || !strings.Contains(err.Error(), "default") {
		t.Fatalf("Migrate: %v, erwartet Hinweis auf default", err)
	}
	st, err := alt.readSchemaState(context.Background())
	if err != nil || st.current != 1 || st.target != 0 || st.phase != phaseIdle {
		t.Fatalf("Stand nach Ablehnung: %+v, %v", st, err)
	}
	mussAnlage(t, store, 1, kisteOhneFarbe)
	mussAnlage(t, store, 2, kisteMitVorgabe)
}

func TestNeueEnumSpalteAufLeererTabelleGeht(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	mussAnlage(t, store, 1, kisteOhneFarbe)
	mussAnlage(t, store, 2, kisteMitFarbe)
}
