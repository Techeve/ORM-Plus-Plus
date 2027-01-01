package orm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
)

// Zwillinge: beide Regeln hießen ux_zwilling_user_name.
type Zwilling struct {
	ID       ID     `orm:"pk"`
	UserName string `orm:"unique"`
	User     string
	Name     string
}

func registerZwilling(db *DB) {
	Register[Zwilling](db, CRUD(), Unique("User", "Name"))
}

// indexUeber nennt den eindeutigen Index auf genau diesen Spalten, "" wenn er fehlt.
func indexUeber(t *testing.T, db *DB, table string, cols ...string) string {
	t.Helper()
	have, err := db.dial.indexes(db.q())
	if err != nil {
		t.Fatalf("Indizes lesen: %v", err)
	}
	for name, st := range have {
		if sameName(st.table, table) && st.unique && slices.Equal(st.cols, cols) {
			return name
		}
	}
	return ""
}

func zwillingPaar(t *testing.T, db *DB, a, b Zwilling) error {
	t.Helper()
	ctx := einMandant(context.Background())
	repo := Repo[Zwilling](db)
	if err := repo.Insert(ctx, &a); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	return repo.Insert(ctx, &b)
}

func TestRegelnMitGleichemIndexnamenGeltenBeide(t *testing.T) {
	t.Parallel()
	db := mussAnlage(t, newTestStore(t), 1, registerZwilling)
	err := zwillingPaar(t, db,
		Zwilling{UserName: "a", User: "u", Name: "n"}, Zwilling{UserName: "b", User: "u", Name: "n"})
	if !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("gleiches Paar: %v, erwartet ErrUniqueConflict", err)
	}
	err = zwillingPaar(t, db,
		Zwilling{UserName: "c", User: "v", Name: "n"}, Zwilling{UserName: "c", User: "w", Name: "n"})
	if !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("gleicher UserName: %v, erwartet ErrUniqueConflict", err)
	}
}

// ohneZweitenIndex stellt eine Anlage her, der die zweite Regel fehlt.
func ohneZweitenIndex(t *testing.T, store func() Driver) *DB {
	t.Helper()
	db := mussAnlage(t, store, 1, registerZwilling)
	name := indexUeber(t, db, "zwilling", "tenant_id", "user", "name")
	if name == "" {
		t.Fatal("zweiter Index fehlt schon nach der Installation")
	}
	if _, err := db.q().ExecContext(context.Background(), fmt.Sprintf("DROP INDEX %q", name)); err != nil {
		t.Fatalf("Index entfernen: %v", err)
	}
	return db
}

func TestFehlenderZweiterIndexWirdNachgelegt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ohneZweitenIndex(t, store).Close()
	db := mussAnlage(t, store, 1, registerZwilling)
	waitIndexes(t, db)
	if indexUeber(t, db, "zwilling", "tenant_id", "user", "name") == "" {
		t.Fatal("zweiter Index fehlt")
	}
}

func TestDoppelteWerteHaltenDenStartNichtAuf(t *testing.T) {
	t.Parallel()
	for name, version := range map[string]int{"gleiche Version": 1, "neue Version": 2} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			alt := ohneZweitenIndex(t, store)
			err := zwillingPaar(t, alt,
				Zwilling{UserName: "a", User: "u", Name: "n"}, Zwilling{UserName: "b", User: "u", Name: "n"})
			if err != nil {
				t.Fatalf("Dublette anlegen: %v", err)
			}
			alt.Close()

			db := mussAnlage(t, store, version, registerZwilling)
			bis(t, "Abgleich meldet die Dublette", func() bool {
				h := indexHealth(t, db)
				return len(h.Pending) == 1 && h.Err != ""
			})
			if indexUeber(t, db, "zwilling", "tenant_id", "user_name") == "" {
				t.Fatal("erste Regel fehlt")
			}
		})
	}
}

type Paarung struct {
	ID       ID     `orm:"pk"`
	UserName string `orm:"index"`
	User     string
	Name     string
}

func TestGleichnamigeSuchindizesEntstehenBeide(t *testing.T) {
	t.Parallel()
	db := mussAnlage(t, newTestStore(t), 1, func(db *DB) {
		Register[Paarung](db, CRUD(), Index("User", "Name"))
	})
	waitIndexes(t, db)
	specs, err := db.wantedIndexes()
	if err != nil {
		t.Fatal(err)
	}
	var spalten [][]string
	for _, s := range specs {
		spalten = append(spalten, s.cols)
	}
	for _, soll := range [][]string{{"tenant_id", "user_name"}, {"tenant_id", "user", "name"}} {
		if !slices.ContainsFunc(spalten, func(c []string) bool { return slices.Equal(c, soll) }) {
			t.Errorf("Index über %v fehlt: %v", soll, spalten)
		}
	}
}

// Folge in zwei Ausgaben: die neue Feld-Regel übernimmt den Namen der alten.
func folgeAlt(db *DB) {
	type Folge struct {
		ID       ID `orm:"pk"`
		UserName string
		User     string
		Name     string
	}
	Register[Folge](db, CRUD(), Unique("User", "Name"))
}

func folgeNeu(db *DB) {
	type Folge struct {
		ID       ID     `orm:"pk"`
		UserName string `orm:"unique"`
		User     string
		Name     string
	}
	Register[Folge](db, CRUD(), Unique("User", "Name"))
}

func TestNeueRegelMitVergebenemNamenGiltNachMigrate(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	mussAnlage(t, store, 1, folgeAlt)
	db := mussAnlage(t, store, 2, folgeNeu)
	for _, cols := range [][]string{{"tenant_id", "user_name"}, {"tenant_id", "user", "name"}} {
		if indexUeber(t, db, "folge", cols...) == "" {
			t.Errorf("Regel über %v fehlt", cols)
		}
	}
}
