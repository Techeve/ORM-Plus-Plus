package orm

import (
	"context"
	"slices"
	"strings"
	"testing"
)

// Person in drei Ausgaben: Felder vorhanden, als veraltet markiert, entfernt.
func personMitFeldern(db *DB) {
	type Person struct {
		ID      ID     `orm:"pk"`
		Name    string `orm:"required"`
		Nummer  string `orm:"encrypted,lookup,unique"`
		Mail    string `orm:"encrypted,lookup"`
		Ort     string `orm:"index"`
		Strasse string `orm:"prefix"`
	}
	Register[Person](db, CRUD(), Index("Ort", "Name"))
}

func personVeraltet(db *DB) {
	type Person struct {
		ID      ID     `orm:"pk"`
		Name    string `orm:"required"`
		Nummer  string `orm:"encrypted,lookup,unique,deprecated"`
		Mail    string `orm:"encrypted,lookup,deprecated"`
		Ort     string `orm:"index,deprecated"`
		Strasse string `orm:"prefix,deprecated"`
	}
	Register[Person](db, CRUD(), Index("Ort", "Name"))
}

func personOhne(db *DB) {
	type Person struct {
		ID   ID     `orm:"pk"`
		Name string `orm:"required"`
	}
	Register[Person](db, CRUD())
}

func finalisiert(t *testing.T, store func() Driver, version int, register func(*DB)) *DB {
	t.Helper()
	db := mussAnlage(t, store, version, register, Encryption(StaticKey(testKey(1))))
	waitIndexes(t, db)
	if err := db.FinalizeMigration(context.Background(), version); err != nil {
		t.Fatalf("FinalizeMigration v%d: %v", version, err)
	}
	return db
}

func spalten(t *testing.T, db *DB, table string) []string {
	t.Helper()
	cols, err := db.dial.tableColumns(db.q(), table)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(cols)
	return cols
}

func TestEntferntesFeldNimmtSuchspalteUndIndizesMit(t *testing.T) {
	t.Parallel()
	for name, regionen := range map[string][]RegionDecl{"eine Tabelle": nil, "Partitionen": syncRegionen} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			mit := func(register func(*DB)) func(*DB) {
				return func(db *DB) {
					register(db)
					Topology(db, regionen...)
				}
			}
			alt := mussAnlage(t, store, 1, mit(personMitFeldern), Encryption(StaticKey(testKey(1))))
			waitIndexes(t, alt)
			alt.Close()
			finalisiert(t, store, 2, mit(personVeraltet)).Close()
			db := finalisiert(t, store, 3, mit(personOhne))

			soll := []string{"geo", "id", "name", "tenant_id"}
			if got := spalten(t, db, "person"); !slices.Equal(got, soll) {
				t.Errorf("Spalten: %v, erwartet %v", got, soll)
			}
			have, err := db.dial.indexes(db.q())
			if err != nil {
				t.Fatal(err)
			}
			for index, st := range have {
				if sameName(st.table, "person") && index != "ix_person_tenant_id" && !strings.HasSuffix(index, "_pkey") {
					t.Errorf("Index %s über %v geblieben", index, st.cols)
				}
			}
		})
	}
}

// Eine Spalte, die nur den Namen einer Suchspalte trägt, bleibt.
func TestEntferntesFeldLaesstGleichnamigeNachbarspalteStehen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	mussAnlage(t, store, 1, func(db *DB) {
		type Eintrag struct {
			ID         ID `orm:"pk"`
			Wert       string
			WertLookup string
		}
		Register[Eintrag](db, CRUD())
	}).Close()
	finalisiert(t, store, 2, func(db *DB) {
		type Eintrag struct {
			ID         ID     `orm:"pk"`
			Wert       string `orm:"deprecated"`
			WertLookup string
		}
		Register[Eintrag](db, CRUD())
	}).Close()
	// WertLookup verschwindet ohne deprecated: die Spalte behält ihre Werte.
	db := finalisiert(t, store, 3, func(db *DB) {
		type Eintrag struct {
			ID ID `orm:"pk"`
		}
		Register[Eintrag](db, CRUD())
	})
	if got := spalten(t, db, "eintrag"); !slices.Equal(got, []string{"geo", "id", "tenant_id", "wert_lookup"}) {
		t.Fatalf("Spalten: %v", got)
	}
}
