package orm

import (
	"context"
	"errors"
	"strconv"
	"testing"
)

type Knoten struct {
	ID     ID     `orm:"pk"`
	Name   string `orm:"unique"`
	Eltern *ID    `orm:"ref=Knoten"`
	Haus   ID     `orm:"ref=Gebaeude"`
}

type Gebaeude struct {
	ID   ID `orm:"pk"`
	Name string
}

func knotenDB(t *testing.T) (*DB, context.Context, *Gebaeude) {
	t.Helper()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Gebaeude](db, CRUD())
		Register[Knoten](db, CRUD())
	})
	ctx := WithTenant(context.Background(), SingleTenant)
	haus := &Gebaeude{Name: "A"}
	mussEinfuegen(t, db, ctx, haus)
	return db, ctx, haus
}

// Jede Zeile darf auf eine frühere desselben Aufrufs zeigen, über alle
// Stapelgrenzen hinweg.
func TestInsertManyMitVerweisenAufFruehereZeilen(t *testing.T) {
	t.Parallel()
	db, ctx, haus := knotenDB(t)
	const n = 2*rowsPerInsert + 7
	rows := make([]*Knoten, n)
	for i := range rows {
		rows[i] = &Knoten{ID: NewID(), Name: strconv.Itoa(i), Haus: haus.ID}
		if i > 0 {
			rows[i].Eltern = &rows[i-1].ID
		}
	}
	mussOk(t, Repo[Knoten](db).InsertMany(ctx, rows))
	if got, err := Query[Knoten](db, ctx).Count(); err != nil || got != n {
		t.Fatalf("%d Zeilen (%v), erwartet %d", got, err, n)
	}
	letzter := mussLesen[Knoten](t, db, ctx, rows[n-1].ID)
	if letzter.Eltern == nil || *letzter.Eltern != rows[n-2].ID || letzter.Name != strconv.Itoa(n-1) {
		t.Fatalf("gelesen: %+v", letzter)
	}
}

func TestInsertManyFehlerSchreibtNichts(t *testing.T) {
	t.Parallel()
	db, ctx, haus := knotenDB(t)
	spaeter := NewID()
	fremd := NewID()
	for name, fall := range map[string]struct {
		rows []*Knoten
		want error
	}{
		"unbekanntes Ziel":       {[]*Knoten{{Name: "a", Haus: haus.ID}, {Name: "b", Haus: NewID()}}, ErrInvalidReference},
		"Ziel kommt erst danach": {[]*Knoten{{Name: "a", Haus: haus.ID, Eltern: &spaeter}, {ID: spaeter, Name: "b", Haus: haus.ID}}, ErrInvalidReference},
		"Verweis auf sich":       {[]*Knoten{{ID: fremd, Name: "a", Haus: haus.ID, Eltern: &fremd}}, ErrInvalidReference},
		"doppelter Name":         {[]*Knoten{{Name: "a", Haus: haus.ID}, {Name: "a", Haus: haus.ID}}, ErrUniqueConflict},
	} {
		if err := Repo[Knoten](db).InsertMany(ctx, fall.rows); !errors.Is(err, fall.want) {
			t.Errorf("%s: %v, erwartet %v", name, err, fall.want)
		}
	}
	if n, err := Query[Knoten](db, ctx).Count(); err != nil || n != 0 {
		t.Fatalf("%d Zeilen blieben zurück (%v)", n, err)
	}
	mussOk(t, Repo[Knoten](db).InsertMany(ctx, nil))
}
