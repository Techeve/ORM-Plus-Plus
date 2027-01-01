package orm

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// baum liefert n Knoten als Binärbaum, jedes Kind vor seinem Elternknoten.
func baum(haus ID, n int) []*Knoten {
	rows := make([]*Knoten, n)
	for i := range rows {
		rows[i] = &Knoten{ID: NewID(), Name: strconv.Itoa(i), Haus: haus}
		if i > 0 {
			rows[i].Eltern = &rows[(i-1)/2].ID
		}
	}
	slices.Reverse(rows)
	return rows
}

func TestInsertManyStelltElternVorKinder(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]BatchOption{"am Stück": nil, "in Teilen": {Chunked(100)}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ctx, haus := knotenDB(t)
			const n = 2*rowsPerInsert + 7
			rows := baum(haus.ID, n)
			vorher := slices.Clone(rows)

			mussOk(t, Repo[Knoten](db).InsertMany(ctx, rows, opts...))

			if !slices.Equal(rows, vorher) {
				t.Error("InsertMany hat das übergebene Slice umsortiert")
			}
			got, err := Query[Knoten](db, ctx).All()
			mussOk(t, err)
			eltern := map[ID]*ID{}
			for _, k := range got {
				eltern[k.ID] = k.Eltern
			}
			if len(eltern) != n {
				t.Fatalf("%d Zeilen, erwartet %d", len(eltern), n)
			}
			for _, k := range rows {
				if (eltern[k.ID] == nil) != (k.Eltern == nil) || k.Eltern != nil && *eltern[k.ID] != *k.Eltern {
					t.Fatalf("Knoten %s: Eltern %v, erwartet %v", k.Name, eltern[k.ID], k.Eltern)
				}
			}
		})
	}
}

// Ein Zeiger auf die ID einer Zeile, die noch keine hat, meint diese Zeile.
func TestInsertManyOhneVorgegebeneIDs(t *testing.T) {
	t.Parallel()
	db, ctx, haus := knotenDB(t)
	wurzel := &Knoten{Name: "wurzel", Haus: haus.ID}
	ast := &Knoten{Name: "ast", Haus: haus.ID, Eltern: &wurzel.ID}
	blatt := &Knoten{Name: "blatt", Haus: haus.ID, Eltern: &ast.ID}
	frei := &Knoten{Name: "frei", Haus: haus.ID}

	mussOk(t, Repo[Knoten](db).InsertMany(ctx, []*Knoten{blatt, frei, ast, wurzel}))

	for kind, eltern := range map[*Knoten]*Knoten{blatt: ast, ast: wurzel} {
		got := mussLesen[Knoten](t, db, ctx, kind.ID)
		if got.Eltern == nil || *got.Eltern != eltern.ID {
			t.Errorf("%s: Eltern %v, erwartet %v", kind.Name, got.Eltern, eltern.ID)
		}
	}
}

func TestInsertManyMitVerweisInDenBestand(t *testing.T) {
	t.Parallel()
	db, ctx, haus := knotenDB(t)
	alt := &Knoten{Name: "alt", Haus: haus.ID}
	mussEinfuegen(t, db, ctx, alt)
	ast := &Knoten{ID: NewID(), Name: "ast", Haus: haus.ID, Eltern: &alt.ID}
	blatt := &Knoten{Name: "blatt", Haus: haus.ID, Eltern: &ast.ID}

	mussOk(t, Repo[Knoten](db).InsertMany(ctx, []*Knoten{blatt, ast}))

	if got := mussLesen[Knoten](t, db, ctx, blatt.ID); got.Eltern == nil || *got.Eltern != ast.ID {
		t.Errorf("Eltern %v, erwartet %v", got.Eltern, ast.ID)
	}
}

func TestInsertManyLehntKreiseAb(t *testing.T) {
	t.Parallel()
	db, ctx, haus := knotenDB(t)
	a, b, c := NewID(), NewID(), NewID()
	knoten := func(id ID, name string, eltern *ID) *Knoten {
		return &Knoten{ID: id, Name: name, Eltern: eltern, Haus: haus.ID}
	}
	x, y := &Knoten{Name: "x", Haus: haus.ID}, &Knoten{Name: "y", Haus: haus.ID}
	x.Eltern, y.Eltern = &y.ID, &x.ID
	for name, rows := range map[string][]*Knoten{
		"zwei":      {knoten(a, "a", &b), knoten(b, "b", &a)},
		"drei":      {knoten(a, "a", &b), knoten(b, "b", &c), knoten(c, "c", &a)},
		"ohne IDs":  {x, y},
		"nach Teil": {knoten(NewID(), "frei", nil), knoten(a, "a", &a)},
	} {
		err := Repo[Knoten](db).InsertMany(ctx, rows, Chunked(1))
		if !errors.Is(err, ErrInvalidReference) || !strings.Contains(err.Error(), "nach 0 Zeilen") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if n, err := Query[Knoten](db, ctx).Count(); err != nil || n != 0 {
		t.Fatalf("%d Zeilen blieben zurück (%v)", n, err)
	}
}

type Aufgabe struct {
	ID         ID  `orm:"pk"`
	Thema      *ID `orm:"ref=Aufgabe"`
	Vorgaenger *ID `orm:"ref=Aufgabe"`
}

// Umsortiert wird nur, was sein Ziel sonst nicht fände.
func TestInsertReihenfolge(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Aufgabe](db, CRUD())
		Register[Gebaeude](db, CRUD())
	})
	a, b, c, x, y := NewID(), NewID(), NewID(), NewID(), NewID()
	rows := []*Aufgabe{{ID: c, Vorgaenger: &b, Thema: &a}, {ID: x}, {ID: b, Thema: &a}, {ID: y, Thema: &x}, {ID: a}}

	sortiert, err := Repo[Aufgabe](db).(*repo[Aufgabe]).parentsFirst(rows)
	mussOk(t, err)
	var got []ID
	for _, r := range sortiert {
		got = append(got, r.ID)
	}
	if want := []ID{a, b, c, x, y}; !slices.Equal(got, want) {
		t.Errorf("Reihenfolge %v, erwartet %v", got, want)
	}
	mussOk(t, Repo[Aufgabe](db).InsertMany(einzelTenant, rows))

	// Ohne Verweis auf sich selbst bleibt es beim übergebenen Slice.
	haeuser := []*Gebaeude{{Name: "a"}, {Name: "b"}}
	gleich, err := Repo[Gebaeude](db).(*repo[Gebaeude]).parentsFirst(haeuser)
	if err != nil || &gleich[0] != &haeuser[0] {
		t.Errorf("Gebäude wurden kopiert (%v)", err)
	}
}
