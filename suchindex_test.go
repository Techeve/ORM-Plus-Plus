package orm

import (
	"context"
	"slices"
	"testing"
)

type Kontakt struct {
	ID    ID      `orm:"pk"`
	Email string  `orm:"encrypted,lookup"`
	Zweit *string `orm:"encrypted,lookup"`
	Name  string
}

func kontaktDB(t *testing.T, store func() Driver, keys KeyProvider) (*DB, context.Context) {
	t.Helper()
	db, err := Open(store(), Encryption(keys))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Kontakt](db, CRUD())
	mussOk(t, db.Migrate(context.Background()))
	return db, WithTenant(context.Background(), SingleTenant)
}

func kontaktNamen(t *testing.T, db *DB, ctx context.Context, c Cond) []string {
	t.Helper()
	list, err := Query[Kontakt](db, ctx).Where(c).OrderBy("Name", Asc).All()
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	var namen []string
	for _, k := range list {
		namen = append(namen, k.Name)
	}
	return namen
}

// Suchfelder behandeln nil wie alle anderen Felder.
func TestSuchfeldVergleichMitNil(t *testing.T) {
	t.Parallel()
	db, ctx := kontaktDB(t, newTestStore(t), StaticKey(testKey(1)))
	zweit := "z@example.org"
	for _, k := range []*Kontakt{{Name: "leer"}, {Name: "voll", Email: "a@example.org", Zweit: &zweit}} {
		mussOk(t, Repo[Kontakt](db).Insert(ctx, k))
	}
	var keine *string

	for name, c := range map[string]struct {
		cond Cond
		want []string
	}{
		"Eq nil":        {Eq("Zweit", nil), []string{"leer"}},
		"Eq nil-Zeiger": {Eq("Zweit", keine), []string{"leer"}},
		"Ne nil":        {Ne("Zweit", nil), []string{"voll"}},
		"Ne nil-Zeiger": {Ne("Zweit", keine), []string{"voll"}},
		"Eq Zeiger":     {Eq("Zweit", &zweit), []string{"voll"}},
		"In nil":        {In("Zweit", nil), []string{"leer"}},
		"In gemischt":   {In("Zweit", keine, zweit), []string{"leer", "voll"}},
	} {
		if got := kontaktNamen(t, db, ctx, c.cond); !slices.Equal(got, c.want) {
			t.Errorf("%s: %q, erwartet %q", name, got, c.want)
		}
	}
}

// vertauschterIndex legt "a" und "b" an und setzt an "b" den Suchindex von "a".
func vertauschterIndex(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db, ctx := kontaktDB(t, newTestStore(t), StaticKey(testKey(1)))
	a := &Kontakt{Name: "a", Email: "a@example.org"}
	b := &Kontakt{Name: "b", Email: "b@example.org"}
	mussOk(t, Repo[Kontakt](db).Insert(ctx, a))
	mussOk(t, Repo[Kontakt](db).Insert(ctx, b))
	mustExec(t, db, `UPDATE "kontakt" SET "email_lookup" = (SELECT "email_lookup" FROM "kontakt" WHERE "id" = ?) WHERE "id" = ?`,
		a.ID.String(), b.ID.String())
	return db, ctx
}

// Ein Treffer über einen unpassenden Suchindex gilt nie, egal wie die Bedingung verknüpft ist.
func TestSuchindexWirdInJederVerknuepfungGeprueft(t *testing.T) {
	t.Parallel()
	db, ctx := vertauschterIndex(t)
	passt := Eq("Email", "a@example.org")

	for name, c := range map[string]Cond{
		"Eq":          passt,
		"Or":          Or(passt, Eq("Name", "niemand")),
		"Or in And":   And(NotNull("ID"), Or(Eq("Name", "niemand"), passt)),
		"Not Not":     Not(Not(passt)),
		"Not Ne":      Not(Ne("Email", "a@example.org")),
		"In mit leer": In("Email", "", "a@example.org"),
		"In mit nil":  In("Email", nil, "a@example.org"),
	} {
		q := func() QueryBuilder[Kontakt] { return Query[Kontakt](db, ctx).Where(c) }
		if _, err := q().All(); err == nil {
			t.Errorf("%s All: kein Fehler", name)
		}
		var errIter error
		for _, err := range q().Iter() {
			errIter = err
		}
		if errIter == nil {
			t.Errorf("%s Iter: kein Fehler", name)
		}
		if _, err := q().UpdateSet(Set("Name", "neu")); err == nil {
			t.Errorf("%s UpdateSet: kein Fehler", name)
		}
		if _, err := q().Delete(); err == nil {
			t.Errorf("%s Delete: kein Fehler", name)
		}
		err := db.Tx(ctx, func(tx Tx) error {
			if _, err := Query[Kontakt](tx, ctx).Where(c).Delete(); err == nil {
				t.Errorf("%s Delete in Tx: kein Fehler", name)
			}
			return nil
		})
		mussOk(t, err)
	}
	if got := kontaktNamen(t, db, ctx, Eq("Email", "b@example.org")); got != nil {
		t.Errorf("Index von b: %q", got)
	}
	if n, err := Query[Kontakt](db, ctx).Where(In("Name", "a", "b")).Count(); err != nil || n != 2 {
		t.Errorf("Zeilen mit altem Namen: %d %v", n, err)
	}
}

func TestSuchindexAenderungMitPassendemWert(t *testing.T) {
	t.Parallel()
	db, ctx := kontaktDB(t, newTestStore(t), StaticKey(testKey(1)))
	for _, n := range []string{"a", "b", "c"} {
		mussOk(t, Repo[Kontakt](db).Insert(ctx, &Kontakt{Name: n, Email: n + "@example.org"}))
	}
	c := Or(Eq("Email", "a@example.org"), Eq("Name", "b"))
	if got := kontaktNamen(t, db, ctx, c); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("Or: %q", got)
	}
	if n, err := Query[Kontakt](db, ctx).Where(c).UpdateSet(Set("Email", "neu@example.org")); err != nil || n != 2 {
		t.Fatalf("UpdateSet: %d %v", n, err)
	}
	if n, err := Query[Kontakt](db, ctx).Where(Eq("Email", "neu@example.org")).Delete(); err != nil || n != 2 {
		t.Fatalf("Delete: %d %v", n, err)
	}
}

// Ein Schlüsselwechsel ändert nichts daran, welche Bedingungen eine Zeile treffen.
func TestSuchindexNachSchluesselwechsel(t *testing.T) {
	t.Parallel()
	keys := map[string][]byte{"k1": testKey(1), "k2": testKey(2)}
	store := newTestStore(t)
	alt, ctx := kontaktDB(t, store, rotatingKeys{current: "k1", keys: keys})
	mussOk(t, Repo[Kontakt](alt).Insert(ctx, &Kontakt{Name: "a", Email: "a@example.org"}))
	alt.Close()
	db, ctx := kontaktDB(t, store, rotatingKeys{current: "k2", keys: keys})

	for name, c := range map[string]Cond{
		"Eq":       Eq("Email", "a@example.org"),
		"Not Ne":   Not(Ne("Email", "a@example.org")),
		"In":       In("Email", "a@example.org", "b@example.org"),
		"Ne fremd": Ne("Email", "b@example.org"),
		"Or Name":  Or(Eq("Email", "b@example.org"), Eq("Name", "a")),
	} {
		if got := kontaktNamen(t, db, ctx, c); !slices.Equal(got, []string{"a"}) {
			t.Errorf("%s: %q", name, got)
		}
		if n, err := Query[Kontakt](db, ctx).Where(c).UpdateSet(Set("Name", "a")); err != nil || n != 1 {
			t.Errorf("%s UpdateSet: %d %v", name, n, err)
		}
	}
	for name, c := range map[string]Cond{
		"Ne":     Ne("Email", "a@example.org"),
		"Not Eq": Not(Eq("Email", "a@example.org")),
		"Not In": Not(In("Email", "a@example.org", "b@example.org")),
	} {
		if got := kontaktNamen(t, db, ctx, c); got != nil {
			t.Errorf("%s: %q", name, got)
		}
		if n, err := Query[Kontakt](db, ctx).Where(c).Delete(); err != nil || n != 0 {
			t.Errorf("%s Delete: %d %v", name, n, err)
		}
	}
	if n, err := Query[Kontakt](db, ctx).Where(Eq("Email", "a@example.org")).Delete(); err != nil || n != 1 {
		t.Errorf("Delete: %d %v", n, err)
	}
}
