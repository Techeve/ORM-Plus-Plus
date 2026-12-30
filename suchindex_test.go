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
