package orm

import (
	"errors"
	"slices"
	"testing"
)

// Ein Filter aus einer leeren Liste darf nichts treffen, sonst löschte er alles.
func TestLeeresOrTrifftNichts(t *testing.T) {
	t.Parallel()
	db, ctx := testDB(t)
	mustInsertUser(t, db, ctx, "a@example.org")

	users := func(c Cond) QueryBuilder[User] { return Query[User](db, ctx).Where(c) }
	for name, want := range map[string]struct {
		cond Cond
		n    int64
	}{
		"Or leer":      {Or(), 0},
		"Not Or leer":  {Not(Or()), 1},
		"And leer":     {And(), 1},
		"Or in And":    {And(Or()), 0},
		"leer neben a": {Or(Or(), Eq("Email", "a@example.org")), 1},
	} {
		if n, err := users(want.cond).Count(); err != nil || n != want.n {
			t.Errorf("%s: %d (%v), erwartet %d", name, n, err, want.n)
		}
	}
	if n, err := users(Or()).UpdateSet(Set("Name", "weg")); err != nil || n != 0 {
		t.Errorf("UpdateSet: %d %v", n, err)
	}
	if n, err := users(Or()).Delete(); err != nil || n != 0 {
		t.Errorf("Delete: %d %v", n, err)
	}
}

// Negative Grenzen sind ein Versehen; still ignoriert träfe die Änderung alle Zeilen.
func TestNegativeGrenzenSindFehler(t *testing.T) {
	t.Parallel()
	db, ctx := testDB(t)
	mustInsertUser(t, db, ctx, "a@example.org")
	mustInsertUser(t, db, ctx, "b@example.org")

	for name, q := range map[string]func() QueryBuilder[User]{
		"Limit":  func() QueryBuilder[User] { return Query[User](db, ctx).Limit(-1) },
		"Offset": func() QueryBuilder[User] { return Query[User](db, ctx).Offset(-1) },
	} {
		_, errAll := q().All()
		_, errFirst := q().First()
		_, errSet := q().UpdateSet(Set("Name", "weg"))
		_, errDel := q().Delete()
		var errIter error
		for _, err := range q().Iter() {
			errIter = err
		}
		for op, err := range map[string]error{"All": errAll, "First": errFirst, "Iter": errIter, "UpdateSet": errSet, "Delete": errDel} {
			if !errors.Is(err, ErrInvalidValue) {
				t.Errorf("%s %s: %v, erwartet ErrInvalidValue", name, op, err)
			}
		}
	}
	if n, err := Query[User](db, ctx).Where(Eq("Name", "Test")).Count(); err != nil || n != 2 {
		t.Errorf("Zeilen: %d %v", n, err)
	}
	if list, err := Query[User](db, ctx).Limit(0).All(); err != nil || len(list) != 2 {
		t.Errorf("Limit(0) begrenzt nicht: %d %v", len(list), err)
	}
}

// Die Obergrenze des Bereichs muss jeden Wert mit diesem Anfang einschließen
// und darf unter keiner Sortierfolge fremde Werte mitnehmen.
func TestPrefixObergrenze(t *testing.T) {
	t.Parallel()
	db, ctx := testDB(t)
	namen := []string{"ab\U0010FFFF", "ab\U0010FFFFx", "abz", "ac", "a@x", "a[x", "a_x", "aA", "a\x7fx", "a\u0080", "b"}
	for _, n := range namen {
		mustInsertUser(t, db, ctx, n)
	}
	for text, want := range map[string][]string{
		"ab":    {"abz", "ab\U0010FFFF", "ab\U0010FFFFx"},
		"a@":    {"a@x"},
		"a\x7f": {"a\x7fx"},
		"aZ":    nil,
	} {
		list, err := Query[User](db, ctx).Where(Prefix("Email", text)).All()
		if err != nil {
			t.Fatalf("%q: %v", text, err)
		}
		var got []string
		for _, u := range list {
			got = append(got, u.Email)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("%q: %q, erwartet %q", text, got, want)
		}
	}
}
