package orm

import (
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
