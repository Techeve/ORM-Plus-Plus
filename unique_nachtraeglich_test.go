package orm

import (
	"errors"
	"testing"
)

// Ein unique-Tag braucht keine neue SchemaVersion, den Index legt der Abgleich an.
func TestUniqueTagOhneNeueVersionWirdNachgelegt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	mussAnlage(t, store, 1, func(db *DB) {
		type Zugang struct {
			ID      ID `orm:"pk"`
			Kennung string
		}
		Register[Zugang](db, CRUD())
	}).Close()

	type Zugang struct {
		ID      ID     `orm:"pk"`
		Kennung string `orm:"unique"`
	}
	db := mussAnlage(t, store, 1, func(db *DB) { Register[Zugang](db, CRUD()) })
	waitIndexes(t, db)

	ctx := einMandant(t.Context())
	if err := Repo[Zugang](db).Insert(ctx, &Zugang{Kennung: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := Repo[Zugang](db).Insert(ctx, &Zugang{Kennung: "a"}); !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("zweite Zeile mit derselben Kennung: %v", err)
	}
}
