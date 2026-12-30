package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type Gutschein struct {
	ID    ID     `orm:"pk"`
	Konto string `orm:"required"`
	Code  string `orm:"encrypted"`
	Mail  string `orm:"encrypted,lookup"`
}

func migriereGutschein(t *testing.T, store func() Driver, regel ModelOption) (*DB, error) {
	t.Helper()
	return anlage(t, store, 1, func(db *DB) {
		Register[Gutschein](db, CRUD(), regel)
	}, Encryption(StaticKey(testKey(1))))
}

func TestRegelUeberVerschluesseltesFeldBrauchtLookup(t *testing.T) {
	t.Parallel()
	for name, regel := range map[string]ModelOption{
		"Unique": Unique("Konto", "Code"),
		"Index":  Index("Code"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := migriereGutschein(t, newTestStore(t), regel)
			if err == nil || !strings.Contains(err.Error(), "lookup") {
				t.Fatalf("Migrate: %v, erwartet Ablehnung mit Hinweis auf lookup", err)
			}
		})
	}
}

func TestUniqueUeberLookupFeldWirkt(t *testing.T) {
	t.Parallel()
	db, err := migriereGutschein(t, newTestStore(t), Unique("Konto", "Mail"))
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	ctx := einMandant(context.Background())
	repo := Repo[Gutschein](db)
	if err := repo.Insert(ctx, &Gutschein{Konto: "k", Mail: "a@example.test"}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	err = repo.Insert(ctx, &Gutschein{Konto: "k", Mail: "a@example.test"})
	if !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("zweites Insert: %v, erwartet ErrUniqueConflict", err)
	}
}

func TestRegelOhneFelderWirdAbgelehnt(t *testing.T) {
	t.Parallel()
	for name, regel := range map[string]ModelOption{"Unique": Unique(), "Index": Index()} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := migriereGutschein(t, newTestStore(t), regel)
			if err == nil || !strings.Contains(err.Error(), "ohne Felder") {
				t.Fatalf("Migrate: %v, erwartet Ablehnung", err)
			}
		})
	}
}
