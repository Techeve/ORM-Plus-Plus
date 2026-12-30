package orm

import (
	"context"
	"errors"
	"testing"
)

type AonAkte struct {
	ID   ID `orm:"pk"`
	Name string
}

type AonBlatt struct {
	ID   ID `orm:"pk"`
	Akte ID `orm:"ref=AonAkte,ondelete=cascade"`
}

type AonSperre struct {
	ID    ID `orm:"pk"`
	Blatt ID `orm:"ref=AonBlatt"`
}

// In der Tx der Anwendung bleibt von einem gescheiterten Löschen nichts stehen,
// auch wenn die Sperre erst eine Ebene unter der Kaskade greift.
func TestGescheiterteKaskadeLaesstNichtsGeloescht(t *testing.T) {
	t.Parallel()
	db := syncDB(t, newTestStore(t), syncRegionen, func(db *DB) {
		Register[AonAkte](db, CRUD())
		Register[AonBlatt](db, CRUD())
		Register[AonSperre](db, CRUD())
	})
	ctx := WithGeo(WithTenant(context.Background(), SingleTenant), "eu-central")
	akte := &AonAkte{Name: "a"}
	mussOk(t, Repo[AonAkte](db).Insert(ctx, akte))
	blatt := &AonBlatt{Akte: akte.ID}
	mussOk(t, Repo[AonBlatt](db).Insert(ctx, blatt))
	mussOk(t, Repo[AonSperre](db).Insert(ctx, &AonSperre{Blatt: blatt.ID}))

	for name, del := range map[string]func(tx Tx) error{
		"Delete":       func(tx Tx) error { return Repo[AonAkte](tx).Delete(ctx, akte.ID) },
		"Query.Delete": func(tx Tx) error { _, err := Query[AonAkte](tx, ctx).Delete(); return err },
	} {
		mussOk(t, db.Tx(ctx, func(tx Tx) error {
			if err := del(tx); !errors.Is(err, ErrReferenceInUse) {
				t.Errorf("%s: %v", name, err)
			}
			return nil
		}))
		if _, err := Repo[AonAkte](db).Get(ctx, akte.ID); err != nil {
			t.Fatalf("%s: Hauptsatz: %v", name, err)
		}
		if _, err := Repo[AonBlatt](db).Get(ctx, blatt.ID); err != nil {
			t.Fatalf("%s: Kind: %v", name, err)
		}
	}
}

func TestGescheitertesInsertManyLaesstNichtsStehen(t *testing.T) {
	t.Parallel()
	db, ctx := testDB(t)
	mustInsertUser(t, db, ctx, "da@example.org")

	for name, opts := range map[string][]BatchOption{"ein Stapel": nil, "in Stapeln": {Chunked(1)}} {
		mussOk(t, db.Tx(ctx, func(tx Tx) error {
			err := Repo[User](tx).InsertMany(ctx, []*User{{Email: "neu@example.org"}, {Email: "da@example.org"}}, opts...)
			if !errors.Is(err, ErrUniqueConflict) {
				t.Errorf("%s: %v", name, err)
			}
			// Die Tx bleibt benutzbar.
			return Repo[User](tx).Insert(ctx, &User{Email: name + "@example.org"})
		}))
		if n, err := Query[User](db, ctx).Where(Eq("Email", "neu@example.org")).Count(); err != nil || n != 0 {
			t.Errorf("%s: %d Zeilen (%v)", name, n, err)
		}
	}
	if n, err := Query[User](db, ctx).Count(); err != nil || n != 3 {
		t.Errorf("Zeilen: %d %v", n, err)
	}
}
