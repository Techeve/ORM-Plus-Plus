package orm

import (
	"context"
	"errors"
	"testing"
)

type PflichtAkte struct {
	ID    ID     `orm:"pk"`
	Titel string `orm:"required"`
	Nr    int    `orm:"required"`
	Notiz string
}

func TestUpdateVerlangtPflichtfelder(t *testing.T) {
	t.Parallel()
	db := syncDB(t, newTestStore(t), nil, func(db *DB) { Register[PflichtAkte](db, CRUD()) })
	ctx := WithTenant(context.Background(), SingleTenant)
	a := &PflichtAkte{Titel: "x", Nr: 1}
	legeAn(t, db, ctx, a)

	for name, leeren := range map[string]func(*PflichtAkte){
		"Text": func(p *PflichtAkte) { p.Titel = "" },
		"Zahl": func(p *PflichtAkte) { p.Nr = 0 },
	} {
		geleert := *a
		leeren(&geleert)
		if err := Repo[PflichtAkte](db).Update(ctx, &geleert); !errors.Is(err, ErrRequiredField) {
			t.Errorf("%s: %v, erwartet ErrRequiredField", name, err)
		}
	}
	if got := mussLesen[PflichtAkte](t, db, ctx, a.ID); got.Titel != "x" || got.Nr != 1 {
		t.Fatalf("Zeile verändert: %+v", got)
	}
	a.Notiz = "frei"
	mussOk(t, Repo[PflichtAkte](db).Update(ctx, a))
}
