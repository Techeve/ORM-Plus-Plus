package orm

import (
	"context"
	"testing"
)

type Beleg struct {
	ID    ID     `orm:"pk"`
	Titel string `orm:"required"`
}

func TestWechselAufGeoFlexibleErgaenztReplikatSpalte(t *testing.T) {
	t.Parallel()
	for name, regionen := range map[string][]RegionDecl{"ohne Topologie": nil, "mit Regionen": syncRegionen} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			ctx := einMandant(context.Background())
			if len(regionen) > 0 {
				ctx = WithGeo(ctx, regionen[0].name)
			}
			beleg := func(opts ...ModelOption) func(db *DB) {
				return func(db *DB) {
					Register[Beleg](db, CRUD(), opts...)
					Topology(db, regionen...)
				}
			}
			alt := mussAnlage(t, store, 1, beleg())
			if err := Repo[Beleg](alt).Insert(ctx, &Beleg{Titel: "alt"}); err != nil {
				t.Fatalf("Insert alt: %v", err)
			}

			neu := mussAnlage(t, store, 2, beleg(GeoFlexible()))
			if err := Repo[Beleg](neu).Insert(ctx, &Beleg{Titel: "neu"}); err != nil {
				t.Fatalf("Insert neu: %v", err)
			}
			liste, err := Repo[Beleg](neu).Query(ctx).All()
			if err != nil || len(liste) != 2 {
				t.Fatalf("All: %d Zeilen, %v", len(liste), err)
			}
		})
	}
}
