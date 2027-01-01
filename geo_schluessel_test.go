package orm

import (
	"context"
	"errors"
	"testing"
)

type GsAkte struct {
	ID     ID `orm:"pk"`
	Status string
}

type GsSiegel struct {
	ID     ID `orm:"pk"`
	Status string
}

type GsFrei struct {
	ID     ID `orm:"pk"`
	Status string
}

type GsFest struct {
	ID    ID `orm:"pk"`
	Marke ID `orm:"immutable"`
}

func gsAnlage(t *testing.T) *DB {
	t.Helper()
	db := syncOpen(t, newTestStore(t), syncRegionen, func(db *DB) {
		db.opts.keys = StaticKey(testKey(1))
		Register[GsAkte](db, CRUD())
		Register[GsSiegel](db, CRUD(), Verified())
		Register[GsFrei](db, CRUD(), GeoFlexible())
		Register[GsFest](db, CRUD())
	})
	mussOk(t, db.Migrate(context.Background()))
	return db
}

func gsZahl(t *testing.T, db *DB, table string, id ID) (n int) {
	t.Helper()
	mussOk(t, db.q().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM "`+table+`" WHERE id = ?`, id.String()).Scan(&n))
	return n
}

// Außerhalb des Heimat-Kontexts gilt der Primärschlüssel über alle Regionen,
// wie auf SQLite.
func TestPrimaerschluesselAusserhalbDerHeimatEindeutig(t *testing.T) {
	t.Parallel()
	db := gsAnlage(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	eu, na := WithGeo(ctx, "eu-central"), WithGeo(ctx, "na")
	id, doppelt := NewID(), NewID()
	legeAn(t, db, na, &GsAkte{ID: id, Status: "a"})
	legeAn(t, db, na, &GsSiegel{ID: id, Status: "a"})

	akte := Repo[GsAkte](db)
	for name, err := range map[string]error{
		"Insert":             akte.Insert(eu, &GsAkte{ID: id}),
		"InsertMany":         akte.InsertMany(eu, []*GsAkte{{}, {ID: id}}),
		"InsertMany in sich": akte.InsertMany(eu, []*GsAkte{{ID: doppelt}, {ID: doppelt}}),
		"Verified Insert":    Repo[GsSiegel](db).Insert(eu, &GsSiegel{ID: id}),
	} {
		if !errors.Is(err, ErrUniqueConflict) {
			t.Errorf("%s: %v, erwartet ErrUniqueConflict", name, err)
		}
	}
	mussOk(t, akte.Upsert(eu, &GsAkte{ID: id, Status: "neu"}))
	mussOk(t, Repo[GsSiegel](db).Upsert(eu, &GsSiegel{ID: id, Status: "neu"}))
	for _, table := range []string{"gs_akte", "gs_siegel"} {
		if n := gsZahl(t, db, table, id); n != 1 {
			t.Errorf("%s: %d Zeilen zur ID, erwartet 1", table, n)
		}
	}
	if got := mussLesen[GsSiegel](t, db, ctx, id); got.Status != "neu" {
		t.Errorf("Upsert hat die vorhandene Zeile nicht geändert: %+v", got)
	}
}

// Die ID eines anderen Mandanten ist vergeben, auch in einer anderen Region.
func TestSchluesselAnderenMandantenIstVergeben(t *testing.T) {
	t.Parallel()
	db := gsAnlage(t)
	var ctx [2]context.Context
	for i := range ctx {
		info, err := db.Tenants().Create(context.Background(), TenantInfo{Name: NewID().String()})
		mussOk(t, err)
		ctx[i] = WithTenant(context.Background(), info.ID)
	}
	id := NewID()
	legeAn(t, db, WithGeo(ctx[0], "na"), &GsFrei{ID: id})

	repo, fremd := Repo[GsFrei](db), WithGeo(ctx[1], "eu-central")
	for name, err := range map[string]error{
		"Insert": repo.Insert(fremd, &GsFrei{ID: id}),
		"Upsert": repo.Upsert(fremd, &GsFrei{ID: id}),
	} {
		if !errors.Is(err, ErrUniqueConflict) {
			t.Errorf("%s: %v, erwartet ErrUniqueConflict", name, err)
		}
	}
	if n := gsZahl(t, db, "gs_frei", id); n != 1 {
		t.Errorf("%d Zeilen zur ID, erwartet 1", n)
	}
}

// Ohne änderbare Felder gilt dasselbe: Upsert legt keine zweite Zeile an.
func TestUpsertOhneFelderLegtKeineZweiteZeileAn(t *testing.T) {
	t.Parallel()
	db := gsAnlage(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	e := &GsFest{Marke: NewID()}
	legeAn(t, db, WithGeo(ctx, "na"), e)
	mussOk(t, Repo[GsFest](db).Upsert(WithGeo(ctx, "eu-central"), &GsFest{ID: e.ID, Marke: e.Marke}))
	if n := gsZahl(t, db, "gs_fest", e.ID); n != 1 {
		t.Fatalf("%d Zeilen zur ID, erwartet 1", n)
	}

	// Auch in der Heimat legt Upsert an und lässt Vorhandenes stehen.
	info, err := db.Tenants().Create(context.Background(), TenantInfo{Name: "a"})
	mussOk(t, err)
	heim := WithGeo(WithTenant(context.Background(), info.ID), "na")
	neu := &GsFest{Marke: NewID()}
	mussOk(t, Repo[GsFest](db).Upsert(heim, neu))
	mussOk(t, Repo[GsFest](db).Upsert(heim, &GsFest{ID: neu.ID, Marke: neu.Marke}))
	if n := gsZahl(t, db, "gs_fest", neu.ID); n != 1 {
		t.Fatalf("%d Zeilen zur ID in der Heimat, erwartet 1", n)
	}
}

// Im Heimat-Kontext gilt die Eindeutigkeit je Region. Liegt eine ID dadurch
// zweimal vor, liefert Get sie außerhalb nicht nach Zufall.
func TestDoppelteIDMeldetGet(t *testing.T) {
	t.Parallel()
	m := mandantenDB(t, false)
	id := NewID()
	legeAn(t, m.db, m.inA, &MrAkte{ID: id, Status: "eu"})
	legeAn(t, m.db, WithGeo(m.a, "na"), &MrAkte{ID: id, Status: "na"})

	if _, err := Repo[MrAkte](m.db).Get(m.a, id); !errors.Is(err, ErrIntegrity) {
		t.Errorf("Get über alle Regionen: %v, erwartet ErrIntegrity", err)
	}
	if got := mussLesen[MrAkte](t, m.db, m.inA, id); got.Status != "eu" {
		t.Errorf("in der Heimat: %+v", got)
	}
}
