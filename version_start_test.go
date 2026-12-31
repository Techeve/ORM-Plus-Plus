package orm

import (
	"context"
	"testing"
)

type VersionAkte struct {
	ID      ID `orm:"pk"`
	Name    string
	Version int64 `orm:"version"`
}

type VersionSiegel struct {
	ID      ID `orm:"pk"`
	Name    string
	Version int64 `orm:"version"`
}

// Die Version pflegt die Engine: Eine neue Zeile beginnt bei 0.
func TestNeueZeileBeginntBeiVersionNull(t *testing.T) {
	t.Parallel()
	db := syncOpen(t, newTestStore(t), nil, func(db *DB) {
		db.opts.keys = StaticKey(testKey(1))
		Register[VersionAkte](db, CRUD())
		Register[VersionSiegel](db, CRUD(), Verified())
	})
	mussOk(t, db.Migrate(context.Background()))
	ctx := WithTenant(context.Background(), SingleTenant)
	repo := Repo[VersionAkte](db)

	eingefuegt := &VersionAkte{Version: 41}
	mussOk(t, repo.Insert(ctx, eingefuegt))
	viele := &VersionAkte{Version: 42}
	mussOk(t, repo.InsertMany(ctx, []*VersionAkte{viele}))
	upsert := &VersionAkte{Version: 43}
	mussOk(t, repo.Upsert(ctx, upsert))
	for name, a := range map[string]*VersionAkte{"Insert": eingefuegt, "InsertMany": viele, "Upsert": upsert} {
		if got := mussLesen[VersionAkte](t, db, ctx, a.ID); a.Version != 0 || got.Version != 0 {
			t.Errorf("%s: Objekt %d, gespeichert %d, erwartet 0", name, a.Version, got.Version)
		}
		mussOk(t, repo.Update(ctx, a))
	}

	// Eine vorhandene Zeile zählt beim Upsert weiter.
	eingefuegt.Version = 99
	mussOk(t, repo.Upsert(ctx, eingefuegt))
	if got := mussLesen[VersionAkte](t, db, ctx, eingefuegt.ID); got.Version != 2 {
		t.Errorf("Upsert auf vorhandene Zeile: %d, erwartet 2", got.Version)
	}

	siegel := &VersionSiegel{Version: 44}
	mussOk(t, Repo[VersionSiegel](db).Upsert(ctx, siegel))
	neu := &VersionSiegel{Version: 45}
	mussOk(t, Repo[VersionSiegel](db).Insert(ctx, neu))
	for _, a := range []*VersionSiegel{siegel, neu} {
		if got := mussLesen[VersionSiegel](t, db, ctx, a.ID); a.Version != 0 || got.Version != 0 {
			t.Errorf("Verified: Objekt %d, gespeichert %d, erwartet 0", a.Version, got.Version)
		}
		mussOk(t, Repo[VersionSiegel](db).Update(ctx, a))
	}
}
