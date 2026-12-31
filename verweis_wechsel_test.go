package orm

import (
	"context"
	"errors"
	"testing"
)

// Wird ein Verweis von cascade auf restrict umgestellt, bleibt der alte
// Fremdschlüssel stehen. Dann prüft die Engine, und zwar in jeder Region.
func TestRestrictNachCascadeGiltInJederRegion(t *testing.T) {
	t.Parallel()
	bg, store := context.Background(), newTestStore(t)
	open := func(version int, register func(*DB)) *DB {
		db := syncOpen(t, store, syncRegionen, register)
		SchemaVersion(db, version)
		mussOk(t, db.Migrate(bg))
		return db
	}
	{
		type RvEltern struct {
			ID ID `orm:"pk"`
		}
		type RvKind struct {
			ID     ID `orm:"pk"`
			Eltern ID `orm:"ref=RvEltern,ondelete=cascade"`
		}
		open(1, func(db *DB) {
			Register[RvEltern](db, CRUD(), GeoGlobal())
			Register[RvKind](db, CRUD())
		}).Close()
	}
	type RvEltern struct {
		ID ID `orm:"pk"`
	}
	type RvKind struct {
		ID     ID `orm:"pk"`
		Eltern ID `orm:"ref=RvEltern,ondelete=restrict"`
	}
	db := open(2, func(db *DB) {
		Register[RvEltern](db, CRUD(), GeoGlobal())
		Register[RvKind](db, CRUD())
	})

	info, err := db.Tenants().Create(bg, TenantInfo{Name: "t"})
	mussOk(t, err)
	ctx := WithTenant(bg, info.ID)
	eltern := &RvEltern{}
	legeAn(t, db, WithGeo(ctx, "eu-central"), eltern)
	legeAn(t, db, WithGeo(ctx, "na"), &RvKind{Eltern: eltern.ID})

	err = Repo[RvEltern](db).Delete(WithGeo(ctx, "eu-central"), eltern.ID)
	if !errors.Is(err, ErrReferenceInUse) {
		t.Fatalf("Delete: %v, erwartet ErrReferenceInUse", err)
	}
	if n, err := Query[RvKind](db, ctx).Count(); n != 1 || err != nil {
		t.Fatalf("Kinder: %d (%v), erwartet 1", n, err)
	}
}
