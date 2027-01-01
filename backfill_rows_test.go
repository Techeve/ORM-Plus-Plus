package orm

import (
	"context"
	"testing"
)

// Zwei Tenants dürfen in verschiedenen Regionen dieselbe ID tragen; der Backfill
// übernimmt beide Zeilen, auch wenn dazwischen ein Stapel endet.
func TestBackfillUebernimmtGleicheIDsJeRegion(t *testing.T) {
	t.Parallel()
	bg, store := context.Background(), newTestStore(t)
	open := func(version int, register func(*DB)) *DB {
		db, err := Open(store())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		register(db)
		Topology(db, Region("eu"), Region("na"))
		SchemaVersion(db, version)
		return db
	}
	db1 := open(1, func(d *DB) { Register[Customer](d, CRUD()) })
	if err := db1.Migrate(bg); err != nil {
		t.Fatal(err)
	}
	if !partitioniert(db1) {
		t.Skip("gleiche IDs gibt es nur auf partitionierten Tabellen")
	}
	id, owners := NewID(), map[string]context.Context{}
	for _, region := range []string{"eu", "na"} {
		tenant, err := db1.Tenants().Create(bg, TenantInfo{Name: region})
		if err != nil {
			t.Fatal(err)
		}
		owners[region] = WithGeo(WithTenant(bg, tenant.ID), region)
		if err := Repo[Customer](db1).Insert(owners[region], &Customer{ID: id, Name: region}); err != nil {
			t.Fatal(err)
		}
	}

	db2 := open(2, func(d *DB) { Register[Account](d, CRUD()) })
	MigrationTo(db2, 2, ReplaceModel[CustomerV1, Account](func(_ context.Context, old CustomerV1) (Account, error) {
		return Account{Name: old.Name}, nil
	}))
	if err := db2.Migrate(bg, MigrationPlan{BatchSize: 1}); err != nil {
		t.Fatal(err)
	}
	for region, ctx := range owners {
		got, err := Repo[Account](db2).Get(ctx, id)
		if err != nil || got.Name != region {
			t.Errorf("%s: %+v (%v)", region, got, err)
		}
	}
}
