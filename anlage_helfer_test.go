package orm

import (
	"context"
	"testing"
)

// anlage öffnet den Speicher als Ausgabe mit der Schema-Version version und migriert.
func anlage(t *testing.T, store func() Driver, version int, register func(db *DB), opts ...OpenOption) (*DB, error) {
	t.Helper()
	db, err := Open(store(), opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	SchemaVersion(db, version)
	register(db)
	return db, db.Migrate(context.Background())
}

func mussAnlage(t *testing.T, store func() Driver, version int, register func(db *DB), opts ...OpenOption) *DB {
	t.Helper()
	db, err := anlage(t, store, version, register, opts...)
	if err != nil {
		t.Fatalf("Migrate v%d: %v", version, err)
	}
	return db
}

func einMandant(ctx context.Context) context.Context { return WithTenant(ctx, SingleTenant) }
