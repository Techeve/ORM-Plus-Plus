package orm

import (
	"context"
	"testing"
	"time"
)

// Schreib- und Lese-Pool müssen bei ":memory:" dieselbe Datenbank sehen, auch
// mitten in einer Transaktion mit veraltetem Tenant-Register.
func TestSQLiteImSpeicher(t *testing.T) {
	t.Parallel()
	open := func() *DB {
		db, err := Open(SQLite(":memory:"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		Register[Note](db, CRUD())
		if err := db.Migrate(context.Background()); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		return db
	}
	db, fremd := open(), open()
	db.Tenants().maxAge = time.Nanosecond

	ctx, cancel := context.WithTimeout(WithTenant(context.Background(), SingleTenant), 5*time.Second)
	defer cancel()
	err := db.Tx(ctx, func(tx Tx) error {
		return Repo[Note](tx).Insert(ctx, &Note{Text: "x"})
	})
	if err != nil {
		t.Fatalf("Insert in Tx: %v", err)
	}
	for _, c := range []struct {
		db   *DB
		want int64
	}{{db, 1}, {fremd, 0}} {
		if n, err := Query[Note](c.db, ctx).Count(); err != nil || n != c.want {
			t.Errorf("Count = %d, %v; erwartet %d", n, err, c.want)
		}
	}
}
