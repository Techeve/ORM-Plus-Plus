package orm

import (
	"context"
	"testing"
	"time"
)

// Instanzregister aufräumen: jeder Prozessstart legt eine Zeile
// in ormpp_instances an; ohne Aufräumen wächst die Tabelle ohne Ende.

func instanzZeilen(t *testing.T, db *DB) int {
	t.Helper()
	var n int
	if err := db.q().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM ormpp_instances`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func alteInstanzen(t *testing.T, db *DB, n int, age time.Duration) {
	t.Helper()
	beat := nowUTC().Add(-age).Format(time.RFC3339Nano)
	started := nowUTC().Add(-age - time.Hour).Format(time.RFC3339Nano)
	for range n {
		if _, err := db.q().ExecContext(context.Background(), `
			INSERT INTO ormpp_instances (instance_id, hostname, geo, migration_role, app_version, schema_version, started_at, last_heartbeat)
			VALUES (?, 'alt', 'local', 0, '', 1, ?, ?)`, NewID().String(), started, beat); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAbgelaufeneInstanzzeilenWerdenEntfernt(t *testing.T) {
	t.Parallel()
	db, _ := testDB(t)
	alteInstanzen(t, db, 3, 48*time.Hour)   // seit Tagen tot
	alteInstanzen(t, db, 2, 10*time.Minute) // gerade erst verstummt: bleibt
	alteInstanzen(t, db, 1, 2*instanceTTL)  // jünger als die Aufbewahrung: bleibt
	if err := db.pruneInstances(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Die eigene Instanz, die 2 + 1 jungen und nicht die 3 alten.
	if n := instanzZeilen(t, db); n != 1+2+1 {
		t.Fatalf("Instanzzeilen = %d, erwartet 4", n)
	}
}

func TestInstanzenWerdenInStapelnEntfernt(t *testing.T) {
	t.Parallel()
	db, _ := testDB(t)
	alteInstanzen(t, db, instancePruneBatch+50, 48*time.Hour)
	n, err := db.pruneInstancesBatch(context.Background())
	if err != nil || n != instancePruneBatch {
		t.Fatalf("erster Stapel: %d (%v), erwartet %d", n, err, instancePruneBatch)
	}
	if err := db.pruneInstances(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := instanzZeilen(t, db); n != 1 {
		t.Fatalf("Instanzzeilen = %d, erwartet nur die eigene", n)
	}
}

// Ein Neustart räumt auf, ohne die lebende Nachbarinstanz anzufassen.
func TestStartRaeumtAbgelaufeneInstanzenAuf(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	open := func() *DB {
		db, err := Open(store())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		Register[Note](db, CRUD())
		if err := db.Migrate(context.Background()); err != nil {
			t.Fatal(err)
		}
		return db
	}
	a := open()
	alteInstanzen(t, a, 10, 72*time.Hour)
	b := open()
	if n := instanzZeilen(t, b); n != 2 { // a und b
		t.Fatalf("Instanzzeilen nach dem Start = %d, erwartet 2", n)
	}
}
