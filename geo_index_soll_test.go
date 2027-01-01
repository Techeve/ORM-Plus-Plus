package orm

import (
	"context"
	"slices"
	"testing"
	"time"
)

// Der Abgleich der Indizes richtet sich nach der Ablage, die die Tabelle gerade hat.

func geoKonto(eindeutig bool) func(db *DB) {
	if eindeutig {
		return func(db *DB) {
			type GeoKonto struct {
				ID    ID     `orm:"pk"`
				Login string `orm:"unique"`
			}
			Register[GeoKonto](db, CRUD())
		}
	}
	return func(db *DB) {
		type GeoKonto struct {
			ID    ID `orm:"pk"`
			Login string
		}
		Register[GeoKonto](db, CRUD())
	}
}

func TestIndexSollFolgtDerAblage(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	oeffnen := func(eindeutig bool) *DB {
		db, err := Open(store())
		mussOk(t, err)
		t.Cleanup(func() { db.Close() })
		db.indexRetry = 200 * time.Millisecond
		geoKonto(eindeutig)(db)
		Topology(db, umbauRegionen...)
		mussOk(t, db.Migrate(bg))
		return db
	}
	alt := oeffnen(false)
	if !partitioniert(alt) {
		t.Skip("braucht Partitionen")
	}
	for _, id := range []string{"a", "b"} { // Dubletten halten den Aufbau auf
		mustExec(t, alt, `INSERT INTO geo_konto (id, login, tenant_id, geo) VALUES (?, 'doppelt', ?, 'na')`,
			id, SingleTenant.String())
	}
	db := oeffnen(true)
	bis(t, "Aufbau scheitert", func() bool { return indexHealth(t, db).Err != "" })

	// Ein Umbau legt die Tabelle inzwischen ohne Partitionen ab.
	weiter := haltAbgleichAn(t, db)
	for _, stmt := range []string{
		`CREATE TABLE geo_konto_flach (LIKE geo_konto INCLUDING DEFAULTS)`,
		`INSERT INTO geo_konto_flach SELECT * FROM geo_konto WHERE id = 'a'`,
		`DROP TABLE geo_konto`,
		`ALTER TABLE geo_konto_flach RENAME TO geo_konto`,
		`ALTER TABLE geo_konto ADD PRIMARY KEY (id)`,
	} {
		mustExec(t, alt, stmt)
	}
	weiter()
	// Auf den Katalog warten, nicht auf Health: Zwischen Aufbau und Nachprüfung
	// vergleicht Health noch mit dem alten Soll.
	bis(t, "Login ist über alle Regionen eindeutig", func() bool {
		global := false
		for _, ix := range catalog(t, db) {
			if !ix.unique || !slices.Contains(ix.cols, "login") {
				continue
			}
			if slices.Contains(ix.cols, "geo") {
				return false
			}
			global = true
		}
		return global
	})
	waitIndexes(t, db)
}

// haltAbgleichAn hält den Abgleich an, nachdem er sein Soll bestimmt hat und
// bevor er baut: Er wartet auf die Lease, die hier eine offene Transaktion hält.
func haltAbgleichAn(t *testing.T, db *DB) (weiter func()) {
	t.Helper()
	if db.dial.name() != "postgres" {
		return func() {} // YugabyteDB meldet über pg_blocking_pids nicht, wer wartet
	}
	tx, err := db.sql.BeginTx(context.Background(), nil)
	mussOk(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	var pid int
	mussOk(t, tx.QueryRow(`SELECT pg_backend_pid()`).Scan(&pid))
	_, err = tx.Exec(`INSERT INTO ormpp_leases (name, holder, fencing_token, expires_at) VALUES ($1, 'test', 1, '')
		ON CONFLICT (name) DO UPDATE SET fencing_token = ormpp_leases.fencing_token`, indexLease)
	mussOk(t, err)
	bis(t, "Abgleich wartet auf die Lease", func() bool {
		n := 0
		mussOk(t, db.q().QueryRowContext(context.Background(),
			`SELECT COUNT(*) FROM pg_stat_activity WHERE ? = ANY(pg_blocking_pids(pid))`, pid).Scan(&n))
		return n > 0
	})
	return func() { mussOk(t, tx.Rollback()) }
}
