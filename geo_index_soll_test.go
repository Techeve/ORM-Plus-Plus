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
	for _, stmt := range []string{
		`CREATE TABLE geo_konto_flach (LIKE geo_konto INCLUDING DEFAULTS)`,
		`INSERT INTO geo_konto_flach SELECT * FROM geo_konto WHERE id = 'a'`,
		`DROP TABLE geo_konto`,
		`ALTER TABLE geo_konto_flach RENAME TO geo_konto`,
		`ALTER TABLE geo_konto ADD PRIMARY KEY (id)`,
	} {
		mustExec(t, alt, stmt)
	}
	waitIndexes(t, db)
	for name, ix := range catalog(t, db) {
		if ix.unique && slices.Contains(ix.cols, "login") && slices.Contains(ix.cols, "geo") {
			t.Errorf("Index %s gilt nur je Region: %v", name, ix.cols)
		}
	}
}
