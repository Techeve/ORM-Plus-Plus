package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// Solange eine Instanz mit älterem Schemastand lebt, kann Klartext nachkommen: die Freigabe
// bleibt, bis er umgerechnet ist.

// instanzMitStand trägt eine lebende Instanz eines älteren Schemastands ein.
func instanzMitStand(t *testing.T, db *DB, version int) {
	t.Helper()
	now := nowUTC().Format(timeFormat)
	mustExec(t, db, `INSERT INTO ormpp_instances
		(instance_id, hostname, geo, migration_role, app_version, schema_version, started_at, last_heartbeat, format)
		VALUES ('alt', '', 'local', 0, '', ?, ?, ?, ?)`, version, now, now, currentFormat)
}

// umgestelltNebenAlter stellt Beutel um, während eine Instanz auf Version 1 läuft.
func umgestelltNebenAlter(t *testing.T, store func() Driver) (*DB, []ID) {
	t.Helper()
	ids := beutelAlt(t, store, 3)
	db := mussStarten(t, store, func(db *DB) {
		type Beutel struct {
			ID    ID     `orm:"pk"`
			Fach  string `orm:"required"`
			Code  string
			Daten []byte
			Mail  string
		}
		Register[Beutel](db, CRUD())
	})
	instanzMitStand(t, db, 1)
	mussOk(t, db.Close())
	db, err := beutelNeu(t, store)
	mussOk(t, err)
	return db, ids
}

// klartextNachtragen schreibt wie die alte Instanz in eine umgestellte Zeile.
func klartextNachtragen(t *testing.T, db *DB, id ID) {
	t.Helper()
	setzeRohwert(t, db, "beutel", "code", id.String(), []byte("neuer code"))
	setzeRohwert(t, db, "beutel", "mail", id.String(), []byte("neu@example.org"))
}

func erwarteUmgerechnet(t *testing.T, db *DB, id ID) {
	t.Helper()
	if got := offeneFreigaben(t, db); len(got) != 0 {
		t.Errorf("noch freigegeben: %v", got)
	}
	if strings.Contains(string(rohwert(t, db, "beutel", "code", id.String())), "neuer code") {
		t.Error("Klartext steht noch in der Spalte")
	}
	x, err := Query[Beutel](db, einzelTenant).Where(Eq("Mail", "neu@example.org")).First()
	if err != nil || x.ID != id || x.Code != "neuer code" {
		t.Errorf("Zeile: %+v (%v)", x, err)
	}
}

func TestNachgelaufenerKlartextWirdBeimNaechstenStartUmgerechnet(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := umgestelltNebenAlter(t, store)
	if len(offeneFreigaben(t, db)) == 0 {
		t.Fatal("Freigaben trotz älterer Instanz geschlossen")
	}
	klartextNachtragen(t, db, ids[1])
	mustExec(t, db, `DELETE FROM ormpp_instances WHERE instance_id = 'alt'`)
	mussOk(t, db.Close())
	db, err := beutelNeu(t, store)
	mussOk(t, err)
	erwarteUmgerechnet(t, db, ids[1])
}

func TestFinalizeRechnetNachgelaufenenKlartextUm(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := umgestelltNebenAlter(t, store)
	klartextNachtragen(t, db, ids[1])
	err := db.FinalizeMigration(context.Background(), 2)
	if !errors.Is(err, ErrMigrationPending) {
		t.Fatalf("Finalize neben alter Instanz: %v", err)
	}
	mustExec(t, db, `DELETE FROM ormpp_instances WHERE instance_id = 'alt'`)
	mussOk(t, db.FinalizeMigration(context.Background(), 2))
	erwarteUmgerechnet(t, db, ids[1])
}

// Ein Start neben der älteren Instanz rechnet nichts um und lässt die Freigabe stehen.
func TestFreigabeBleibtSolangeDieAeltereInstanzLebt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := umgestelltNebenAlter(t, store)
	klartextNachtragen(t, db, ids[1])
	mustExec(t, db, `UPDATE ormpp_instances SET last_heartbeat = ? WHERE instance_id = 'alt'`, nowUTC().Format(timeFormat))
	mussOk(t, db.Close())
	db, err := beutelNeu(t, store)
	mussOk(t, err)
	if len(offeneFreigaben(t, db)) == 0 {
		t.Error("Freigaben trotz lebender alter Instanz geschlossen")
	}
}
