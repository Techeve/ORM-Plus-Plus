package orm

import (
	"context"
	"testing"
)

// Nach langer Pause hat das Aufräumen die Registerzeile entfernt.
func TestInstanzMeldetSichWiederAn(t *testing.T) {
	t.Parallel()
	db, _ := testDB(t)
	bg := context.Background()
	_, err := db.q().ExecContext(bg, `DELETE FROM ormpp_instances`)
	mussOk(t, err)

	mussOk(t, db.heartbeat(bg))

	var n int
	mussOk(t, db.q().QueryRowContext(bg, `SELECT COUNT(*) FROM ormpp_instances WHERE instance_id = ?`,
		db.instanceID.String()).Scan(&n))
	if n != 1 {
		t.Fatalf("%d Registerzeilen nach dem Lebenszeichen, erwartet 1", n)
	}
}

// Nach einem gescheiterten Migrate läuft das Lebenszeichen weiter und liest die
// Modelle, während die Anwendung Migrate wiederholt.
func TestMigrateWiederholenNebenDemLebenszeichen(t *testing.T) {
	t.Parallel()
	type Postfach struct {
		ID   ID     `orm:"pk"`
		Mail string `orm:"encrypted,lookup,unique"`
	}
	bg := context.Background()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Postfach](db, CRUD()) }, siegelSchluessel)
	stopp, fertig := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(fertig)
		for {
			select {
			case <-stopp:
				return
			default:
				_ = db.heartbeat(bg)
			}
		}
	}()
	for range 3 {
		mussOk(t, db.Migrate(bg))
	}
	close(stopp)
	<-fertig
	mussEinfuegen(t, db, einzelTenant, &Postfach{Mail: "a@b.de"})
}
