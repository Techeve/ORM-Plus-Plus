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
