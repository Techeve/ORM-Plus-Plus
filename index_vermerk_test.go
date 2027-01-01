package orm

import (
	"context"
	"testing"
)

// Sind die Suchwerte umgestellt, kehrt keine Instanz mehr zum alten Format zurück.

func TestUmgestellteSuchwerteBleibenImNeuenFormat(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "a@example.org"})
	instanzMitFormat(t, db, formatReadsLookupKey-1)
	mussOk(t, db.heartbeat(context.Background()))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "b", Mail: "b@example.org"})
	erwarteFormate(t, db, 0, 2)
	erwarteDublette(t, Repo[Abo](db).Insert(einzeln, &Abo{Owner: "c", Mail: "A@example.org"}))
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "d", Mail: "d@example.org"})
	erwarteFormate(t, db, 0, 3)
}

// Ein Eintrag mit einem Lebenszeichen aus der Zukunft stammt von keiner laufenden Instanz.
func TestLebenszeichenAusDerZukunftZaehltNicht(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := aboStart(t, store, schluesselbund("k1"))
	alteInstanz(t, db)
	mustExec(t, db, `UPDATE ormpp_instances SET last_heartbeat = '2999-01-01T00:00:00.000000000Z' WHERE instance_id = 'alt'`)
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "a@example.org"})
	erwarteFormate(t, db, 0, 1)
}
