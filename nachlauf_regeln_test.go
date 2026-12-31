package orm

import (
	"context"
	"errors"
	"testing"
)

type NlAnmeldung struct {
	ID   ID     `orm:"pk"`
	Mail string `orm:"encrypted,lookup,unique"`
}

func nlAnmeldungGen2(db *DB) {
	Register[NlAnmeldung](db, CRUD())
	SchemaVersion(db, 2)
	MigrationTo(db, 2, ReplaceModel[CustomerV1, NlAnmeldung](func(_ context.Context, old CustomerV1) (NlAnmeldung, error) {
		return NlAnmeldung{Mail: old.City}, nil
	}))
}

// Ein zurückgestellter Wert bleibt auch dann vergeben, wenn die Instanz inzwischen das
// neue Suchwert-Format schreibt.
func TestNachlaufPrueftEindeutigeSuchwerteInBeidenFormaten(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	alt := mussStarten(t, store, kundenGen1(), siegelSchluessel)
	alteInstanz(t, alt)
	neu := mussStarten(t, store, nlAnmeldungGen2, siegelSchluessel)
	mussEinfuegen(t, neu, einzeln, &NlAnmeldung{Mail: "a@b.de"})
	mussEinfuegen(t, alt, einzeln, &Customer{Name: "c", City: "a@b.de"})
	nlNurZurueckgestellt(t, neu, 1)

	alteInstanzEnde(t, alt)
	mussOk(t, neu.heartbeat(bg))

	neu.drainMu.Lock()
	defer neu.drainMu.Unlock()
	if err := neu.catchUp(bg); !errors.Is(err, ErrMigrationPending) {
		t.Fatalf("catchUp: %v, erwartet ErrMigrationPending", err)
	}
	if n, err := Query[NlAnmeldung](neu, einzeln).Count(); err != nil || n != 1 {
		t.Fatalf("%d Anmeldungen (%v), erwartet 1", n, err)
	}
}
