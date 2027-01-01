package orm

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

type Anmeldung struct {
	ID    ID     `orm:"pk"`
	Login string `orm:"unique"`
}

func registerAnmeldung(db *DB) {
	Register[Anmeldung](db, CRUD())
	Register[Wimpel](db, EventSourced(), Events(E[WimpelGehisst]("wimpel.gehisst")))
}

// abgebrocheneInstallation: Tabellen stehen, die eindeutigen Indizes und der Schemastand fehlen.
func abgebrocheneInstallation(t *testing.T, store func() Driver) *DB {
	t.Helper()
	db := mussAnlage(t, store, 1, registerAnmeldung)
	waitIndexes(t, db)
	for _, stmt := range []string{
		fmt.Sprintf("DROP INDEX %q", "ux_anmeldung_login"),
		fmt.Sprintf("DROP INDEX %q", "ux_wimpel_events_geo_seq"),
		"DELETE FROM ormpp_schema_state",
	} {
		if _, err := db.q().ExecContext(context.Background(), stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	return db
}

func TestWiederholteErstinstallationLegtIndizesVorDemEndeAn(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	abgebrocheneInstallation(t, store).Close()
	db := mussAnlage(t, store, 1, registerAnmeldung)
	if indexUeber(t, db, "anmeldung", "tenant_id", "login") == "" {
		t.Error("unique-Index fehlt")
	}
	if indexUeber(t, db, "wimpel_events", "geo", "seq") == "" {
		t.Error("Index des Event-Logs fehlt")
	}
}

func TestWiederholteErstinstallationMeldetDubletten(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := abgebrocheneInstallation(t, store)
	ctx := einMandant(context.Background())
	for range 2 {
		if err := Repo[Anmeldung](alt).Insert(ctx, &Anmeldung{Login: "a"}); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	alt.Close()
	if _, err := anlage(t, store, 1, registerAnmeldung); !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("Migrate: %v, erwartet ErrUniqueConflict", err)
	}
}
