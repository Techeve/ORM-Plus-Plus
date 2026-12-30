package orm

import (
	"context"
	"strings"
	"testing"
)

func TestSchemaVersionUnterEinsWirdAbgelehnt(t *testing.T) {
	t.Parallel()
	for _, version := range []int{0, -1} {
		_, err := anlage(t, newTestStore(t), version, registerAnmeldung)
		if err == nil || !strings.Contains(err.Error(), "SchemaVersion") {
			t.Errorf("Version %d: %v, erwartet Ablehnung", version, err)
		}
	}
}

// standNull: eine Anlage, die mit SchemaVersion 0 betrieben wurde, mit Dubletten und ohne unique-Index.
func standNull(t *testing.T, store func() Driver) {
	t.Helper()
	db := mussAnlage(t, store, 1, registerAnmeldung)
	waitIndexes(t, db)
	ctx := context.Background()
	for _, stmt := range []string{
		`DROP INDEX "ux_anmeldung_login"`,
		`UPDATE ormpp_schema_state SET schema_version = 0`,
	} {
		if _, err := db.q().ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	for range 2 {
		if err := Repo[Anmeldung](db).Insert(einMandant(ctx), &Anmeldung{Login: "a"}); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	db.Close()
}

func TestStandNullGehtAufVersionEins(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	standNull(t, store)
	db := mussAnlage(t, store, 1, registerAnmeldung)
	st, err := db.readSchemaState(context.Background())
	if err != nil || st.current != 1 {
		t.Fatalf("Stand: %+v, %v", st, err)
	}
	// Dubletten meldet wie bisher der Abgleich.
	bis(t, "Abgleich meldet die Dublette", func() bool { return indexHealth(t, db).Err != "" })
}
