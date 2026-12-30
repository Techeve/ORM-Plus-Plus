package orm

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// fremdeForm ersetzt den unique-Index von anmeldung durch einen gleichnamigen anderer Art.
func fremdeForm(t *testing.T, store func() Driver, zusatz string) {
	t.Helper()
	db := mussAnlage(t, store, 1, registerAnmeldung)
	waitIndexes(t, db)
	for _, stmt := range []string{
		fmt.Sprintf("DROP INDEX %q", "ux_anmeldung_login"),
		fmt.Sprintf("CREATE UNIQUE INDEX %q ON anmeldung (tenant_id, login) %s", "ux_anmeldung_login", zusatz),
	} {
		if _, err := db.q().ExecContext(context.Background(), stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	db.Close()
}

func zweimalAnmelden(t *testing.T, db *DB) error {
	t.Helper()
	ctx := einMandant(context.Background())
	if err := Repo[Anmeldung](db).Insert(ctx, &Anmeldung{Login: "gesperrt"}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	return Repo[Anmeldung](db).Insert(ctx, &Anmeldung{Login: "gesperrt"})
}

func TestTeilindexGiltNichtAlsEindeutigkeit(t *testing.T) {
	t.Parallel()
	for name, version := range map[string]int{"gleiche Version": 1, "neue Version": 2} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			fremdeForm(t, store, "WHERE login <> 'gesperrt'")
			db := mussAnlage(t, store, version, registerAnmeldung)
			// Eine neue Version baut vor dem Ende von Migrate, sonst holt es der Abgleich nach.
			if version == 1 {
				waitIndexes(t, db)
			}
			if err := zweimalAnmelden(t, db); !errors.Is(err, ErrUniqueConflict) {
				t.Fatalf("zweite Anmeldung: %v, erwartet ErrUniqueConflict", err)
			}
		})
	}
}

func TestIndexMitGleichenLeerwertenWirdErsetzt(t *testing.T) {
	t.Parallel()
	brauchtServer(t)
	store := newTestStore(t)
	fremdeForm(t, store, "NULLS NOT DISTINCT")
	db := mussAnlage(t, store, 1, registerAnmeldung)
	waitIndexes(t, db)
	var gleich bool
	err := db.q().QueryRowContext(context.Background(), `SELECT x.indnullsnotdistinct FROM pg_index x
		WHERE x.indexrelid = to_regclass('ux_anmeldung_login')`).Scan(&gleich)
	if err != nil || gleich {
		t.Fatalf("NULLS NOT DISTINCT: %t, %v", gleich, err)
	}
}
