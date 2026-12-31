package orm

import (
	"context"
	"strings"
	"testing"
)

// nlWartend liefert die zurückgestellten Einträge als "Schlüssel: Fehler".
func nlWartend(t *testing.T, db *DB) string {
	t.Helper()
	wartend, err := queryStrings(context.Background(), db.q(),
		`SELECT pk || ': ' || last_error FROM ormpp_dualwrite_queue WHERE attempts > 0 ORDER BY pk`, nil)
	mussOk(t, err)
	return strings.Join(wartend, "\n")
}

// Eine versiegelte Quelle wird auch geprüft, wenn das Ziel nur versiegelt.
func TestNachlaufPrueftVersiegelteQuelleBeiSealOnly(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, kundenGen1(Verified()), siegelSchluessel)
	echt, veraendert := &Customer{Name: "echt"}, &Customer{Name: "veraendert"}
	mussEinfuegen(t, alt, einzeln, echt, veraendert)
	setzeSpalte(t, alt, "customer", "street", veraendert.ID, "fremd")

	neu := mussStarten(t, store, kundenGen2(Verified(SealOnly())), siegelSchluessel)

	mussLesen[Account](t, neu, einzeln, echt.ID)
	nlFehlt[Account](t, neu, einzeln, veraendert.ID)
	if wartend := nlWartend(t, neu); !strings.Contains(wartend, veraendert.ID.String()) || !strings.Contains(wartend, ErrIntegrity.Error()) {
		t.Fatalf("Warteschlange: %q", wartend)
	}
}

// Aus einer unversiegelten Quelle wird keine geprüfte Tabelle, bevor SealExisting sie dazu erklärt.
func TestNachlaufUnversiegelteQuelleBleibtUnversiegelt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	alt := mussStarten(t, store, kundenGen1(), siegelSchluessel)
	mussEinfuegen(t, alt, einzeln, &Customer{Name: "a"})
	neu := mussStarten(t, store, kundenGen2(Verified(SealOnly())), siegelSchluessel)
	mussOk(t, alt.Close())
	mussOk(t, neu.FinalizeMigration(bg, 2))
	mussOk(t, neu.Close())

	scharf := func(db *DB) {
		Register[Account](db, CRUD(), Verified())
		SchemaVersion(db, 2)
	}
	_, err := startDB(t, store, scharf, siegelSchluessel)

	mussIntegritaet(t, "nie versiegelt", err)
}
