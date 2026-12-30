package orm

import (
	"context"
	"strings"
	"testing"
)

// nlTriggerStand: Name und Identität aller Nachlauf-Trigger.
func nlTriggerStand(t *testing.T, db *DB) string {
	t.Helper()
	query := `SELECT name || ':' || rowid FROM sqlite_master WHERE type = 'trigger' ORDER BY name`
	if db.dial.name() != "sqlite" {
		query = `SELECT t.tgname || ':' || t.oid::text FROM pg_trigger t
			JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = current_schema() AND NOT t.tgisinternal ORDER BY 1`
	}
	stand, err := queryStrings(context.Background(), db.q(), query, nil)
	mussOk(t, err)
	return strings.Join(stand, " ")
}

// Ein Neuanlegen ließe eine Lücke, in der Änderungen der alten Generation fehlen.
func TestTriggerBleibenBeimNeustartStehen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	mussStarten(t, store, kundenGen1())
	erste := mussStarten(t, store, kundenGen2())
	vorher := nlTriggerStand(t, erste)

	mussStarten(t, store, kundenGen2())

	if nachher := nlTriggerStand(t, erste); vorher == "" || nachher != vorher {
		t.Fatalf("Trigger neu angelegt: %q, vorher %q", nachher, vorher)
	}
}

func TestTriggerWerdenNachgefuehrt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	neu := mussStarten(t, store, kundenGen2())
	veraltet := []string{
		`DROP TRIGGER "ormpp_dw_customer_ins"`,
		`CREATE TRIGGER "ormpp_dw_customer_ins" AFTER INSERT ON "customer" BEGIN SELECT 1; END`,
	}
	if neu.dial.name() != "sqlite" {
		veraltet = []string{`CREATE OR REPLACE FUNCTION "ormpp_dw_customer"() RETURNS trigger
			AS $x$ BEGIN RETURN NULL; END $x$ LANGUAGE plpgsql`}
	}
	for _, stmt := range veraltet {
		_, err := neu.q().ExecContext(bg, stmt)
		mussOk(t, err)
	}

	neu = mussStarten(t, store, kundenGen2())
	c := &Customer{Name: "Cesar"}
	mussEinfuegen(t, alt, ctx, c)
	mussOk(t, neu.drainDualWrite(bg, func() bool { return true }))

	mussLesen[Account](t, neu, ctx, c.ID)
}
