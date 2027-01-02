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

// Beide Tabellennamen sind in den ersten 54 Byte gleich.
type KundenstammdatenDerNiederlassungenInRegionNordwestA struct {
	ID   ID `orm:"pk"`
	Name string
}
type KundenstammdatenDerNiederlassungenInRegionNordwestB struct {
	ID   ID `orm:"pk"`
	Name string
}
type KundenstammdatenDerNiederlassungenInRegionNordwestAV1 struct {
	ID   ID `orm:"pk"`
	Name string
}
type KundenstammdatenDerNiederlassungenInRegionNordwestBV1 struct {
	ID   ID `orm:"pk"`
	Name string
}
type NordwestA struct {
	ID   ID `orm:"pk"`
	Name string
}
type NordwestB struct {
	ID   ID `orm:"pk"`
	Name string
}

type (
	langA = KundenstammdatenDerNiederlassungenInRegionNordwestA
	langB = KundenstammdatenDerNiederlassungenInRegionNordwestB
)

func zwillingeGen1(db *DB) {
	Register[langA](db, CRUD())
	Register[langB](db, CRUD())
}

func zwillingeGen2(db *DB) {
	Register[NordwestA](db, CRUD())
	Register[NordwestB](db, CRUD())
	SchemaVersion(db, 2)
	MigrationTo(db, 2,
		ReplaceModel[KundenstammdatenDerNiederlassungenInRegionNordwestAV1, NordwestA](
			func(_ context.Context, o KundenstammdatenDerNiederlassungenInRegionNordwestAV1) (NordwestA, error) {
				return NordwestA{Name: o.Name}, nil
			}),
		ReplaceModel[KundenstammdatenDerNiederlassungenInRegionNordwestBV1, NordwestB](
			func(_ context.Context, o KundenstammdatenDerNiederlassungenInRegionNordwestBV1) (NordwestB, error) {
				return NordwestB{Name: o.Name}, nil
			}))
}

func TestNachlaufTrenntTabellenMitLangemGemeinsamemAnfang(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, zwillingeGen1)
	neu := mussStarten(t, store, zwillingeGen2)

	a, b := &langA{Name: "Anton"}, &langB{Name: "Berta"}
	mussEinfuegen(t, alt, ctx, a)
	mussEinfuegen(t, alt, ctx, b)
	mussOk(t, neu.drainDualWrite(bg, func() bool { return true }))

	if got := mussLesen[NordwestA](t, neu, ctx, a.ID); got.Name != "Anton" {
		t.Fatalf("A: %q", got.Name)
	}
	if got := mussLesen[NordwestB](t, neu, ctx, b.ID); got.Name != "Berta" {
		t.Fatalf("B: %q", got.Name)
	}
}

// Frühere Ausgaben legten den Trigger unter dem gekürzten Namen an.
func TestGekuerzterTriggerWirdErsetzt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	mussStarten(t, store, zwillingeGen1)
	neu := mussStarten(t, store, zwillingeGen2)
	if neu.dial.name() == "sqlite" {
		t.Skip("SQLite kürzt keine Namen")
	}
	table := snakeCase("KundenstammdatenDerNiederlassungenInRegionNordwestA")
	alterName := clipName("ormpp_dw_"+table, pgMaxName)
	for _, stmt := range []string{
		`CREATE OR REPLACE FUNCTION "` + alterName + `"() RETURNS trigger
			AS $x$ BEGIN RETURN NULL; END $x$ LANGUAGE plpgsql`,
		`CREATE TRIGGER "` + alterName + `" AFTER INSERT ON "` + table + `"
			FOR EACH ROW EXECUTE FUNCTION "` + alterName + `"()`,
	} {
		_, err := neu.q().ExecContext(bg, stmt)
		mussOk(t, err)
	}

	neu = mussStarten(t, store, zwillingeGen2)

	trigger, err := queryStrings(bg, neu.q(), `SELECT t.tgname::text FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relname = ? AND NOT t.tgisinternal`, []any{table})
	mussOk(t, err)
	if len(trigger) != 1 || trigger[0] != dualWriteFunction(table) {
		t.Fatalf("Trigger: %v", trigger)
	}
}
