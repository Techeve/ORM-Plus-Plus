package orm

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// Der Name dieses Modells ist so lang, dass PostgreSQL ihn in Indexnamen kürzt.
type VertragMitEinemUngewoehnlichLangenModellnamenAb struct {
	Aggregate
	Name string
}

type langBenannt struct{ Name string }

func (v *VertragMitEinemUngewoehnlichLangenModellnamenAb) Apply(e Event) error {
	if ev, ok := e.Payload.(langBenannt); ok {
		v.Name = ev.Name
	}
	return nil
}

func langNameDB(t *testing.T, regions ...RegionDecl) *DB {
	t.Helper()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[VertragMitEinemUngewoehnlichLangenModellnamenAb](db, EventSourced(), Events(E[langBenannt]("lang.benannt")))
	if len(regions) > 0 {
		Topology(db, regions...)
	}
	return db
}

// Zwei Instanzen zugleich: erst die Datenbank lehnt die zweite Zeile ab.
func TestVersionskonfliktBeiLangemTabellennamen(t *testing.T) {
	t.Parallel()
	db := langNameDB(t)
	mussOk(t, db.Migrate(context.Background()))
	_, err := New[VertragMitEinemUngewoehnlichLangenModellnamenAb](db).
		Append(WithTenant(context.Background(), SingleTenant), langBenannt{"a"})
	mussOk(t, err)

	m := db.reg.models[reflect.TypeFor[VertragMitEinemUngewoehnlichLangenModellnamenAb]()]
	cols, _ := logColumns(m)
	_, err = db.sql.Exec(fmt.Sprintf(`INSERT INTO %[1]q (%[2]s, seq) SELECT %[2]s, seq + 1000 FROM %[1]q`,
		esEventsTable(m), strings.Join(cols, ", ")))
	if err := classifyAppendErr(err, esEventsTable(m)); !errors.Is(err, ErrVersionConflict) {
		t.Errorf("doppelte Zeile im Event-Log: %v, erwartet ErrVersionConflict", err)
	}
}

// Gekürzt hießen die Partitionen zweier Regionen gleich.
func TestMigrateMeldetZuLangenModellnamen(t *testing.T) {
	t.Parallel()
	err := langNameDB(t, Region("eu"), Region("na")).Migrate(context.Background())
	if err == nil || !strings.Contains(err.Error(), "Modellname zu lang") {
		t.Errorf("Migrate: %v, erwartet einen Hinweis auf den Modellnamen", err)
	}
}
