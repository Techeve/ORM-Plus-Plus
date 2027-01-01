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

// Kurz genug für PostgreSQL, aber zu lang für den Namen eines getauschten Teil-Index.
type LieferantenVertragsverlauf struct {
	Aggregate
	Name string
}

func (v *LieferantenVertragsverlauf) Apply(e Event) error {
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

// doppelteZeile schreibt die Event-Zeilen von table noch einmal, mit um
// addVersion und addSeq verschobenen Nummern, und liefert den Fehler der Datenbank.
func doppelteZeile(q queryer, m *model, addVersion, addSeq int) error {
	cols, _ := logColumns(m)
	werte := strings.Replace(strings.Join(cols, ", "), "aggregate_seq", fmt.Sprintf("aggregate_seq + %d", addVersion), 1)
	_, err := q.ExecContext(context.Background(), fmt.Sprintf(`INSERT INTO %[1]q (%[2]s, seq) SELECT %[3]s, seq + %[4]d FROM %[1]q`,
		esEventsTable(m), strings.Join(cols, ", "), werte, addSeq))
	return err
}

// Zwei Instanzen zugleich: erst die Datenbank lehnt die zweite Zeile ab.
func TestVersionskonfliktBeiLangemTabellennamen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := langNameDB(t)
	mussOk(t, db.Migrate(bg))
	_, err := New[VertragMitEinemUngewoehnlichLangenModellnamenAb](db).Append(WithTenant(bg, SingleTenant), langBenannt{"a"})
	mussOk(t, err)

	m := db.reg.models[reflect.TypeFor[VertragMitEinemUngewoehnlichLangenModellnamenAb]()]
	pruefeKonflikte(t, db, m)
}

// pruefeKonflikte: dieselbe Version ist ein Versionskonflikt, dieselbe laufende
// Nummer ein Fall zum Wiederholen, in eigener wie in fremder Transaktion.
func pruefeKonflikte(t *testing.T, db *DB, m *model) {
	t.Helper()
	bg, log := context.Background(), esEventsTable(m)
	eigene := func(version, seq int) error {
		return db.txOnce(bg, func(tx Tx) error { return doppelteZeile(tx.q(), m, version, seq) })
	}
	fremde := func(version, seq int) (err error) {
		mussOk(t, db.txOnce(bg, func(tx Tx) error {
			err = atomically(bg, tx, func() error { return doppelteZeile(tx.q(), m, version, seq) })
			err = nameTable(bg, tx.q(), err)
			return nil
		}))
		return err
	}
	for name, schreibe := range map[string]func(version, seq int) error{"eigene": eigene, "fremde": fremde} {
		if err := schreibe(0, 1000); !errors.Is(classifyAppendErr(err, log), ErrVersionConflict) || isSeqCollision(err, log) {
			t.Errorf("%s Tx, gleiche Version: %v, erwartet nur ErrVersionConflict", name, err)
		}
		err := schreibe(1000, 0)
		if !isSeqCollision(err, log) || errors.Is(classifyAppendErr(err, log), ErrVersionConflict) ||
			errors.Is(classifyAppendErr(err, log), ErrUniqueConflict) {
			t.Errorf("%s Tx, gleiche laufende Nummer: %v, erwartet nur eine Sequenzkollision", name, err)
		}
	}
}

// Nach dem Tausch eines Index nennt der Teil einer Partition ihre Tabelle nur gekürzt.
func TestKonflikteNachIndextauschInPartition(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[LieferantenVertragsverlauf](db, EventSourced(), Events(E[langBenannt]("lang.benannt")))
	Topology(db, Region("eu-central"), Region("na"))
	mussOk(t, db.Migrate(bg))
	m := db.reg.models[reflect.TypeFor[LieferantenVertragsverlauf]()]
	if !db.partModel(m) {
		t.Skip("braucht Partitionen")
	}
	_, err = New[LieferantenVertragsverlauf](db).Append(WithGeo(WithTenant(bg, SingleTenant), "eu-central"), langBenannt{"a"})
	mussOk(t, err)

	part := geoPartName(esEventsTable(m), "eu-central")
	var index string
	mussOk(t, db.q().QueryRowContext(bg, `SELECT indexname FROM pg_indexes
		WHERE schemaname = current_schema() AND tablename = ? AND indexname NOT LIKE '%pkey%'`, part).Scan(&index))
	kurz := hashedName(part, 38) + "_geo_seq_" + indexHash(index)
	_, err = db.q().ExecContext(bg, fmt.Sprintf(`ALTER INDEX %q RENAME TO %q`, index, kurz))
	mussOk(t, err)
	pruefeKonflikte(t, db, m)
}

// Gekürzt hießen die Partitionen zweier Regionen gleich.
func TestMigrateMeldetZuLangenModellnamen(t *testing.T) {
	t.Parallel()
	err := langNameDB(t, Region("eu"), Region("na")).Migrate(context.Background())
	if err == nil || !strings.Contains(err.Error(), "Modellname zu lang") {
		t.Errorf("Migrate: %v, erwartet einen Hinweis auf den Modellnamen", err)
	}
}
