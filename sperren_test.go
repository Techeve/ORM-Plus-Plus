package orm

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// Nur "nicht unterstützt" schaltet die Advisory-Sperren ab. Eine Störung wird
// wiederholt und verhindert sonst den Start.
func TestProbeAufAdvisorySperren(t *testing.T) {
	t.Parallel()
	stoerung := pgFehler("57P01")
	for name, c := range map[string]struct {
		antworten               []error // die letzte wiederholt sich
		verfuegbar, startfehler bool
	}{
		"vorhanden":          {antworten: []error{nil}, verfuegbar: true},
		"nicht unterstützt":  {antworten: []error{pgFehler("0A000")}},
		"ältere YugabyteDB":  {antworten: []error{&pgconn.PgError{Code: "XX000", Message: "advisory locks are not yet implemented"}}},
		"kurze Störung":      {antworten: []error{stoerung, errors.New("connection reset"), nil}, verfuegbar: true},
		"anhaltende Störung": {antworten: []error{stoerung}, startfehler: true},
	} {
		calls := 0
		got, err := probeAdvisory(context.Background(), func(context.Context) error {
			calls++
			return c.antworten[min(calls, len(c.antworten))-1]
		})
		if got != c.verfuegbar || (err != nil) != c.startfehler {
			t.Errorf("%s: %v, %v nach %d Versuchen", name, got, err, calls)
		}
	}
}

// Hält jemand die Sperre der Probe, wartet Open nicht darauf und behält die
// Sperren eingeschaltet.
func TestProbeWartetNichtAufDieSperre(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	halter, err := Open(store())
	if err != nil {
		t.Fatal(err)
	}
	defer halter.Close()
	if halter.dial.partitionClause() == "" || !halter.dial.serializesAppends() {
		t.Skip("ohne Advisory-Sperren gibt es nichts zu proben")
	}
	err = halter.Tx(context.Background(), func(tx Tx) error {
		if _, err := tx.q().ExecContext(context.Background(), `SELECT pg_advisory_xact_lock(0)`); err != nil {
			return err
		}
		db, err := Open(store())
		if err != nil {
			return err
		}
		defer db.Close()
		if !db.dial.serializesAppends() {
			t.Error("Advisory-Sperren abgeschaltet")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
