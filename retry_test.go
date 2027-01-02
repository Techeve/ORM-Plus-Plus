package orm

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Serialisierungsfehler: YugabyteDB meldet Schreibkonflikte als
// SQLSTATE 40001, Deadlocks als 40P01 — beides ist ein Fall für die
// Wiederholung, nicht für den Aufrufer.

func pgFehler(code string) error { return &pgconn.PgError{Code: code, Message: "injiziert"} }

func TestAbbruchDurchIndexUmbauIstWiederholbar(t *testing.T) {
	t.Parallel()
	for msg, want := range map[string]bool{
		"The object 'x.zone_idx' does not exist: OBJECT_NOT_FOUND":                                                        true,
		"LookupByIdRpc(tablet: 6997, num_attempts: 1) failed: Tablet deleted: Table deleted":                              true,
		"The catalog snapshot used for this transaction has been invalidated: expected: 162, got: 161: MISMATCHED_SCHEMA": true,
		"internal error": false,
	} {
		if got := isRetryable(&pgconn.PgError{Code: "XX000", Message: msg}); got != want {
			t.Errorf("%q: %v", msg, got)
		}
	}
}

func TestTxWiederholtBeiSerialisierungsfehler(t *testing.T) {
	t.Parallel()
	for _, code := range []string{"40001", "40P01"} {
		t.Run(code, func(t *testing.T) {
			t.Parallel()
			db, ctx := testDB(t)
			var calls int
			err := db.Tx(ctx, func(tx Tx) error {
				calls++
				if err := Repo[SysConfig](tx).Insert(ctx, &SysConfig{Key: "k", Value: "v"}); err != nil {
					return err
				}
				if calls < 3 {
					return fmt.Errorf("im Rückruf: %w", pgFehler(code))
				}
				return nil
			})
			if err != nil || calls != 3 {
				t.Fatalf("Tx: err=%v, Aufrufe=%d, erwartet 3 ohne Fehler", err, calls)
			}
			// Die abgebrochenen Versuche sind zurückgerollt: genau eine Zeile.
			if n, err := Query[SysConfig](db, ctx).Count(); err != nil || n != 1 {
				t.Fatalf("Zeilen nach Wiederholung = %d (%v)", n, err)
			}
		})
	}
}

func TestTxGibtNachZehnVersuchenAuf(t *testing.T) {
	t.Parallel()
	db, ctx := testDB(t)
	var calls int
	err := db.Tx(ctx, func(Tx) error { calls++; return pgFehler("40001") })
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || calls != 10 {
		t.Fatalf("Tx: err=%v, Aufrufe=%d, erwartet 10 und den Konfliktfehler", err, calls)
	}
}

// Bis ein Knoten eine Schemaänderung kennt, reichen zehn Versuche nicht immer.
func TestWartetAufDenKatalogDesKnotens(t *testing.T) {
	t.Parallel()
	for name, msg := range map[string]string{
		"Katalogstand": "catalog snapshot has been invalidated: MISMATCHED_SCHEMA",
		"Tabellenform": "schema version mismatch for table 000034e1: expected 5, got 4",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var calls int
			err := retryConflicts(t.Context(), func() error {
				if calls++; calls <= retryAttempts+5 {
					return &pgconn.PgError{Code: "40001", Message: msg}
				}
				return nil
			})
			if err != nil {
				t.Errorf("nach %d Aufrufen: %v", calls, err)
			}
		})
	}
}

func TestDublettenBeimIndexbauSindEinKonflikt(t *testing.T) {
	t.Parallel()
	dublette := &pgconn.PgError{Code: "XX000", Message: `ERROR:  duplicate key value violates unique constraint "ixn_1"`}
	if err := constraintErr(dublette, ErrInvalidReference); !errors.Is(err, ErrUniqueConflict) {
		t.Errorf("Dublette: %v, erwartet ErrUniqueConflict", err)
	}
	if err := constraintErr(pgFehler("XX000"), ErrInvalidReference); errors.Is(err, ErrUniqueConflict) {
		t.Errorf("anderer interner Fehler: %v", err)
	}
}

func TestTxWiederholtNurSerialisierungsfehler(t *testing.T) {
	t.Parallel()
	db, ctx := testDB(t)
	for name, fehler := range map[string]error{
		"anderer SQLSTATE":     pgFehler("23505"),
		"nur der Text":         errors.New("ERROR: 40001 serialization failure"),
		"Fachfehler":           ErrNotFound,
		"Tenant unbekannt":     fmt.Errorf("%w: x", ErrUnknownTenant),
		"gewrappt, aber fremd": fmt.Errorf("x: %w", pgFehler("42P01")),
	} {
		var calls int
		err := db.Tx(ctx, func(Tx) error { calls++; return fehler })
		if !errors.Is(err, fehler) || calls != 1 {
			t.Errorf("%s: err=%v, Aufrufe=%d, erwartet genau 1", name, err, calls)
		}
	}
}

func TestTxKontextAbbruchBeendetDieWiederholung(t *testing.T) {
	t.Parallel()
	db, _ := testDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	var calls int
	start := time.Now()
	err := db.Tx(ctx, func(Tx) error {
		calls++
		cancel()
		return pgFehler("40001")
	})
	if !errors.Is(err, context.Canceled) || calls != 1 || time.Since(start) > time.Second {
		t.Fatalf("Tx nach Abbruch: err=%v, Aufrufe=%d, nach %v", err, calls, time.Since(start))
	}
}

// fakeExec zählt Aufrufe und scheitert die ersten n Male.
type fakeExec struct {
	queryer
	calls    atomic.Int32
	failures int32
	code     string
}

func (f *fakeExec) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	if f.calls.Add(1) <= f.failures {
		return nil, pgFehler(f.code)
	}
	return nil, nil
}

func (f *fakeExec) QueryContext(context.Context, string, ...any) (*sql.Rows, error) {
	if f.calls.Add(1) <= f.failures {
		return nil, pgFehler(f.code)
	}
	return nil, nil
}

func TestAbfrageWiederholtBeiKonflikt(t *testing.T) {
	t.Parallel()
	f := &fakeExec{failures: 2, code: "40001"}
	if _, err := (failover{autocommit{f}}).QueryContext(context.Background(), "SELECT 1"); err != nil || f.calls.Load() != 3 {
		t.Fatalf("Query: err=%v, Aufrufe=%d, erwartet 3", err, f.calls.Load())
	}
	g := &fakeExec{failures: 100, code: "42P01"}
	if _, err := (failover{autocommit{g}}).QueryContext(context.Background(), "SELECT 1"); err == nil || g.calls.Load() != 1 {
		t.Fatalf("Query mit Fehler: err=%v, Aufrufe=%d, erwartet 1", err, g.calls.Load())
	}
}

func TestEinzelneAnweisungWiederholtBeiKonflikt(t *testing.T) {
	t.Parallel()
	f := &fakeExec{failures: 2, code: "40001"}
	if _, err := (autocommit{f}).ExecContext(context.Background(), "UPDATE x SET a = 1"); err != nil || f.calls.Load() != 3 {
		t.Fatalf("Exec: err=%v, Aufrufe=%d, erwartet 3", err, f.calls.Load())
	}
	g := &fakeExec{failures: 100, code: "23505"}
	if _, err := (autocommit{g}).ExecContext(context.Background(), "INSERT"); err == nil || g.calls.Load() != 1 {
		t.Fatalf("Exec mit Verletzung: err=%v, Aufrufe=%d, erwartet 1", err, g.calls.Load())
	}
}

// Ein echter Konflikt gegen PostgreSQL/YugabyteDB: zwei Transaktionen auf
// Snapshot-Isolation ändern dieselbe Zeile, die zweite scheitert mit 40001
// und läuft im zweiten Versuch durch.
func TestTxEchterSchreibkonflikt(t *testing.T) {
	if b := os.Getenv("ORMPP_TEST_BACKEND"); b != "postgres" && b != "yugabyte" {
		t.Skip("braucht PostgreSQL oder YugabyteDB")
	}
	t.Parallel()
	db, ctx := testDB(t)
	cfg := &SysConfig{Key: "zaehler", Value: "0"}
	if err := Repo[SysConfig](db).Insert(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	gelesen, weiter := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- db.Tx(ctx, func(tx Tx) error {
			if _, err := tx.q().ExecContext(ctx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
				return err
			}
			if _, err := Repo[SysConfig](tx).Get(ctx, cfg.ID); err != nil { // Snapshot festlegen
				return err
			}
			if calls.Add(1) == 1 {
				close(gelesen)
				<-weiter
			}
			_, err := tx.q().ExecContext(ctx, `UPDATE sys_config SET value = 'B' WHERE id = ?`, cfg.ID.String())
			return err
		})
	}()
	select {
	case <-gelesen:
	case err := <-done:
		t.Fatalf("Tx endete vor dem Konflikt: %v", err)
	}
	if _, err := db.q().ExecContext(ctx, `UPDATE sys_config SET value = 'A' WHERE id = ?`, cfg.ID.String()); err != nil {
		close(weiter)
		t.Fatal(err)
	}
	close(weiter)
	if err := <-done; err != nil {
		t.Fatalf("Tx mit Konflikt: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("Aufrufe = %d, erwartet 2 (Konflikt, Wiederholung)", calls.Load())
	}
}

// abbruchDB liefert eine Zeile und bricht die Abfrage danach ab, bis abbrueche
// verbraucht sind.
type abbruchDB struct {
	abbrueche int32
	abfragen  atomic.Int32
}

func (d *abbruchDB) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *abbruchDB) Driver() driver.Driver                        { return nil }
func (d *abbruchDB) Prepare(string) (driver.Stmt, error)          { return nil, errors.ErrUnsupported }
func (d *abbruchDB) Begin() (driver.Tx, error)                    { return d, nil }
func (d *abbruchDB) Commit() error                                { return nil }
func (d *abbruchDB) Rollback() error                              { return nil }
func (d *abbruchDB) Close() error                                 { return nil }

func (d *abbruchDB) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	zeilen := &abbruchZeilen{werte: []string{"id", "name"}}
	if d.abfragen.Add(1) <= d.abbrueche {
		zeilen.werte, zeilen.ende = zeilen.werte[:1], pgFehler("40001")
	}
	return zeilen, nil
}

type abbruchZeilen struct {
	werte []string
	ende  error
}

func (z *abbruchZeilen) Columns() []string { return []string{"name"} }
func (z *abbruchZeilen) Close() error      { return nil }
func (z *abbruchZeilen) Next(ziel []driver.Value) error {
	if len(z.werte) == 0 {
		return cmp.Or(z.ende, io.EOF)
	}
	ziel[0], z.werte = z.werte[0], z.werte[1:]
	return nil
}

func TestKatalogLesenBeginntNachAbbruchVonVorn(t *testing.T) {
	t.Parallel()
	quelle := &abbruchDB{abbrueche: 2}
	db := sql.OpenDB(quelle)
	defer func() { _ = db.Close() }()
	cols, err := pgDialect{}.tableColumns(dialq{q: autocommit{db}, dial: pgDialect{}}, "akte")
	if err != nil || !slices.Equal(cols, []string{"id", "name"}) {
		t.Fatalf("Spalten = %q (%v), erwartet id und name je einmal", cols, err)
	}
}

// Der Abbruch hat die Transaktion schon beendet, ein zweiter Versuch darin
// verdeckte nur den Grund.
func TestKatalogLesenInTransaktionWiederholtNicht(t *testing.T) {
	t.Parallel()
	quelle := &abbruchDB{abbrueche: 1}
	db := sql.OpenDB(quelle)
	defer func() { _ = db.Close() }()
	tx, err := db.Begin()
	mussOk(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = pgDialect{}.tableColumns(dialq{q: tx, dial: pgDialect{}}, "akte")
	if !isRetryable(err) || quelle.abfragen.Load() != 1 {
		t.Fatalf("err=%v nach %d Abfragen, erwartet den Abbruch nach einer", err, quelle.abfragen.Load())
	}
}

// Offene Verbindungen kennen noch die Anweisungen für den früheren Spaltentyp:
// Ändert ihn eine andere Instanz, merkt die Anwendung davon nichts.
func TestTypwechselDerSpalteImBetrieb(t *testing.T) {
	t.Parallel()
	type Zettel struct {
		ID   ID `orm:"pk"`
		Text string
	}
	store := newTestStore(t)
	setup := func(db *DB) { Register[Zettel](db, CRUD()) }
	db := mussStarten(t, store, setup)
	if db.dial.name() == "sqlite" {
		t.Skip("SQLite kennt keine festen Spaltentypen")
	}
	schreibenUndLesen := func() {
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				z := &Zettel{Text: "text"}
				if err := Repo[Zettel](db).Insert(einzelTenant, z); err != nil {
					t.Errorf("Insert: %v", err)
					return
				}
				if got, err := Repo[Zettel](db).Get(einzelTenant, z.ID); err != nil || got.Text != "text" {
					t.Errorf("Get: %v", err)
				}
				if err := db.Tx(einzelTenant, func(tx Tx) error {
					return Repo[Zettel](tx).Insert(einzelTenant, &Zettel{Text: "in der Tx"})
				}); err != nil {
					t.Errorf("Tx: %v", err)
				}
			})
		}
		wg.Wait()
	}
	schreibenUndLesen()
	mustExec(t, mussStarten(t, store, setup), `ALTER TABLE zettel ALTER COLUMN text TYPE BYTEA USING convert_to(text, 'UTF8')`)
	schreibenUndLesen()
}
