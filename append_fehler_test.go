package orm

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"modernc.org/sqlite"
)

// Append meldet, was die Datenbank abweist, mit denselben Fehlern wie CRUD.

func kontoDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Konto](db, EventSourced(), Events(E[KontoEroeffnet]("konto.eroeffnet"), E[KontoBelastet]("konto.belastet")))
	mussOk(t, db.Migrate(context.Background()))
	return db, WithTenant(context.Background(), SingleTenant)
}

func mussDoppeltSein(t *testing.T, weg string, err error) {
	t.Helper()
	var pg *pgconn.PgError
	var lite *sqlite.Error
	if !errors.Is(err, ErrUniqueConflict) || !errors.As(err, &pg) && !errors.As(err, &lite) {
		t.Errorf("%s: %v, erwartet ErrUniqueConflict samt Treiberfehler", weg, err)
	}
}

func TestAppendMeldetVergebenenWert(t *testing.T) {
	t.Parallel()
	db, ctx := kontoDB(t)
	_, err := New[Konto](db).Append(ctx, KontoEroeffnet{Name: "a"})
	mussOk(t, err)

	_, err = New[Konto](db).Append(ctx, KontoEroeffnet{Name: "a"})
	mussDoppeltSein(t, "einzeln", err)
	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		_, err := New[Konto](tx).Append(ctx, KontoEroeffnet{Name: "a"})
		mussDoppeltSein(t, "in Tx", err)
		return nil
	}))
}

// gemeinsam startet die Appends so, dass alle nach dem ersten in derselben
// Transaktion landen. vorher läuft, solange sie noch nicht begonnen hat.
func gemeinsam(t *testing.T, db *DB, ctx context.Context, m *model, geo string, vorher func(), appends ...func() error) []error {
	t.Helper()
	if !db.writesInBulk() || !db.dial.serializesAppends() {
		t.Skip("braucht gebündeltes Schreiben und Advisory-Sperren")
	}
	q := db.appendQueue(m, geo)
	errs := make([]error, len(appends))
	var wg sync.WaitGroup
	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		if err := db.dial.lockGeoSeq(ctx, tx.q(), esEventsTable(m), geo); err != nil {
			return err
		}
		for i, run := range appends {
			wg.Go(func() { errs[i] = run() })
			warteAufSchlange(t, q, i)
		}
		vorher()
		return nil
	}))
	wg.Wait()
	return errs
}

// warteAufSchlange wartet, bis die Schlange läuft und n Appends anstehen.
func warteAufSchlange(t *testing.T, q *appendQueue, n int) {
	t.Helper()
	frist := time.After(10 * time.Second)
	for {
		q.mu.Lock()
		bereit := q.running && len(q.waiting) == n
		q.mu.Unlock()
		if bereit {
			return
		}
		select {
		case <-frist:
			t.Errorf("Append %d steht nicht an", n+1)
			return
		case <-time.After(time.Millisecond):
		}
	}
}

func TestAppendGemeinsamMeldetNurDenVergebenenWert(t *testing.T) {
	t.Parallel()
	db, ctx := kontoDB(t)
	_, err := New[Konto](db).Append(ctx, KontoEroeffnet{Name: "a"})
	mussOk(t, err)

	anlegen := func(name string) func() error {
		return func() error {
			_, err := New[Konto](db).Append(ctx, KontoEroeffnet{Name: name})
			return err
		}
	}
	errs := gemeinsam(t, db, ctx, modelVon[Konto](db), "local", func() {},
		anlegen("b"), anlegen("c"), anlegen("a"), anlegen("d"))
	mussDoppeltSein(t, "gemeinsam", errs[2])
	mussOk(t, errors.Join(errs[0], errs[1], errs[3]))
}

// Ein verletzter Fremdschlüssel ist ein ungültiger Verweis. Read-Models tragen
// nur den auf den Mandanten; den kann eine andere Instanz entfernt haben.
func TestAppendFehlerFremdschluessel(t *testing.T) {
	t.Parallel()
	db, _ := kontoDB(t)
	tenant := neuerTenant(t, db, "weg")
	mussOk(t, db.tenants.verify(context.Background(), tenant))
	_, err := db.q().ExecContext(context.Background(), `DELETE FROM ormpp_tenants WHERE tenant_id = ?`, tenant.String())
	mussOk(t, err)

	_, err = New[Konto](db).Append(WithTenant(context.Background(), tenant), KontoEroeffnet{Name: "a"})
	if !errors.Is(err, ErrInvalidReference) {
		t.Errorf("%v, erwartet ErrInvalidReference", err)
	}
}

// Kollisionen im Event-Log sind kein vergebener Wert: Dieselbe Version ist ein
// Versionskonflikt, dieselbe Sequenz bleibt der Fehler zum Wiederholen.
func TestAppendFehlerImEventLog(t *testing.T) {
	t.Parallel()
	for name, regionen := range map[string][]RegionDecl{"eine Region": nil, "Partitionen": syncRegionen} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := syncDB(t, newTestStore(t), regionen, func(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) })
			ctx := WithTenant(context.Background(), SingleTenant)
			if regionen != nil {
				ctx = WithGeo(ctx, "eu-central")
			}
			_, err := New[Ticket](db).Append(ctx, TicketOpened{Title: "x"})
			mussOk(t, err)
			kopie := func(aggregat, seq string) error {
				_, err := db.q().ExecContext(ctx, `INSERT INTO ticket_events
					(aggregate_id, aggregate_seq, geo, seq, event_id, occurred_at, type_id, data, tenant_id)
					SELECT `+aggregat+`, aggregate_seq, geo, `+seq+`, event_id, occurred_at, type_id, data, tenant_id FROM ticket_events`)
				return classifyAppendErr(err, "ticket_events")
			}
			if err := kopie("aggregate_id", "seq + 1"); !errors.Is(err, ErrVersionConflict) || errors.Is(err, ErrUniqueConflict) {
				t.Errorf("gleiche Version: %v", err)
			}
			err = kopie("'anderes'", "seq")
			if !isSeqCollision(err, "ticket_events") || errors.Is(err, ErrUniqueConflict) || errors.Is(err, ErrVersionConflict) {
				t.Errorf("gleiche Sequenz: %v", err)
			}
		})
	}
}
