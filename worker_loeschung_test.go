package orm

import (
	"context"
	"testing"
	"time"
)

// Snapshot und Archivkopie, die während der Löschung eines Mandanten laufen,
// schreiben nichts zurück.

// nebenDerLoeschung löscht die Daten eines Mandanten wie Purge, startet work
// daneben und schreibt erst fest, wenn work auf die Löschung wartet oder fertig ist.
func nebenDerLoeschung(t *testing.T, db *DB, tenant ID, work func() error) {
	t.Helper()
	if db.dial.name() == "yugabyte" {
		t.Skip("YugabyteDB meldet über pg_blocking_pids nicht, wer wartet")
	}
	ctx := context.Background()
	done := make(chan error, 1)
	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		wartet := wartetAuf(t, db, tx)
		for _, table := range []string{"ticket", "ticket_events", "ticket_events_archive", "ticket_snapshots"} {
			if _, err := tx.q().ExecContext(ctx, `DELETE FROM `+table+` WHERE tenant_id = ?`, tenant.String()); err != nil {
				return err
			}
		}
		go func() { done <- work() }()
		for frist := time.Now().Add(10 * time.Second); !wartet() && len(done) == 0; time.Sleep(time.Millisecond) {
			if time.Now().After(frist) {
				t.Error("work wartet weder noch ist es fertig")
				break
			}
		}
		return nil
	}))
	mussOk(t, <-done)
}

// wartetAuf meldet, ob jemand auf die Transaktion wartet.
func wartetAuf(t *testing.T, db *DB, tx Tx) func() bool {
	t.Helper()
	if db.dial.name() == "sqlite" {
		vorher := db.sql.Stats().WaitCount // eine Verbindung: Warten zählt der Pool
		return func() bool { return db.sql.Stats().WaitCount > vorher }
	}
	var pid int
	mussOk(t, tx.q().QueryRowContext(context.Background(), `SELECT pg_backend_pid()`).Scan(&pid))
	return func() bool {
		var n int
		mussOk(t, db.q().QueryRowContext(context.Background(),
			`SELECT COUNT(*) FROM pg_stat_activity WHERE ? = ANY(pg_blocking_pids(pid))`, pid).Scan(&n))
		return n > 0
	}
}

// ticketMitSnapshots legt ein Aggregat mit zwei Snapshot-Ständen an.
func ticketMitSnapshots(t *testing.T) (*DB, ID, *Ticket) {
	t.Helper()
	db, _ := esTestDB(t, ticketEvents(), SnapshotEvery(1))
	tenant := neuerTenant(t, db, "A")
	ctx := WithTenant(context.Background(), tenant)
	tk := New[Ticket](db)
	for _, payload := range []any{TicketOpened{Title: "A"}, NoteAdded{Note: "1"}} {
		_, err := tk.Append(ctx, payload)
		mussOk(t, err)
		mussOk(t, db.maybeSnapshot(context.Background(), modelVon[Ticket](db), ""))
	}
	return db, tenant, tk
}

func erwarteNichtsVom(t *testing.T, db *DB, tenant ID, table string) {
	t.Helper()
	var n int
	mussOk(t, db.q().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM `+table+` WHERE tenant_id = ?`, tenant.String()).Scan(&n))
	if n != 0 {
		t.Errorf("%s: %d Zeilen nach der Löschung", table, n)
	}
}

func TestSnapshotNebenLoeschungSchreibtNichtsZurueck(t *testing.T) {
	t.Parallel()
	db, tenant, tk := ticketMitSnapshots(t)
	nebenDerLoeschung(t, db, tenant, func() error {
		return db.snapshotAggregate(context.Background(), modelVon[Ticket](db), tk.ID().String(), tenant, "")
	})
	erwarteNichtsVom(t, db, tenant, "ticket_snapshots")
}

func TestArchivNebenLoeschungSchreibtNichtsZurueck(t *testing.T) {
	t.Parallel()
	db, tenant, _ := ticketMitSnapshots(t)
	projiziere(t, db, "Ticket")
	nebenDerLoeschung(t, db, tenant, func() error {
		return db.maybeArchive(context.Background(), modelVon[Ticket](db), "")
	})
	erwarteNichtsVom(t, db, tenant, "ticket_events_archive")
}
