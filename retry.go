package orm

import (
	"context"
	"database/sql"
	"errors"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Konfliktwiederholung. Unter Snapshot-Isolation (YugabyteDB, PostgreSQL
// bei REPEATABLE READ) bricht die Datenbank eine von zwei gleichzeitigen
// Änderungen derselben Zeile mit SQLSTATE 40001 ab, einen Deadlock mit
// 40P01. Beides sagt "noch einmal versuchen" — das übernimmt ORM++, damit
// die Anwendung keinen 500er daraus macht.
const (
	retryAttempts   = 10 // Versuche insgesamt, der erste eingerechnet
	retryBackoff    = 10 * time.Millisecond
	retryBackoffMax = 160 * time.Millisecond
)

// isRetryable erkennt Serialisierungs- und Deadlock-Abbrüche am SQLSTATE
// des Treiberfehlers, nicht am Text. Nur für Zugriffe, die ein gleichzeitiger
// Index-Umbau abbricht, hat YugabyteDB keinen eigenen Code.
func isRetryable(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch pgErr.Code {
	case "40001", "40P01":
		return true
	case "XX000":
		for _, sign := range []string{"OBJECT_NOT_FOUND", "Tablet deleted", "MISMATCHED_SCHEMA"} {
			if strings.Contains(pgErr.Message, sign) {
				return true
			}
		}
	}
	return false
}

// retryConflicts führt op aus und wiederholt es bei Konfliktabbrüchen mit
// wachsender Wartezeit samt Jitter (gleichzeitige Verlierer sollen nicht im
// Gleichschritt erneut kollidieren). Ein beendeter Kontext bricht sofort ab.
func retryConflicts(ctx context.Context, op func() error) error {
	for attempt := 1; ; attempt++ {
		err := op()
		if err == nil || !isRetryable(err) || attempt >= retryAttempts {
			return err
		}
		wait := min(retryBackoff<<(attempt-1), retryBackoffMax)
		wait = wait/2 + rand.N(wait/2+1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// autocommit führt Anweisungen außerhalb einer Transaktion aus und wiederholt
// sie bei Konfliktabbrüchen. Eine einzelne Anweisung ist von selbst atomar, die
// Wiederholung daher immer sicher. YugabyteDB bricht unter gleichzeitiger DDL
// auch Abfragen ab; pgx meldet das vor der ersten Zeile, ein Cursor ist dann
// noch nicht unterwegs.
type autocommit struct{ queryer }

func (a autocommit) ExecContext(ctx ctxType, query string, args ...any) (res sql.Result, err error) {
	err = retryConflicts(ctx, func() (err error) {
		res, err = a.queryer.ExecContext(ctx, query, args...)
		return err
	})
	return res, err
}

func (a autocommit) QueryContext(ctx ctxType, query string, args ...any) (rows *sql.Rows, err error) {
	err = retryConflicts(ctx, func() (err error) {
		rows, err = a.queryer.QueryContext(ctx, query, args...)
		return err
	})
	return rows, err
}

// QueryRowContext: den Fehler trägt die Zeile selbst.
func (a autocommit) QueryRowContext(ctx ctxType, query string, args ...any) (row *sql.Row) {
	_ = retryConflicts(ctx, func() error {
		row = a.queryer.QueryRowContext(ctx, query, args...)
		return row.Err()
	})
	return row
}
