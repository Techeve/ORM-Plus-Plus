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
	// catalogLagWait: so lange darf ein YugabyteDB-Knoten brauchen, bis er eine
	// Schemaänderung kennt. Unter Last sind das mehrere Sekunden.
	catalogLagWait = 15 * time.Second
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

// isCatalogLag: Knoten oder Verbindung kennen eine Schemaänderung noch nicht.
func isCatalogLag(err error) bool {
	var pgErr *pgconn.PgError
	return isRetryable(err) && errors.As(err, &pgErr) &&
		(strings.Contains(pgErr.Message, "MISMATCHED_SCHEMA") || strings.Contains(pgErr.Message, "schema version mismatch"))
}

// isStalePlan: Die Verbindung hat die Anweisung noch für den früheren Spaltentyp
// vorbereitet, eine andere Instanz hat ihn geändert. Ausgeführt ist nichts, und
// pgx verwirft die Vorbereitung mit dem Fehler.
func isStalePlan(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "42804" ||
		pgErr.Code == "0A000" && strings.Contains(pgErr.Message, "cached plan"))
}

// retryConflicts führt op aus und wiederholt es bei Konfliktabbrüchen mit
// wachsender Wartezeit samt Jitter (gleichzeitige Verlierer sollen nicht im
// Gleichschritt erneut kollidieren). Ein beendeter Kontext bricht sofort ab.
func retryConflicts(ctx context.Context, op func() error) error {
	start := time.Now()
	wait := retryBackoff
	for attempt := 1; ; attempt++ {
		err := op()
		if err == nil || !isRetryable(err) && !isStalePlan(err) {
			return err
		}
		if attempt >= retryAttempts && (!isCatalogLag(err) || time.Since(start) >= catalogLagWait) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait/2 + rand.N(wait/2+1)):
		}
		wait = min(2*wait, retryBackoffMax)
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

// readCatalog liest eine Katalogabfrage vollständig. YugabyteDB bricht sie bei
// fremder DDL auch nach der ersten Zeile ab, dann beginnt das Lesen von vorn. In
// einer Transaktion geht das nicht: Der Abbruch beendet sie, Tx wiederholt sie ganz.
func readCatalog[T any](ctx context.Context, q queryer, scan func(*sql.Rows) (T, error), query string, args ...any) (out []T, err error) {
	read := func() (err error) {
		out, err = readRows(ctx, q, scan, query, args...)
		return err
	}
	if boundToTx(q) {
		err = read()
	} else {
		err = retryConflicts(ctx, read)
	}
	return out, err
}

func boundToTx(q queryer) bool {
	d, ok := q.(dialq)
	if !ok {
		return false
	}
	_, ok = d.q.(*sql.Tx)
	return ok
}

func readRows[T any](ctx context.Context, q queryer, scan func(*sql.Rows) (T, error), query string, args ...any) ([]T, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		row, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func scanString(rows *sql.Rows) (s string, err error) {
	err = rows.Scan(&s)
	return s, err
}
