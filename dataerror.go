package orm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net"
	"slices"

	"github.com/jackc/pgx/v5/pgconn"
	"modernc.org/sqlite"
)

// dataError markiert Fehler, die am Inhalt einer Zeile liegen.
type dataError struct{ error }

func (e dataError) Unwrap() error { return e.error }

func badRow(err error) error {
	if err == nil {
		return nil
	}
	return dataError{err}
}

// isDataError: liegt es an der Zeile? Dann hilft Wiederholen allein nicht, und
// andere Zeilen sind nicht betroffen.
func isDataError(ctx context.Context, err error) bool {
	if ctx.Err() != nil || isUnavailable(err) {
		return false
	}
	var marked dataError
	rejected := []error{ErrRequiredField, ErrInvalidValue, ErrInvalidReference,
		ErrReferenceInUse, ErrUniqueConflict, ErrIntegrity}
	return errors.As(err, &marked) ||
		slices.ContainsFunc(rejected, func(target error) bool { return errors.Is(err, target) }) ||
		// Daten-, Constraint- und Größenfehler; auf SQLite TOOBIG, CONSTRAINT, MISMATCH.
		hasDBCode(err, []string{"22", "23", "54", "P0"}, []int{18, 19, 20})
}

// isNetworkFault: die Verbindung ist gescheitert. Nicht jeder net.Error ist
// einer, etwa *net.ParseError aus einem Upcaster.
func isNetworkFault(err error) bool {
	var opErr *net.OpError
	var dnsErr *net.DNSError
	var netErr net.Error
	return errors.As(err, &opErr) || errors.As(err, &dnsErr) || errors.As(err, &netErr) && netErr.Timeout()
}

// isUnavailable: Verbindung, Konflikt oder Betrieb der Datenbank.
func isUnavailable(err error) bool {
	var connectErr *pgconn.ConnectError
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) ||
		isNetworkFault(err) || errors.As(err, &connectErr) ||
		// auf SQLite BUSY, LOCKED, IOERR, FULL, CANTOPEN
		hasDBCode(err, []string{"08", "40", "53", "57", "58"}, []int{5, 6, 10, 13, 14})
}

// hasDBCode vergleicht die SQLSTATE-Klasse bzw. den SQLite-Grundcode.
func hasDBCode(err error, pgClasses []string, sqliteCodes []int) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return len(pgErr.Code) > 1 && slices.Contains(pgClasses, pgErr.Code[:2])
	}
	var liteErr *sqlite.Error
	return errors.As(err, &liteErr) && slices.Contains(sqliteCodes, liteErr.Code()&0xff)
}
