package orm

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// Beendet der Server eine Verbindung, merken Lesezugriffe nichts davon.
func TestLesenUeberstehtVerbindungsabbruch(t *testing.T) {
	t.Parallel()
	dsn := pgTestDSN(t)
	db, err := Open(Postgres(dsn + dsnSep(dsn) + "pool_max_conns=1"))
	mussOk(t, err)
	defer db.Close()
	other, err := Open(Postgres(dsn))
	mussOk(t, err)
	defer other.Close()
	ctx := context.Background()

	for _, read := range []func() error{
		func() error {
			var one int
			return db.qr().QueryRowContext(ctx, `SELECT 1`).Scan(&one)
		},
		func() error {
			_, err := queryStrings(ctx, db.qr(), `SELECT 'x'`, nil)
			return err
		},
	} {
		var pid int
		mussOk(t, db.q().QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid))
		_, err := other.q().ExecContext(ctx, `SELECT pg_terminate_backend(?)`, pid)
		mussOk(t, err)
		if err := read(); err != nil {
			t.Fatalf("Lesen nach Verbindungsabbruch: %v", err)
		}
	}
}

func TestConnectionLost(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"kein Fehler":        {nil, false},
		"Server beendet":     {&pgconn.PgError{Code: "57P01"}, true},
		"Verbindungsfehler":  {&pgconn.PgError{Code: "08006"}, true},
		"Netz":               {&net.OpError{Op: "read", Err: errors.New("connection timed out")}, true},
		"abgeschnitten":      {io.ErrUnexpectedEOF, true},
		"Syntaxfehler":       {&pgconn.PgError{Code: "42601"}, false},
		"Abfrage zu lang":    {&pgconn.PgError{Code: "57014"}, false},
		"Kontext abgelaufen": {context.DeadlineExceeded, false},
	} {
		if got := connectionLost(c.err); got != c.want {
			t.Errorf("%s: %v, erwartet %v", name, got, c.want)
		}
	}
}
