package orm

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Fristen für einen verstummten Server (Rechner tot, Netz getrennt). Ohne sie
// hält das Betriebssystem eine Verbindung bis zu 15 Minuten offen, und jeder
// Aufruf darauf wartet mit.
const (
	connectTimeout = 5 * time.Second
	silentTimeout  = 10 * time.Second
)

func newDialer(connect time.Duration) *net.Dialer {
	return &net.Dialer{
		Timeout: connect,
		// Prüft Verbindungen, auf denen gerade nichts zu senden ist.
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: silentTimeout / 2, Interval: silentTimeout / 4, Count: 2},
		Control:         limitUnacknowledged,
	}
}

// failover wiederholt Abfragen, deren Verbindung abriss, auf einer neuen. Nur
// für Lesezugriffe außerhalb einer Transaktion: Bei einem Schreibzugriff ist
// offen, ob er noch ankam.
type failover struct{ queryer }

const failoverAttempts = 3

func (f failover) QueryContext(ctx ctxType, query string, args ...any) (rows *sql.Rows, err error) {
	for range failoverAttempts {
		rows, err = f.queryer.QueryContext(ctx, query, args...)
		if !connectionLost(err) || ctx.Err() != nil {
			break
		}
	}
	return rows, err
}

func (f failover) QueryRowContext(ctx ctxType, query string, args ...any) (row *sql.Row) {
	for range failoverAttempts {
		row = f.queryer.QueryRowContext(ctx, query, args...)
		if !connectionLost(row.Err()) || ctx.Err() != nil {
			break
		}
	}
	return row
}

// connectionLost: Die Verbindung riss ab, oder der Server fährt herunter.
func connectionLost(err error) bool {
	if err == nil {
		return false
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return strings.HasPrefix(pg.Code, "08") || strings.HasPrefix(pg.Code, "57P0")
	}
	var network *net.OpError
	return errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, driver.ErrBadConn)
}
