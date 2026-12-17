package orm

import (
	"context"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

// Verbindungspool und DSN-Parameter.

func pgTestDSN(t *testing.T) string {
	t.Helper()
	if b := os.Getenv("ORMPP_TEST_BACKEND"); b != "postgres" && b != "yugabyte" {
		t.Skip("braucht PostgreSQL oder YugabyteDB")
	}
	return os.Getenv("ORMPP_TEST_DSN")
}

func TestPoolVorgaben(t *testing.T) {
	t.Parallel()
	dsn := pgTestDSN(t)
	db, err := Open(Postgres(dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := db.sql.Stats().MaxOpenConnections; got != poolMaxOpen {
		t.Fatalf("MaxOpenConnections = %d, erwartet %d", got, poolMaxOpen)
	}
	if poolMaxOpen < 30 || poolConnLifetime != 10*time.Minute {
		t.Fatalf("Vorgaben zu knapp: %d offen, Lebensdauer %v", poolMaxOpen, poolConnLifetime)
	}
}

// statement_timeout aus der DSN gilt für jede Verbindung des Pools: pgx
// reicht unbekannte DSN-Parameter als Runtime-Parameter an den Server.
func TestDSNStatementTimeoutGiltImPool(t *testing.T) {
	t.Parallel()
	dsn := pgTestDSN(t)
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	db, err := Open(Postgres(dsn + sep + "statement_timeout=300"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	start := time.Now()
	_, err = db.sql.ExecContext(context.Background(), `SELECT pg_sleep(5)`)
	if err == nil || time.Since(start) > 3*time.Second {
		t.Fatalf("pg_sleep(5) unter statement_timeout=300: err=%v nach %v", err, time.Since(start))
	}
}

// connect_timeout begrenzt den Verbindungsaufbau — auch wenn die Gegenseite
// annimmt und schweigt (Region halb tot). Ohne den Parameter gälte die Frist
// des Pings (10 s).
func TestDSNConnectTimeout(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer func() { _ = c.Close() }() // annehmen und schweigen
		}
	}()
	dsn := "postgres://u:p@" + ln.Addr().String() + "/x?sslmode=disable&connect_timeout=1"
	start := time.Now()
	if _, err := Open(Postgres(dsn)); err == nil {
		t.Fatal("Open gegen einen stummen Server meldet keinen Fehler")
	}
	if d := time.Since(start); d > 4*time.Second {
		t.Fatalf("Open brauchte %v trotz connect_timeout=1", d)
	}
}
