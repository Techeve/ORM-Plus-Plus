package orm

import (
	"context"
	"net"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Verbindungspool und DSN-Parameter.

func pgTestDSN(t *testing.T) string {
	t.Helper()
	if b := os.Getenv("ORMPP_TEST_BACKEND"); b != "postgres" && b != "yugabyte" {
		t.Skip("braucht PostgreSQL oder YugabyteDB")
	}
	dsn := os.Getenv("ORMPP_TEST_DSN")
	mussOk(t, warteAufBackend(dsn))
	return dsn
}

func TestPoolVorgaben(t *testing.T) {
	t.Parallel()
	const dsn = "postgres://u@h/x"
	for query, want := range map[string]struct {
		conns    int32
		lifetime time.Duration
	}{
		"":                           {poolMaxOpen, poolConnLifetime},
		"?pool_max_conns=120":        {120, poolConnLifetime},
		"?pool_max_conn_lifetime=1h": {poolMaxOpen, time.Hour},
	} {
		cfg, err := pgDriver{dsn: dsn + query}.poolConfig()
		if err != nil {
			t.Fatalf("%q: %v", query, err)
		}
		if cfg.MaxConns != want.conns || cfg.MaxConnLifetime != want.lifetime || cfg.MaxConnIdleTime != poolIdleTime {
			t.Errorf("%q: %d Verbindungen, Lebensdauer %v, Leerlauf %v", query, cfg.MaxConns, cfg.MaxConnLifetime, cfg.MaxConnIdleTime)
		}
	}
	if cfg, err := (pgDriver{dsn: "host=h user=u pool_max_conns = 7 connect_timeout = 2"}).poolConfig(); err != nil ||
		cfg.MaxConns != 7 || cfg.ConnConfig.ConnectTimeout != 2*time.Second {
		t.Errorf("DSN mit Leerzeichen: %+v (%v)", cfg, err)
	}
	if _, err := (pgDriver{dsn: dsn + "?pool_max_conns=0"}).poolConfig(); err == nil {
		t.Error("pool_max_conns=0 angenommen")
	}
	if poolMaxOpen < 30 || poolConnLifetime != 10*time.Minute {
		t.Fatalf("Vorgaben zu knapp: %d offen, Lebensdauer %v", poolMaxOpen, poolConnLifetime)
	}
}

// Wer zuerst wartet, bekommt zuerst eine Verbindung.
func TestPoolBedientDerReiheNach(t *testing.T) {
	t.Parallel()
	dsn := pgTestDSN(t)
	db, err := Open(Postgres(dsn + dsnSep(dsn) + "pool_max_conns=1"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	held, err := db.sql.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const waiting = 20
	order := make(chan int, waiting)
	for i := range waiting {
		go func() {
			conn, err := db.sql.Conn(ctx)
			order <- i // vor der Rückgabe, sonst meldet sich der Nächste womöglich früher
			if err == nil {
				_ = conn.Close()
			}
		}()
		for poolWaiters(t.Name()) < i+1 {
			time.Sleep(time.Millisecond)
		}
	}
	_ = held.Close()
	for i := range waiting {
		if got := <-order; got != i {
			t.Fatalf("Platz %d ging an Aufruf %d", i, got)
		}
	}
}

// poolWaiters zählt die Goroutinen des Tests, die im Pool in der Schlange
// stehen. Der Pool nennt die Zahl nicht, und die Zähler von database/sql
// steigen schon, bevor sich ein Aufruf anstellt.
func poolWaiters(test string) int {
	buf := make([]byte, 8<<20)
	n := 0
	for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		state, _, _ := strings.Cut(g, "\n")
		if strings.Contains(state, "[select") && strings.Contains(g, "semaphore.(*Weighted).Acquire") && strings.Contains(g, "."+test+" in goroutine") {
			n++
		}
	}
	return n
}

// Close hängt nicht an einer Verbindung, die jemand noch hält.
func TestPoolCloseMitBelegterVerbindung(t *testing.T) {
	t.Parallel()
	sdb, err := pgDriver{dsn: pgTestDSN(t)}.open()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Conn(context.Background()); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_ = sdb.Close()
	if d := time.Since(start); d > poolCloseWait+3*time.Second {
		t.Fatalf("Close brauchte %v", d)
	}
}

func dsnSep(dsn string) string {
	if strings.Contains(dsn, "?") {
		return "&"
	}
	return "?"
}

// statement_timeout aus der DSN gilt für jede Verbindung des Pools: pgx
// reicht unbekannte DSN-Parameter als Runtime-Parameter an den Server.
func TestDSNStatementTimeoutGiltImPool(t *testing.T) {
	t.Parallel()
	dsn := pgTestDSN(t)
	db, err := Open(Postgres(dsn + dsnSep(dsn) + "statement_timeout=300"))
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

// Neue Verbindungen beginnen reihum bei jedem Server der DSN, und je Server
// bleibt TLS vor unverschlüsselt.
func TestVerbindungenVerteilenSichAufServer(t *testing.T) {
	t.Parallel()
	cfg, err := pgx.ParseConfig("postgres://u@a:1,b:2,c:3/x?sslmode=prefer")
	if err != nil {
		t.Fatal(err)
	}
	spread := spreadServers()
	first := map[string]int{}
	for range 30 {
		c := cfg.Copy()
		if err := spread(context.Background(), c); err != nil {
			t.Fatal(err)
		}
		first[c.Host]++
		servers := serversOf(c)
		if len(servers) != 3 {
			t.Fatalf("%d Server statt 3", len(servers))
		}
		for _, s := range servers {
			if len(s) != 2 || s[0].TLSConfig == nil || s[1].TLSConfig != nil {
				t.Fatalf("%s: Reihenfolge der Verbindungsarten verändert", s[0].Host)
			}
		}
	}
	if first["a"] != 10 || first["b"] != 10 || first["c"] != 10 {
		t.Fatalf("ungleich verteilt: %v", first)
	}
}
