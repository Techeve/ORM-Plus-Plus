package orm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// held ist der Zugriff auf eine Tabelle, solange niemand sonst in sie schreibt.
type held struct {
	ctx context.Context
	q   queryer
	run ddlRun
	// confirm prüft unmittelbar vor einem unumkehrbaren Schritt, dass die Sperre noch gilt.
	confirm func() error
}

// lockSet nennt, was ein Umbau sperrt. Die übrigen Tabellen sperrt nur PostgreSQL.
type lockSet struct {
	table    string
	refs     []string // Ziele ihrer neuen Fremdschlüssel
	children []string // verweisen auf sie und verlieren dabei ihren Fremdschlüssel
}

// withWritesHeld führt fn aus, während Schreibzugriffe auf die Tabelle warten
// (PostgreSQL) oder zur Wiederholung abgewiesen werden (YugabyteDB). Lesen geht
// weiter, solange der Tausch nicht an Lesern scheitert.
func (d *DB) withWritesHeld(ctx context.Context, q queryer, set lockSet, fn func(held) error,
	before ...func(queryer) error) error {
	table := set.table
	if d.transactionalDDL() {
		alone := false
		return d.retryLocked(ctx, table, func() error {
			return d.lockedTx(ctx, set.locks(alone), func(h held) error {
				// Wer die Tabelle gelesen hat und nun auf das Schreiben wartet, verklemmt sich
				// mit dem Tausch, unter Last jedes Mal: Der nächste Versuch hält auch Leser auf.
				alone = true
				return fn(h)
			}, before...)
		})
	}
	lock, ctx, err := d.lockWrites(ctx, q, table)
	if err != nil {
		return err
	}
	defer lock.release()
	run := func(stmt string) error {
		if err := d.execDDL(ctx, q, stmt); err != nil {
			return fmt.Errorf("%w (%s)", err, strings.Join(strings.Fields(stmt), " "))
		}
		return nil
	}
	err = fn(held{ctx: ctx, q: q, run: run, confirm: func() error { return lock.confirm(ctx) }})
	if err != nil {
		return errors.Join(err, context.Cause(ctx))
	}
	return nil
}

// lockedTx: alles in einer Transaktion, jeder Fehler verwirft alles.
func (d *DB) lockedTx(ctx context.Context, locks []string, fn func(held) error, before ...func(queryer) error) error {
	return d.inSchemaTx(ctx, func(q queryer, run ddlRun) error {
		for _, first := range before {
			if err := first(q); err != nil {
				return err
			}
		}
		for _, lock := range locks {
			if err := run(lock); err != nil {
				return err
			}
		}
		return fn(held{ctx: ctx, q: q, run: run, confirm: func() error { return nil }})
	})
}

// locks: Verwiesene Tabellen dürfen sich nicht ändern, die umzubauende wird
// auch für Lesen mit Zeilensperre (FOR UPDATE) geschlossen. Sonst läse ein
// Wartender eine umgehängte Zeile als gelöscht, sein Schreiben ginge ins Leere.
// alone nimmt gleich, was der Tausch braucht, und hält damit auch Leser auf.
func (s lockSet) locks(alone bool) []string {
	var locks []string
	lock := func(table, mode string) {
		locks = append(locks, `LOCK TABLE `+quoteIdent(table)+` IN `+mode+` MODE`)
	}
	for _, t := range s.refs {
		if !alone || !slices.Contains(s.children, t) {
			lock(t, "SHARE ROW EXCLUSIVE")
		}
	}
	if !alone {
		lock(s.table, "EXCLUSIVE")
		return locks
	}
	for _, t := range s.children {
		lock(t, "ACCESS EXCLUSIVE")
	}
	lock(s.table, "ACCESS EXCLUSIVE")
	return locks
}

// inSchemaTx führt fn in einer Transaktion ohne Zeitgrenzen aus, die nur auf
// Sperren kurz wartet.
func (d *DB) inSchemaTx(ctx context.Context, fn func(q queryer, run ddlRun) error) error {
	tx, err := d.sql.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	run := func(stmt string) error {
		// Die Vorgabe des Tablespace gilt nur für diese eine Anweisung.
		if tablespaceSet.MatchString(stmt) {
			stmt += "; SET LOCAL default_tablespace = ''"
		}
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("%w (%s)", err, strings.Join(strings.Fields(stmt), " "))
		}
		return nil
	}
	for _, stmt := range []string{
		`SELECT pg_catalog.set_config(name, '0', true) FROM pg_settings
			WHERE name IN ('statement_timeout', 'idle_in_transaction_session_timeout', 'transaction_timeout')`,
		`SET LOCAL lock_timeout = '3s'`,
	} {
		if err := run(stmt); err != nil {
			return err
		}
	}
	if err := fn(dialq{q: tx, dial: d.dial}, run); err != nil {
		return err
	}
	return tx.Commit()
}

// YugabyteDB kennt weder DDL in Transaktionen noch Tabellensperren. Ein Trigger
// weist Schreibzugriffe ab, solange die Sperrzeile gilt. Läuft sie ab, weil der
// Halter gestorben ist, schreibt die Anwendung wieder. Ihre Uhrzeit ist die der
// Datenbank, wie im Trigger.
const (
	dbNow    = `pg_catalog.to_char(pg_catalog.clock_timestamp() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"000Z"')`
	dbExpiry = `pg_catalog.to_char((pg_catalog.clock_timestamp() + interval '30 seconds') AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"000Z"')`
)

// builderSetting lässt die Verbindung des Umbaus selbst in die gesperrte Tabelle schreiben.
const builderSetting = "ormpp.builder"

type writeLock struct {
	d           *DB
	q           queryer
	table, name string
	cancel      context.CancelCauseFunc
	done        chan struct{}
}

// lockWrites sperrt die Schreibzugriffe auf table. Der gelieferte Context endet,
// wenn die Sperre verloren geht.
func (d *DB) lockWrites(ctx context.Context, q queryer, table string) (*writeLock, context.Context, error) {
	l := &writeLock{d: d, q: q, table: table, name: "sperre:" + table, done: make(chan struct{})}
	_, err := q.ExecContext(ctx, `INSERT INTO ormpp_leases (name, holder, fencing_token, expires_at)
		VALUES (?, ?, 1, `+dbExpiry+`) ON CONFLICT (name) DO UPDATE SET
		holder = excluded.holder, expires_at = excluded.expires_at, fencing_token = ormpp_leases.fencing_token + 1`,
		l.name, d.instanceID.String())
	if err != nil {
		return nil, nil, fmt.Errorf("orm: Schreibsperre auf %s: %w", table, err)
	}
	held, cancel := context.WithCancelCause(ctx)
	l.cancel = cancel
	go l.renew(held)
	err = l.install(held)
	if err == nil {
		err = d.execDDL(held, q, `SET `+builderSetting+` = 'on'`)
	}
	if err != nil {
		l.release()
		return nil, nil, fmt.Errorf("orm: Schreibsperre auf %s: %w", table, err)
	}
	return l, held, nil
}

// install legt den Trigger an und bricht danach ab, was schon unterwegs war:
// Laufende Transaktionen sähen ihn nicht.
func (l *writeLock) install(ctx context.Context) error {
	var since string
	if err := l.q.QueryRowContext(ctx, `SELECT pg_catalog.clock_timestamp()::text`).Scan(&since); err != nil {
		return err
	}
	fn := clipName("ormpp_sperre_"+l.table, pgMaxName)
	body := fmt.Sprintf(`BEGIN
  IF pg_catalog.current_setting('%s', true) IS DISTINCT FROM 'on' AND (pg_catalog.transaction_timestamp() < %s::timestamptz + interval '1 second'
     OR EXISTS (SELECT 1 FROM ormpp_leases WHERE name = %s AND expires_at > %s)) THEN
    RAISE EXCEPTION 'orm: %% wird umgebaut, Schreibzugriff wiederholen', TG_TABLE_NAME USING ERRCODE = '40001';
  END IF;
  RETURN NULL;
END`, builderSetting, sqlLit(since), sqlLit(l.name), dbNow)
	if err := replacePGFunction(ctx, l.d, fn, body); err != nil {
		return err
	}
	if exists, err := pgHasTrigger(ctx, l.q, l.table, fn); err != nil {
		return err
	} else if !exists {
		if err := l.d.execDDL(ctx, l.q, fmt.Sprintf(`CREATE TRIGGER %q BEFORE INSERT OR UPDATE OR DELETE ON %q
			FOR EACH STATEMENT EXECUTE FUNCTION %q()`, fn, l.table, fn)); err != nil {
			return err
		}
	}
	return l.abortRunning(ctx)
}

// abortRunning: Eine neue Bedingung beendet offene Transaktionen, die die Tabelle
// kennen. Eine Spalte täte es auch, zählte aber für immer gegen die Obergrenze.
func (l *writeLock) abortRunning(ctx context.Context) error {
	for _, change := range []string{
		`DROP CONSTRAINT IF EXISTS ormpp_barrier`,
		`ADD CONSTRAINT ormpp_barrier CHECK (true) NOT VALID`,
		`DROP CONSTRAINT IF EXISTS ormpp_barrier`,
	} {
		if err := l.d.execDDL(ctx, l.q, fmt.Sprintf(`ALTER TABLE %q %s`, l.table, change)); err != nil {
			return err
		}
	}
	return nil
}

// confirm verlängert die Sperre, nur solange sie noch gilt.
func (l *writeLock) confirm(ctx context.Context) error {
	res, err := l.d.q().ExecContext(ctx, `UPDATE ormpp_leases SET expires_at = `+dbExpiry+`
		WHERE name = ? AND holder = ? AND expires_at > `+dbNow, l.name, l.d.instanceID.String())
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return errors.Join(fmt.Errorf("%w: %s", errLeaseLost, l.name), err)
	}
	return nil
}

func (l *writeLock) renew(ctx context.Context) {
	defer close(l.done)
	tick := time.NewTicker(geoLeaseTTL / 3)
	defer tick.Stop()
	renewed := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		err := l.confirm(ctx)
		if err == nil {
			renewed = time.Now()
		} else if errors.Is(err, errLeaseLost) || time.Since(renewed) >= geoLeaseTTL {
			l.cancel(err)
			return
		}
	}
}

func (l *writeLock) release() {
	l.cancel(nil)
	<-l.done
	_, _ = l.q.ExecContext(bgCtx(), `RESET `+builderSetting)
	// Nach dem Tausch trägt die neue Tabelle keinen Trigger: IF EXISTS.
	fn := clipName("ormpp_sperre_"+l.table, pgMaxName)
	_ = l.d.execDDL(bgCtx(), l.q, fmt.Sprintf(`DROP TRIGGER IF EXISTS %q ON %q`, fn, l.table))
	l.d.releaseLease(bgCtx(), l.name)
}
