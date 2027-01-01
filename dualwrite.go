package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
)

// Der Nachlauf zieht die Änderungen der alten Generation aus der Warteschlange,
// die die Trigger füllen, in die neuen Tabellen.

// dualWriteLease ist der Lease-Name älterer Bibliotheksstände. Sie halten ihn auch
// ohne eigene Replace-Schritte, deshalb gilt je Zielversion ein eigener.
const dualWriteLease = "worker:dualwrite"

// Abstand zum nächsten Versuch eines zurückgestellten Eintrags; er verdoppelt sich.
const (
	queueBackoff    = time.Second
	queueBackoffMax = 10 * time.Minute
	queueErrorMax   = 500 // Bytes Fehlertext je Eintrag
)

const queueIndex = "ormpp_dualwrite_failed"

// heldBack findet den gescheiterten Eintrag, hinter dem q derselben Zeile wartet.
const heldBack = `SELECT 1 FROM ormpp_dualwrite_queue f
	WHERE f.attempts > 0 AND f.tbl = q.tbl AND f.pk = q.pk AND f.id <= q.id
	AND (f.tenant_id = q.tenant_id OR f.tenant_id = '' OR q.tenant_id = '')`

// queueEntry: tenant und geo sind bei Einträgen älterer Trigger leer.
type queueEntry struct {
	id          int64
	tbl, pk, op string
	tenant, geo string
	attempts    int
}

func (d *DB) replaces() map[string]*compiledReplace {
	d.dwMu.Lock()
	defer d.dwMu.Unlock()
	return d.activeReplace
}

// ensureQueueIndex hält die Suche nach Zurückgestelltem kurz, auch bei langer
// Warteschlange. Nur vor einem ReplaceModel: Auf YugabyteDB wartet das Anlegen
// eines Index auf alle Knoten, das soll keinen gewöhnlichen Start aufhalten.
func (d *DB) ensureQueueIndex(ctx context.Context) error {
	have, err := d.dial.indexes(d.q())
	if _, ok := have[queueIndex]; ok || err != nil {
		return err
	}
	return d.execDDL(ctx, d.q(), `CREATE INDEX IF NOT EXISTS `+queueIndex+
		` ON ormpp_dualwrite_queue (tbl, pk) WHERE attempts > 0`)
}

// mayDrain: den Nachlauf führt je Zielversion genau eine Instanz.
func (d *DB) mayDrain(ctx context.Context) bool {
	if !d.tryLease(ctx, fmt.Sprintf("%s:v%d", dualWriteLease, d.schemaVersion)) {
		return false
	}
	// Ein älterer Bibliotheksstand derselben Zielversion kennt nur diesen Namen.
	return d.tryLease(ctx, dualWriteLease) || d.heldByOldGeneration(ctx)
}

// heldByOldGeneration: ist der Halter älter als die Zielversion, arbeitet er nichts ab.
func (d *DB) heldByOldGeneration(ctx context.Context) bool {
	var n int
	err := d.q().QueryRowContext(ctx, `
		SELECT COUNT(*) FROM ormpp_leases l JOIN ormpp_instances i ON i.instance_id = l.holder
		WHERE l.name = ? AND i.schema_version >= ?`, dualWriteLease, d.schemaVersion).Scan(&n)
	return err == nil && n == 0
}

// drainDualWrite verarbeitet die Warteschlange. Ein Eintrag wird erst nach
// Erfolg gelöscht. keep hält die Lease zwischen den Stapeln; false beendet den Lauf.
func (d *DB) drainDualWrite(ctx context.Context, keep func() bool) error {
	d.drainMu.Lock()
	defer d.drainMu.Unlock()
	return d.drainQueue(ctx, keep, false)
}

// blockedRows sind die in diesem Lauf gescheiterten Zeilen: ihre späteren
// Einträge warten, damit die Reihenfolge bleibt.
type blockedRows map[[2]string][]string // Tabelle, PK → Tenants

func (b blockedRows) holds(e queueEntry) bool {
	return slices.ContainsFunc(b[[2]string{e.tbl, e.pk}], func(tenant string) bool {
		return tenant == e.tenant || tenant == "" || e.tenant == ""
	})
}

func (b blockedRows) add(e queueEntry) {
	key := [2]string{e.tbl, e.pk}
	b[key] = append(b[key], e.tenant)
}

// drainQueue ist der Rumpf von drainDualWrite; der Aufrufer hält drainMu.
// retryAll versucht Zurückgestelltes sofort erneut.
func (d *DB) drainQueue(ctx context.Context, keep func() bool, retryAll bool) error {
	return d.drainSteps(ctx, d.replaces(), keep, retryAll)
}

// drainSteps arbeitet die Einträge der genannten Alt-Tabellen ab.
func (d *DB) drainSteps(ctx context.Context, active map[string]*compiledReplace, keep func() bool, retryAll bool) error {
	if len(active) == 0 {
		return nil
	}
	blocked := blockedRows{}
	states, err := d.stepStates(ctx, active)
	if err != nil {
		return err
	}
	var after int64
	for keep() {
		page, err := d.queuePage(ctx, active, after, retryAll)
		if err != nil || len(page) == 0 {
			return err
		}
		for _, e := range page {
			after = e.id
			if blocked.holds(e) {
				continue
			}
			if err := d.drainEntry(ctx, active[e.tbl], e, states[e.tbl], blocked); err != nil {
				return err
			}
		}
	}
	return nil
}

// stepState ist, was der Nachlauf über den Schritt einer Alt-Tabelle weiß.
type stepState struct {
	backfilled bool // fehlt eine geänderte Zeile, hat die neue Generation sie gelöscht
	complete   bool // jede übertragene Zeile hat einen Eintrag ihrer Herkunft
}

func (d *DB) stepStates(ctx context.Context, active map[string]*compiledReplace) (map[string]stepState, error) {
	// Vor dem Anwenden, nicht erst beim nächsten Herzschlag.
	if err := d.followOrigins(ctx); err != nil {
		return nil, err
	}
	states := map[string]stepState{}
	for tbl, cr := range active {
		p, err := d.readProgress(ctx, cr.version, cr.name)
		if err != nil {
			return nil, err
		}
		complete, err := d.keepsOrigins(ctx, cr)
		if err != nil {
			return nil, err
		}
		states[tbl] = stepState{backfilled: p.state == "done", complete: complete}
	}
	return states, nil
}

// drainEntry stellt einen Eintrag zurück, der an seinen Daten scheitert.
func (d *DB) drainEntry(ctx context.Context, cr *compiledReplace, e queueEntry, st stepState, blocked blockedRows) error {
	err := d.applyEntry(ctx, cr, e, st)
	if err == nil || !isDataError(ctx, err) {
		return err
	}
	blocked.add(e)
	return d.setAside(ctx, e, err)
}

// queueTables liefert Platzhalter und Argumente der eigenen Alt-Tabellen: Einträge
// einer fremden Generation blieben sonst vorn liegen und verdeckten die eigenen.
func queueTables(active map[string]*compiledReplace) (string, []any) {
	var args []any
	for _, tbl := range slices.Sorted(maps.Keys(active)) {
		args = append(args, tbl)
	}
	return strings.TrimSuffix(strings.Repeat("?, ", len(args)), ", "), args
}

func (d *DB) queuePage(ctx context.Context, active map[string]*compiledReplace, after int64, retryAll bool) ([]queueEntry, error) {
	due := nowUTC()
	if retryAll {
		due = due.AddDate(100, 0, 0)
	}
	marks, args := queueTables(active)
	rows, err := d.q().QueryContext(ctx, `
		SELECT q.id, q.tbl, q.pk, q.op, q.tenant_id, q.geo, q.attempts FROM ormpp_dualwrite_queue q
		WHERE q.tbl IN (`+marks+`) AND q.id > ? AND NOT EXISTS (`+heldBack+` AND f.retry_at > ?)
		ORDER BY q.id LIMIT 200`, append(args, after, due.Format(timeFormat))...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var page []queueEntry
	for rows.Next() {
		var e queueEntry
		if err := rows.Scan(&e.id, &e.tbl, &e.pk, &e.op, &e.tenant, &e.geo, &e.attempts); err != nil {
			return nil, err
		}
		page = append(page, e)
	}
	return page, rows.Err()
}

// applyEntry wendet einen Eintrag in einer Transaktion an.
func (d *DB) applyEntry(ctx context.Context, cr *compiledReplace, e queueEntry, st stepState) error {
	return d.Tx(ctx, func(tx Tx) error {
		claimed := e
		if ok, err := claimEntry(ctx, tx.q(), &claimed); err != nil || !ok {
			return err
		}
		return d.replay(ctx, tx, cr, claimed, st)
	})
}

// claimEntry löscht den Eintrag vor dem Anwenden: genau eine Instanz gewinnt ihn.
// Verglichen wird mehr als die ID, SQLite vergibt freie IDs erneut.
func claimEntry(ctx context.Context, q queryer, e *queueEntry) (bool, error) {
	err := q.QueryRowContext(ctx, `DELETE FROM ormpp_dualwrite_queue
		WHERE id = ? AND tbl = ? AND pk = ? AND tenant_id = ? AND geo = ? RETURNING op`,
		e.id, e.tbl, e.pk, e.tenant, e.geo).Scan(&e.op)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// queueRow legt eine Zeile, die der Umbau nicht übertragen kann, in die Warteschlange:
// Der Nachlauf liest sie erneut, FinalizeMigration wartet auf sie.
func (d *DB) queueRow(ctx context.Context, cr *compiledReplace, r oldRow, cause error) error {
	return d.Tx(ctx, func(tx Tx) error {
		// Nach einer Wiederaufnahme steht sie schon da.
		if _, err := tx.q().ExecContext(ctx, `DELETE FROM ormpp_dualwrite_queue
			WHERE tbl = ? AND pk = ? AND tenant_id = ? AND geo = ? AND op = 'insert' AND attempts > 0`,
			cr.oldM.table, r.pk, r.tenant, r.geo); err != nil {
			return err
		}
		now := nowUTC()
		_, err := tx.q().ExecContext(ctx, `INSERT INTO ormpp_dualwrite_queue
			(tbl, pk, op, changed_at, tenant_id, geo, attempts, last_error, retry_at)
			VALUES (?, ?, 'insert', ?, ?, ?, 1, ?, ?)`,
			cr.oldM.table, r.pk, now.Format(timeFormat), r.tenant, r.geo,
			queueText(cause), now.Add(queueBackoff).Format(timeFormat))
		return err
	})
}

// queueText ist der Fehler, wie er am Eintrag steht.
func queueText(cause error) string {
	// PostgreSQL nimmt weder NUL noch zerschnittene Zeichen.
	msg := strings.ReplaceAll(cause.Error(), "\x00", "")
	return strings.ToValidUTF8(msg[:min(len(msg), queueErrorMax)], "")
}

// setAside vermerkt den Fehler am Eintrag; der nächste Versuch kommt später.
func (d *DB) setAside(ctx context.Context, e queueEntry, cause error) error {
	wait := min(queueBackoff<<min(e.attempts, 20), queueBackoffMax)
	slog.Error("orm: Änderung der alten Generation zurückgestellt",
		"tabelle", e.tbl, "schluessel", e.pk, "versuche", e.attempts+1, "pause", wait, "fehler", cause)
	_, err := d.q().ExecContext(ctx, `
		UPDATE ormpp_dualwrite_queue SET attempts = attempts + 1, last_error = ?, retry_at = ?
		WHERE id = ? AND tbl = ? AND pk = ?`,
		queueText(cause), nowUTC().Add(wait).Format(timeFormat), e.id, e.tbl, e.pk)
	return err
}

// deferredEntries zählt die zurückgestellten samt den dahinter wartenden.
func (d *DB) deferredEntries(ctx context.Context) (int, error) {
	var n int
	err := d.q().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM ormpp_dualwrite_queue q WHERE EXISTS (`+heldBack+`)`).Scan(&n)
	return n, err
}

// catchUp arbeitet die Warteschlange ganz ab und scheitert, solange etwas
// liegen bleibt. Der Aufrufer hält drainMu.
func (d *DB) catchUp(ctx context.Context) error {
	active := d.replaces()
	for tbl := range active {
		// Eine abgebrochene Finalisierung hat die Tabelle schon entfernt.
		cols, err := d.dial.tableColumns(d.q(), tbl)
		if err != nil {
			return err
		}
		if len(cols) == 0 {
			if err := d.dropLeftovers(ctx, tbl); err != nil {
				return err
			}
		}
	}
	if err := d.settle(ctx, active); err != nil {
		return err
	}
	return d.pendingEntries(ctx, active)
}

func always() bool { return true }

// settle arbeitet ab, solange es weniger wird: Ein Eintrag kann auf einen späteren warten.
// Der Aufrufer hält drainMu.
func (d *DB) settle(ctx context.Context, active map[string]*compiledReplace) error {
	for last := math.MaxInt; len(active) > 0; {
		if err := d.drainSteps(ctx, active, always, true); err != nil {
			return err
		}
		n, err := d.pendingCount(ctx, active)
		if err != nil || n == 0 || n >= last {
			return err
		}
		last = n
	}
	return nil
}

// applyQueued wendet an, was zu übertragenen Tabellen wartet: Ein folgender Schritt kann
// darauf verweisen.
func (d *DB) applyQueued(ctx context.Context, filled map[string]*compiledReplace) error {
	d.drainMu.Lock()
	defer d.drainMu.Unlock()
	return d.settle(ctx, filled)
}

// applyDue ist applyQueued ohne das Zurückgestellte.
func (d *DB) applyDue(ctx context.Context, filled map[string]*compiledReplace) error {
	d.drainMu.Lock()
	defer d.drainMu.Unlock()
	return d.drainSteps(ctx, filled, always, false)
}

func (d *DB) pendingCount(ctx context.Context, active map[string]*compiledReplace) (int, error) {
	marks, args := queueTables(active)
	var n int
	err := d.q().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM ormpp_dualwrite_queue WHERE tbl IN (`+marks+`)`, args...).Scan(&n)
	return n, err
}

func (d *DB) pendingEntries(ctx context.Context, active map[string]*compiledReplace) error {
	if len(active) == 0 {
		return nil
	}
	n, err := d.pendingCount(ctx, active)
	if err != nil || n == 0 {
		return err
	}
	marks, args := queueTables(active)
	var tbl, pk, msg string
	err = d.q().QueryRowContext(ctx, `SELECT tbl, pk, last_error FROM ormpp_dualwrite_queue
		WHERE tbl IN (`+marks+`) ORDER BY attempts DESC, id LIMIT 1`, args...).Scan(&tbl, &pk, &msg)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	return fmt.Errorf("orm: %d Nachlauf-Einträge zurückgestellt, etwa %s %s: %s: %w", n, tbl, pk, msg, ErrMigrationPending)
}

// dropLeftovers entfernt Warteschlange und ID-Zuordnungen einer Alt-Tabelle.
func (d *DB) dropLeftovers(ctx context.Context, tbl string) error {
	for _, system := range []string{"ormpp_dualwrite_queue", "ormpp_dualwrite_ids"} {
		if _, err := d.q().ExecContext(ctx, fmt.Sprintf("DELETE FROM %s WHERE tbl = ?", system), tbl); err != nil {
			return err
		}
	}
	return nil
}
