package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"path"
	"reflect"
	"strings"
	"time"
)

// --- Checkpoints (ormpp_checkpoints) ---

// checkpoint ist der Stand eines Konsumenten in einer Region. epoch zählt
// hoch, wenn Events aus dem Log verschwinden: dann gelten Sequenzen neu, und
// ein davor gelesener Stand darf nicht mehr fortgeschrieben werden.
type checkpoint struct{ seq, epoch int64 }

func readCheckpoint(ctx context.Context, q queryer, consumer, geo string) (checkpoint, error) {
	var cp checkpoint
	err := q.QueryRowContext(ctx,
		`SELECT seq, epoch FROM ormpp_checkpoints WHERE consumer = ? AND geo = ?`, consumer, geo).Scan(&cp.seq, &cp.epoch)
	if err == sql.ErrNoRows {
		return cp, nil
	}
	return cp, err
}

func getCheckpoint(ctx context.Context, q queryer, consumer, geo string) (int64, error) {
	cp, err := readCheckpoint(ctx, q, consumer, geo)
	return cp.seq, err
}

// errCheckpointMoved: ein anderer Worker war schneller; die Tx mit den
// Wirkungen des Stapels rollt zurück, der Lauf liest den Stand neu.
var errCheckpointMoved = errors.New("orm: Checkpoint wurde inzwischen fortgeschrieben")

// advanceCheckpoint setzt den Checkpoint eines Konsumenten von from auf to,
// aber nur, wenn er noch auf from steht. Eine Lease kann mitten in der Arbeit
// ablaufen; erst diese Bedingung verhindert, dass zwei Worker dieselben
// Events verarbeiten.
func advanceCheckpoint(ctx context.Context, q queryer, m *model, consumer, geo string, from checkpoint, to int64) error {
	query, args := `UPDATE ormpp_checkpoints SET seq = ?, model = ? WHERE consumer = ? AND geo = ? AND seq = ? AND epoch = ?`,
		[]any{to, m.table, consumer, geo, from.seq, from.epoch}
	if from == (checkpoint{}) {
		query, args = `INSERT INTO ormpp_checkpoints (consumer, geo, seq, model) VALUES (?, ?, ?, ?)
			ON CONFLICT (consumer, geo) DO UPDATE SET seq = excluded.seq, model = excluded.model
			WHERE ormpp_checkpoints.seq = 0 AND ormpp_checkpoints.epoch = 0`,
			[]any{consumer, geo, to, m.table}
	}
	res, err := q.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	return errCheckpointMoved
}

// capCheckpoints senkt die Checkpoints eines Models auf die Spitze des Logs.
// Nach dem Löschen oder Umziehen von Events vergibt die Region deren
// Sequenzen neu; ein höherer Checkpoint übersprünge die neuen Events. Die
// Konsumenten stehen in der Tabelle, denn diese Instanz muss sie nicht kennen.
func (d *DB) capCheckpoints(ctx context.Context, q queryer, m *model) error {
	top := fmt.Sprintf(`(SELECT COALESCE(MAX(e.seq), 0) FROM %q e WHERE e.geo = ormpp_checkpoints.geo)`, esEventsTable(m))
	args := []any{m.table, "projection:" + m.table}
	known := ""
	d.reactorMu.Lock()
	for _, r := range d.reactors { // Zeilen aus älteren Ständen tragen noch kein Model
		if r.typ == m.goType {
			known += ", ?"
			args = append(args, "view:"+r.name)
		}
	}
	d.reactorMu.Unlock()
	_, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE ormpp_checkpoints
		SET epoch = epoch + 1, seq = CASE WHEN seq > %[1]s THEN %[1]s ELSE seq END
		WHERE model = ? OR consumer IN (?%[2]s)`, top, known), args...)
	return err
}

// eventGeos liefert die Regionen, in denen ein Model Events führen kann.
// Auf partitionierten Backends sind das die deklarierten Regionen: die Frage
// an den Log selbst ginge über ALLE Partitionen und hinge an der
// schwächsten Region. Sonst (eine Region, SQLite) die im Log vorkommenden
// Geos; das Archiv braucht es nicht, das Ende jedes Aggregats bleibt im Log.
// Die Rekursion springt im Index (geo, seq) von Geo zu Geo, statt ihn ganz
// zu lesen: die Frage stellt der Worker bei jedem Durchlauf.
func (d *DB) eventGeos(ctx context.Context, m *model) ([]string, error) {
	if d.geoPartitioned() {
		regs := d.regionPlacements()
		out := make([]string, len(regs))
		for i, r := range regs {
			out[i] = r.name
		}
		return out, nil
	}
	rows, err := d.qr().QueryContext(ctx, fmt.Sprintf(`
		WITH RECURSIVE g(geo) AS (
			SELECT MIN(geo) FROM %[1]q
			UNION ALL
			SELECT (SELECT MIN(e.geo) FROM %[1]q e WHERE e.geo > g.geo) FROM g WHERE g.geo IS NOT NULL
		) SELECT geo FROM g WHERE geo IS NOT NULL`, esEventsTable(m)))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var g string
		if err := rows.Scan(&g); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// eachRegion führt work für jede Region des Models aus, jede mit eigener
// Frist: eine Region, die scheitert oder hängt, hält die übrigen nicht
// auf. Die Fehler kommen gesammelt zurück. Zwischen den Regionen wird die
// Lease erneuert; hat sie eine andere Instanz übernommen, endet der Lauf.
func (d *DB) eachRegion(ctx context.Context, m *model, lease, task string, work func(ctx context.Context, geo string) error) error {
	geos, err := d.eventGeos(ctx, m)
	if err != nil {
		return err
	}
	var errs []error
	for _, geo := range geos {
		if !d.tryLease(ctx, lease) {
			break
		}
		err := d.bounded(ctx, task+"|"+geo, func(ctx context.Context) error {
			if d.faultHook != nil {
				if err := d.faultHook(ctx, geo); err != nil {
					return err
				}
			}
			return work(ctx, geo)
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("orm: %s, Region %s: %w", task, geo, err))
		}
	}
	return errors.Join(errs...)
}

// paused meldet, ob eine Worker-Aufgabe nach einem Fehler pausiert.
func (d *DB) paused(key string) bool { return time.Now().Before(d.pausedUntil[key]) }

// bounded führt eine Worker-Aufgabe mit eigener Frist aus. Scheitert sie,
// setzt sie für regionPause aus: der nächste Durchlauf zahlt die Frist einer
// toten Region nicht noch einmal. (Nur vom Worker-Goroutine berührt.)
func (d *DB) bounded(ctx context.Context, key string, work func(ctx context.Context) error) error {
	if d.paused(key) {
		return nil
	}
	wctx, cancel := context.WithTimeout(ctx, d.regionTimeout)
	defer cancel()
	err := work(wctx)
	if err != nil && ctx.Err() == nil {
		d.pausedUntil[key] = time.Now().Add(d.regionPause)
		slog.Warn("orm: Worker-Aufgabe gescheitert, pausiert", "aufgabe", key, "pause", d.regionPause, "fehler", err)
	}
	return err
}

// --- Worker ---

func (d *DB) wakeWorker() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

func (d *DB) workerLoop(ctx context.Context) {
	defer d.workerWG.Done()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		d.processOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-d.wake:
			// Burst-Koaleszierung: kurz sammeln, damit EINE Projektions-
			// Transaktion viele Events abdeckt — sonst schiebt sich auf
			// SQLite zwischen jedes Append ein Worker-Commit (fsync).
			// Kostet Read-your-writes höchstens diese Spanne.
			select {
			case <-ctx.Done():
				return
			case <-time.After(15 * time.Millisecond):
			}
		case <-tick.C:
		}
	}
}

// heartbeatLoop hält das Lebenszeichen der Instanz — eigene Schleife, damit
// eine hängende Aufgabe den Herzschlag nicht anhält (sonst gälte die Instanz
// nach instanceTTL als beendet und FinalizeMigration sähe sie nicht mehr).
func (d *DB) heartbeatLoop(ctx context.Context) {
	defer d.beatWG.Done()
	tick := time.NewTicker(d.beatEvery)
	defer tick.Stop()
	lastPrune := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			bctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = d.heartbeat(bctx)
			if time.Since(lastPrune) >= instancePruneEvery {
				_ = d.pruneInstances(bctx)
				lastPrune = time.Now()
			}
			cancel()
		}
	}
}

// workerLeaseTTL: Aufgaben-Leases der Worker; Failover nach Ablauf.
const workerLeaseTTL = 15 * time.Second

// leaseRetryEvery: Abstand der Versuche, solange eine andere Instanz die
// Lease hält; jeder Versuch ist ein Schreibzugriff.
const leaseRetryEvery = time.Second

// Snapshots und Archiv lesen den ganzen Log: nach neuen Events höchstens
// jede Sekunde, sonst (SnapshotMaxAge) alle zehn.
const (
	maintainBusy = time.Second
	maintainIdle = 10 * time.Second
)

// maintenanceDue meldet, ob Snapshots und Archiv eines Models wieder dran sind.
func (d *DB) maintenanceDue(m *model) bool {
	wait := maintainIdle
	if d.projected[m] {
		wait = maintainBusy
	}
	if time.Since(d.maintained[m]) < wait {
		return false
	}
	d.maintained[m], d.projected[m] = time.Now(), false
	return true
}

// Frist einer Worker-Aufgabe je Region (Projektion, Reaktor, Snapshot,
// Archiv) und Pause nach einem Fehler.
const (
	workerTaskTimeout = 30 * time.Second
	workerTaskPause   = 10 * time.Second
)

// tryLease nimmt/erneuert eine Worker-Lease. Der Halter merkt sich die
// Gültigkeit im Speicher und erneuert erst nach TTL/2 — eine Lease-
// Erneuerung ist eine SCHREIB-Transaktion und darf nicht bei jedem
// Worker-Durchlauf mit den Appends um den Schreiber konkurrieren.
// Failover unverändert: stirbt der Halter, übernimmt eine andere Instanz
// nach TTL-Ablauf; Close gibt Leases sofort frei. (leaseUntil wird nur
// vom Worker-Goroutine berührt.)
func (d *DB) tryLease(ctx context.Context, name string) bool {
	if until, ok := d.leaseUntil[name]; ok && time.Now().Before(until) {
		return true
	}
	if time.Now().Before(d.leaseRetry[name]) {
		return false
	}
	ok, err := d.acquireLease(ctx, name, workerLeaseTTL)
	if err != nil || !ok {
		delete(d.leaseUntil, name)
		d.leaseRetry[name] = time.Now().Add(leaseRetryEvery)
		return false
	}
	d.leaseUntil[name] = time.Now().Add(workerLeaseTTL / 2)
	return true
}

// processOnce fährt einen Verarbeitungsdurchlauf: Projektionen, Snapshots, Archivierung, Reaktoren, Dual-Write-Nachlauf. Jede Aufgabe ist
// lease-koordiniert — clusterweit arbeitet genau eine Instanz daran. Fehler
// werden geschluckt und im nächsten Durchlauf erneut versucht (Checkpoints
// bleiben stehen — at-least-once).
func (d *DB) processOnce(ctx context.Context) {
	if !d.migrated {
		return
	}
	for _, m := range d.reg.ordered {
		if m.kind != kindEventSourced {
			continue
		}
		if !d.tryLease(ctx, "worker:es:"+m.table) {
			continue
		}
		if !d.reconciled[m] {
			// Erst wenn die Nachprojektion durch ist, gilt sie als erledigt —
			// ein Fehler (Netz, Sperre) wird im nächsten Durchlauf erneut versucht.
			err := d.bounded(ctx, "reconcile:"+m.table, func(ctx context.Context) error {
				return d.reconcileProjection(ctx, m)
			})
			d.reconciled[m] = err == nil && !d.paused("reconcile:"+m.table)
		}
		_ = d.processProjection(ctx, m)
		if !d.maintenanceDue(m) {
			continue
		}
		_ = d.bounded(ctx, "snapshot:"+m.table, func(ctx context.Context) error { return d.maybeSnapshot(ctx, m) })
		_ = d.bounded(ctx, "archive:"+m.table, func(ctx context.Context) error { return d.maybeArchive(ctx, m) })
	}
	d.reactorMu.Lock()
	reactors := append([]*reactor(nil), d.reactors...)
	d.reactorMu.Unlock()
	for _, r := range reactors {
		if !d.tryLease(ctx, "worker:view:"+r.name) {
			continue
		}
		_ = d.processReactor(ctx, r)
	}
	if d.tryLease(ctx, "worker:dualwrite") {
		_ = d.drainDualWrite(ctx, func() bool { return d.tryLease(ctx, "worker:dualwrite") })
	}
}

// --- Eingebaute Projektion (Read-Model) ---

func (d *DB) processProjection(ctx context.Context, m *model) error {
	consumer := "projection:" + m.table
	return d.eachRegion(ctx, m, "worker:es:"+m.table, consumer, func(ctx context.Context, geo string) error {
		return d.projectRegion(ctx, m, consumer, geo)
	})
}

// projectBatch begrenzt, wie viele Events ein Projektionsschritt einliest:
// ein Rückstand (neue Instanz, lange Pause) landet nicht auf einmal im
// Speicher und in einer einzigen Transaktion.
const projectBatch = 1000

// projectRegion bringt das Read-Model einer Region auf den Stand des Logs,
// in Stapeln von projectBatch Events.
func (d *DB) projectRegion(ctx context.Context, m *model, consumer, geo string) error {
	for {
		done, err := d.projectRegionBatch(ctx, m, consumer, geo)
		if errors.Is(err, errCheckpointMoved) {
			continue
		}
		if err != nil || done {
			return err
		}
	}
}

func (d *DB) projectRegionBatch(ctx context.Context, m *model, consumer, geo string) (done bool, err error) {
	cp, err := readCheckpoint(ctx, d.qr(), consumer, geo)
	if err != nil {
		return false, err
	}
	type touched struct {
		id     string
		tenant ID
	}
	var order []touched
	seen := map[string]bool{}
	var last int64
	sel := `"aggregate_id", "seq"`
	if m.tenanted() {
		sel = `"aggregate_id", "tenant_id", "seq"`
	}
	inGeo, args := d.geoIs(geo, nil)
	query := fmt.Sprintf(`SELECT %s FROM %q WHERE %s AND seq > ? ORDER BY seq LIMIT %d`,
		sel, esEventsTable(m), inGeo, projectBatch)
	rows, err := d.qr().QueryContext(ctx, query, append(args, cp.seq)...)
	if err != nil {
		return false, err
	}
	var events int
	for rows.Next() {
		var t touched
		var seq int64
		var err error
		if m.tenanted() {
			err = rows.Scan(&t.id, &t.tenant, &seq)
		} else {
			err = rows.Scan(&t.id, &seq)
		}
		if err != nil {
			rows.Close()
			return false, err
		}
		if !seen[t.id] {
			seen[t.id] = true
			order = append(order, t)
		}
		last = seq
		events++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, err
	}
	if events == 0 {
		return true, nil
	}
	d.projected[m] = true
	err = d.Tx(ctx, func(tx Tx) error {
		for _, t := range order {
			if err := d.projectAggregate(ctx, tx.q(), m, t.id, t.tenant, geo); err != nil {
				return err
			}
		}
		return advanceCheckpoint(ctx, tx.q(), m, consumer, geo, cp, last)
	})
	return events < projectBatch, err
}

// projectAggregate faltet ein Aggregat und schreibt es ins Read-Model.
func (d *DB) projectAggregate(ctx context.Context, q queryer, m *model, aggID string, tenant ID, geo string) error {
	id, err := ParseID(aggID)
	if err != nil {
		return err
	}
	inst := reflect.New(m.goType)
	agg := wireAggregate(m, inst.Interface(), d, id)
	if err := d.foldInto(ctx, q, m, agg, tenant, "", 0, nil); err != nil {
		return err
	}
	if agg.version == 0 {
		return nil
	}
	return d.upsertReadModel(ctx, q, m, aggID, tenant, geo, inst.Elem(), agg.version)
}

// rebuildAggregate faltet ein Aggregat ab dem ersten Event, ohne Snapshot,
// und ersetzt Read-Model-Zeile und Snapshots: beide können noch den Zustand
// einer früheren Fassung von Apply tragen.
func (d *DB) rebuildAggregate(ctx context.Context, q queryer, m *model, key aggKey) error {
	id, err := ParseID(key.id)
	if err != nil {
		return err
	}
	inst := reflect.New(m.goType)
	agg := wireAggregate(m, inst.Interface(), d, id)
	if err := d.foldEvents(ctx, q, m, agg, key.tenant, "", math.MaxInt64, nil); err != nil {
		return err
	}
	res, err := q.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %q WHERE aggregate_id = ?`, esSnapsTable(m)), key.id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n > 0 {
		if err := d.saveSnapshot(ctx, q, m, agg, key.tenant, key.geo); err != nil {
			return err
		}
	}
	// Die Zeile hat meist schon diese Version; ohne das Zurücksetzen bliebe
	// sie stehen. Ein gleichzeitiger Append gewinnt über seine höhere Version.
	if _, err := q.ExecContext(ctx, fmt.Sprintf(
		`UPDATE %q SET "aggregate_seq" = 0 WHERE "id" = ? AND "aggregate_seq" <= ?`, m.table), key.id, agg.version); err != nil {
		return err
	}
	return d.upsertReadModel(ctx, q, m, key.id, key.tenant, key.geo, inst.Elem(), agg.version)
}

type aggKey struct {
	id, geo string
	tenant  ID
}

// aggregateKeys liest die nächsten Aggregate nach after, sortiert nach ID.
func (d *DB) aggregateKeys(ctx context.Context, q queryer, m *model, after string) ([]aggKey, error) {
	tenantCol := "''"
	if m.tenanted() {
		tenantCol = "MAX(tenant_id)"
	}
	rows, err := q.QueryContext(ctx, fmt.Sprintf(`SELECT aggregate_id, MAX(geo), %s FROM %q
		WHERE aggregate_id > ? GROUP BY aggregate_id ORDER BY aggregate_id LIMIT %d`,
		tenantCol, esEventsTable(m), rebuildBatch), after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []aggKey
	for rows.Next() {
		var k aggKey
		var tenant string
		if err := rows.Scan(&k.id, &k.geo, &tenant); err != nil {
			return nil, err
		}
		if m.tenanted() {
			if k.tenant, err = ParseID(tenant); err != nil {
				return nil, err
			}
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

const rebuildBatch = 200

// upsertReadModel schreibt den Zustand eines Aggregats als Read-Model-Zeile.
func (d *DB) upsertReadModel(ctx context.Context, q queryer, m *model, aggID string, tenant ID, geo string, rv reflect.Value, version int64) error {
	row, err := d.readModelRow(m, aggID, tenant, geo, rv, version)
	if err != nil {
		return err
	}
	return d.upsertReadModelRow(ctx, q, m, row)
}

func (d *DB) upsertReadModelRow(ctx context.Context, q queryer, m *model, row []any) error {
	cols, _ := readModelColumns(m)
	_, err := q.ExecContext(ctx, insertSQL(m.table, cols)+d.readModelConflict(m, cols), row...)
	return err
}

func readModelColumns(m *model) ([]string, []colKind) {
	cols, kinds := []string{"id"}, []colKind{kText}
	for _, f := range m.fields {
		cols, kinds = append(cols, f.column), append(kinds, colKindOf(f))
	}
	if m.tenanted() {
		cols, kinds = append(cols, "tenant_id"), append(kinds, kText)
	}
	return append(cols, "geo", "aggregate_seq"), append(kinds, kText, kInt)
}

// readModelRow liefert die Werte in der Reihenfolge von readModelColumns.
func (d *DB) readModelRow(m *model, aggID string, tenant ID, geo string, rv reflect.Value, version int64) ([]any, error) {
	row := []any{aggID}
	for _, f := range m.fields {
		v, err := encodeField(d, f, cellRef{}, rv.FieldByIndex(f.index))
		if err != nil {
			return nil, err
		}
		row = append(row, v)
	}
	if m.tenanted() {
		row = append(row, tenant.String())
	}
	return append(row, geo, version), nil
}

// readModelConflict: nur VORWÄRTS, eine Zeile mit höherer aggregate_seq bleibt
// stehen. Der Schreibpfad (Append) und der Worker schreiben dieselbe Zeile; der
// Worker faltet zu SEINER Lesezeit und darf einen inzwischen neueren Stand nicht
// mit einem älteren überschreiben.
func (d *DB) readModelConflict(m *model, cols []string) string {
	var updates []string
	for _, c := range cols[1:] {
		updates = append(updates, fmt.Sprintf("%q = excluded.%q", c, c))
	}
	// Partitioniertes Read-Model: der Unique hinter ON CONFLICT ist (id, geo).
	// Das Geo ist am Aggregat gepinnt — dieselbe Zeile trifft immer dasselbe Ziel.
	target := `"id"`
	if d.partModel(m) {
		target = `"id", "geo"`
	}
	return fmt.Sprintf(` ON CONFLICT (%s) DO UPDATE SET %s WHERE %q."aggregate_seq" < excluded."aggregate_seq"`,
		target, strings.Join(updates, ", "), m.table)
}

// reconcileProjection projiziert Aggregate nach, deren Read-Model-Zeile
// fehlt oder hinter dem Hot-Log zurückliegt.
//
// Ein Sicherheitsnetz, kein Normalfall: Append schreibt die Zeile selbst
// (inline), der Worker zieht nach. Bleibt trotzdem etwas liegen — ein
// übersprungener Checkpoint, ein Rebuild, das abbrach —, holt dieser
// Durchlauf es nach, statt es dauerhaft zu verlieren. Er läuft einmal je
// Instanz und Model, sobald sie die Projektions-Lease hält.
func (d *DB) reconcileProjection(ctx context.Context, m *model) error {
	ev := esEventsTable(m)
	sel := `e."aggregate_id", '' AS tenant_id, MAX(e."aggregate_seq")`
	group := `e."aggregate_id", r."aggregate_seq"`
	if m.tenanted() {
		sel = `e."aggregate_id", e."tenant_id", MAX(e."aggregate_seq")`
		group = `e."aggregate_id", e."tenant_id", r."aggregate_seq"`
	}
	query := fmt.Sprintf(`SELECT %s FROM %q e LEFT JOIN %q r ON r."id" = e."aggregate_id"
		GROUP BY %s HAVING r."aggregate_seq" IS NULL OR r."aggregate_seq" < MAX(e."aggregate_seq")`,
		sel, ev, m.table, group)
	type behind struct {
		id     string
		tenant ID
	}
	var todo []behind
	rows, err := d.qr().QueryContext(ctx, query)
	if err != nil {
		return err
	}
	for rows.Next() {
		var b behind
		var tenant string
		var top int64
		if err := rows.Scan(&b.id, &tenant, &top); err != nil {
			rows.Close()
			return err
		}
		if m.tenanted() {
			if b.tenant, err = ParseID(tenant); err != nil {
				rows.Close()
				return err
			}
		}
		todo = append(todo, b)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, b := range todo {
		geo, err := d.aggregateGeo(ctx, m, b.id)
		if err != nil {
			return err
		}
		err = d.Tx(ctx, func(tx Tx) error {
			return d.projectAggregate(ctx, tx.q(), m, b.id, b.tenant, geo)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// --- Reaktoren (OnEvent) ---

type reactor struct {
	typ     reflect.Type
	name    string
	pattern string
	fn      func(context.Context, CloudEvent, Tx) error
}

// ConsumerOption konfiguriert einen OnEvent-Konsumenten.
type ConsumerOption func(*reactor)

// Named gibt dem Konsumenten einen stabilen Namen (für RebuildView und
// den Checkpoint). Ohne Named: Model-Name + Pattern.
func Named(name string) ConsumerOption {
	return func(r *reactor) { r.name = name }
}

// checkReactors lehnt doppelte Konsumentennamen ab: beide teilten sich einen
// Checkpoint, und der zweite bekäme nie ein Event.
func (d *DB) checkReactors() error {
	d.reactorMu.Lock()
	defer d.reactorMu.Unlock()
	seen := map[string]bool{}
	for _, r := range d.reactors {
		if seen[r.name] {
			return fmt.Errorf("orm: OnEvent-Konsument %q ist doppelt — mit orm.Named unterscheiden", r.name)
		}
		seen[r.name] = true
	}
	return nil
}

// OnEvent registriert einen persistenten, checkpointed Reaktor: at-least-once,
// Handler müssen idempotent sein. pattern matcht den Event-Kurznamen
// (Glob, z. B. "zone.*"). Registrierung vor StartWorkers.
func OnEvent[T any](d *DB, pattern string, fn func(ctx context.Context, ce CloudEvent, tx Tx) error, opts ...ConsumerOption) {
	r := &reactor{typ: reflect.TypeFor[T](), pattern: pattern, fn: fn}
	for _, o := range opts {
		o(r)
	}
	if r.name == "" {
		r.name = r.typ.Name() + ":" + pattern
	}
	d.reactorMu.Lock()
	d.reactors = append(d.reactors, r)
	d.reactorMu.Unlock()
}

func (d *DB) processReactor(ctx context.Context, r *reactor) error {
	m := d.reg.models[r.typ]
	if m == nil || m.kind != kindEventSourced || m.es.prefix == "" {
		return nil
	}
	consumer := "view:" + r.name
	return d.eachRegion(ctx, m, "worker:view:"+r.name, consumer, func(ctx context.Context, geo string) error {
		return d.reactRegion(ctx, m, r, consumer, geo)
	})
}

// reactRegion stellt dem Reaktor die neuen Events einer Region zu.
func (d *DB) reactRegion(ctx context.Context, m *model, r *reactor, consumer, geo string) error {
	for {
		cp, err := readCheckpoint(ctx, d.qr(), consumer, geo)
		if err != nil {
			return err
		}
		// Reaktoren lesen Hot + Archiv: RebuildView spielt auch bereits
		// archivierte Events erneut ein.
		inGeo, args := d.geoIs(geo, nil)
		query := fmt.Sprintf(`SELECT %s FROM %s WHERE %s AND seq > ? ORDER BY seq LIMIT 500`,
			esEventSelect(m), esEventsFrom(m, true), inGeo)
		batch, err := fetchEventRows(ctx, d.qr(), m, query, append(args, cp.seq))
		if err != nil || len(batch) == 0 {
			return err
		}
		for _, row := range batch {
			ce := d.cloudEvent(m, row)
			name, _, ok := m.es.parseType(ce.Type)
			matched := false
			if ok {
				matched, _ = path.Match(r.pattern, name)
			}
			err := d.Tx(ctx, func(tx Tx) error {
				if matched {
					if err := r.fn(finishing(ctx), ce, tx); err != nil {
						return err
					}
				}
				return advanceCheckpoint(ctx, tx.q(), m, consumer, geo, cp, row.seq)
			})
			if errors.Is(err, errCheckpointMoved) {
				break
			}
			if err != nil {
				return err // Checkpoint bleibt stehen — Retry im nächsten Durchlauf
			}
			cp.seq = row.seq
		}
	}
}

// --- Snapshots ---

// maybeSnapshot erzeugt Snapshots nach der Model-Politik: alle n Events pro
// Aggregat oder spätestens nach SnapshotMaxAge; Aufbewahrung KeepLast.
// Läuft asynchron im Worker — nie im Schreibpfad.
func (d *DB) maybeSnapshot(ctx context.Context, m *model) error {
	if m.opts.snapshotDisabled {
		return nil
	}
	every := m.opts.snapshotEvery
	if every <= 0 {
		every = d.opts.defaultSnapshotEach
	}
	maxAge := m.opts.snapshotMaxAge
	if every <= 0 && maxAge <= 0 {
		return nil
	}
	ev, sn := esEventsTable(m), esSnapsTable(m)

	type candidate struct {
		id     string
		tenant ID
		cur    int64
		oldest time.Time // ältestes Event (Basis für MaxAge ohne Snapshot)
	}
	var cands []candidate
	{
		sel := `"aggregate_id", MAX("aggregate_seq"), MIN("occurred_at")`
		group := `"aggregate_id"`
		if m.tenanted() {
			sel = `"aggregate_id", "tenant_id", MAX("aggregate_seq"), MIN("occurred_at")`
			group = `"aggregate_id", "tenant_id"`
		}
		rows, err := d.qr().QueryContext(ctx, fmt.Sprintf(`SELECT %s FROM %q GROUP BY %s`, sel, ev, group))
		if err != nil {
			return err
		}
		for rows.Next() {
			var c candidate
			var oldest string
			var err error
			if m.tenanted() {
				err = rows.Scan(&c.id, &c.tenant, &c.cur, &oldest)
			} else {
				err = rows.Scan(&c.id, &c.cur, &oldest)
			}
			if err != nil {
				rows.Close()
				return err
			}
			if t, err := time.Parse(time.RFC3339Nano, oldest); err == nil {
				c.oldest = t
			}
			cands = append(cands, c)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}

	type snapState struct {
		seq   int64
		taken time.Time
	}
	snaps := map[string]snapState{}
	{
		rows, err := d.qr().QueryContext(ctx, fmt.Sprintf(
			`SELECT "aggregate_id", MAX("aggregate_seq"), MAX("taken_at") FROM %q GROUP BY "aggregate_id"`, sn))
		if err != nil {
			return err
		}
		for rows.Next() {
			var id, taken string
			var seq int64
			if err := rows.Scan(&id, &seq, &taken); err != nil {
				rows.Close()
				return err
			}
			st := snapState{seq: seq}
			if t, err := time.Parse(time.RFC3339Nano, taken); err == nil {
				st.taken = t
			}
			snaps[id] = st
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}

	now := nowUTC()
	for _, c := range cands {
		st := snaps[c.id]
		if c.cur <= st.seq {
			continue
		}
		need := every > 0 && c.cur-st.seq >= int64(every)
		if !need && maxAge > 0 {
			ref := st.taken
			if ref.IsZero() {
				ref = c.oldest
			}
			need = !ref.IsZero() && now.Sub(ref) >= maxAge
		}
		if !need {
			continue
		}
		if err := d.snapshotAggregate(ctx, m, c.id, c.tenant); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) snapshotAggregate(ctx context.Context, m *model, aggID string, tenant ID) error {
	id, err := ParseID(aggID)
	if err != nil {
		return err
	}
	inst := reflect.New(m.goType)
	agg := wireAggregate(m, inst.Interface(), d, id)
	if err := d.foldInto(ctx, d.qr(), m, agg, tenant, "", 0, nil); err != nil {
		return err
	}
	if agg.version == 0 {
		return nil
	}
	// Der Snapshot residiert wie sein Aggregat: das Geo kommt aus dem
	// Event-Log (Hot, sonst Archiv) — gepinnt seit dem ersten Event.
	geo, err := d.aggregateGeo(ctx, m, aggID)
	if err != nil {
		return err
	}
	return d.Tx(ctx, func(tx Tx) error { return d.saveSnapshot(ctx, tx.q(), m, agg, tenant, geo) })
}

// saveSnapshot schreibt den Zustand als Snapshot und räumt ältere ab.
func (d *DB) saveSnapshot(ctx context.Context, q queryer, m *model, agg *Aggregate, tenant ID, geo string) error {
	state, err := marshalSnapshot(agg.self)
	if err != nil {
		return fmt.Errorf("orm: Snapshot von %s serialisieren: %w", m.name, err)
	}
	sn, aggID := esSnapsTable(m), agg.id.String()
	cols := []string{"aggregate_id", "aggregate_seq", "geo", "taken_at", "state"}
	vals := []any{aggID, agg.version, geo, nowUTC().Format(timeFormat), state}
	if m.tenanted() {
		cols = append(cols, "tenant_id")
		vals = append(vals, tenant.String())
	}
	target := `"aggregate_id", "aggregate_seq"`
	if d.partModel(m) {
		target = `"aggregate_id", "aggregate_seq", "geo"`
	}
	query := insertSQL(sn, cols) + fmt.Sprintf(` ON CONFLICT (%s)
		DO UPDATE SET taken_at = excluded.taken_at, state = excluded.state`, target)
	if _, err := q.ExecContext(ctx, query, vals...); err != nil {
		return err
	}
	prune := fmt.Sprintf(`DELETE FROM %q WHERE aggregate_id = ? AND aggregate_seq NOT IN
		(SELECT aggregate_seq FROM %q WHERE aggregate_id = ? ORDER BY aggregate_seq DESC LIMIT %d)`,
		sn, sn, max(m.opts.snapshotKeepLast, 1))
	_, err = q.ExecContext(ctx, prune, aggID, aggID)
	return err
}

// --- Archivierung ---

// maybeArchive verschiebt Events unterhalb des zweitjüngsten Snapshots in
// die Archiv-Nebentabelle — batchweise, idempotent, nie über den
// Projektions-Checkpoint hinaus (das Read-Model liest nur den Hot-Log).
// Laden bleibt korrekt: Der Normalpfad faltet Snapshot + Hot-Events;
// Historie/Zeitreisen/Rebuilds lesen transparent Hot + Archiv.
func (d *DB) maybeArchive(ctx context.Context, m *model) error {
	if m.opts.snapshotDisabled {
		return nil // ohne Snapshots keine sichere Archiv-Grenze
	}
	ev, arch, sn := esEventsTable(m), esArchiveTable(m), esSnapsTable(m)

	// Archiv-Grenze je Aggregat: der zweitjüngste Snapshot.
	type bound struct {
		id  string
		seq int64
	}
	var bounds []bound
	{
		rows, err := d.qr().QueryContext(ctx, fmt.Sprintf(`
			SELECT s.aggregate_id, MAX(s.aggregate_seq) FROM %q s
			WHERE s.aggregate_seq < (SELECT MAX(s2.aggregate_seq) FROM %q s2 WHERE s2.aggregate_id = s.aggregate_id)
			GROUP BY s.aggregate_id`, sn, sn))
		if err != nil {
			return err
		}
		for rows.Next() {
			var b bound
			if err := rows.Scan(&b.id, &b.seq); err != nil {
				rows.Close()
				return err
			}
			bounds = append(bounds, b)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	if len(bounds) == 0 {
		return nil
	}

	// Projektions-Checkpoints je Geo (Obergrenze der Log-Sequenz).
	cps := map[string]int64{}
	geos, err := d.eventGeos(ctx, m)
	if err != nil {
		return err
	}
	for _, geo := range geos {
		cp, err := getCheckpoint(ctx, d.qr(), "projection:"+m.table, geo)
		if err != nil {
			return err
		}
		cps[geo] = cp
	}

	cols := `"aggregate_id", "aggregate_seq", "geo", "seq", "event_id", "occurred_at", "type_id", "data"`
	if m.tenanted() {
		cols += `, "tenant_id"`
	}
	for _, b := range bounds {
		// Heimat-Geo des Aggregats (Geo-Pinning) für die Checkpoint-Grenze.
		var geo string
		switch err := d.qr().QueryRowContext(ctx,
			fmt.Sprintf(`SELECT geo FROM %q WHERE aggregate_id = ? ORDER BY aggregate_seq DESC LIMIT 1`, ev),
			b.id).Scan(&geo); err {
		case nil:
		case sql.ErrNoRows:
			continue // bereits vollständig archiviert
		default:
			return err
		}
		cp := cps[geo]
		if cp == 0 {
			continue
		}
		err := d.Tx(ctx, func(tx Tx) error {
			move := fmt.Sprintf(`INSERT INTO %q (%s) SELECT %s FROM %q
				WHERE aggregate_id = ? AND aggregate_seq <= ? AND seq <= ? ON CONFLICT DO NOTHING`,
				arch, cols, cols, ev)
			if _, err := tx.q().ExecContext(ctx, move, b.id, b.seq, cp); err != nil {
				return err
			}
			del := fmt.Sprintf(`DELETE FROM %q WHERE aggregate_id = ? AND aggregate_seq <= ? AND seq <= ?`, ev)
			_, err := tx.q().ExecContext(ctx, del, b.id, b.seq, cp)
			return err
		})
		if err != nil {
			return fmt.Errorf("orm: Archivierung %s (%s): %w", m.name, b.id, err)
		}
	}
	return nil
}

// --- Read-your-writes & Rebuild ---

// waitForProjection blockiert, bis die eingebaute Projektion die Position
// erreicht hat — sonst ErrWaitTimeout.
func (d *DB) waitForProjection(ctx context.Context, m *model, pos Position, timeout time.Duration) error {
	// Append hat die Read-Model-Zeile bereits in seiner Transaktion
	// geschrieben — es gibt nichts abzuwarten. Der Checkpoint des Workers
	// zieht nach, aber die Zeile ist ab dem Commit auf jedem Knoten sichtbar.
	if len(pos.seqs) == 0 || pos.projected {
		return nil
	}
	consumer := "projection:" + m.table
	deadline := time.Now().Add(timeout)
	for {
		done := true
		for geo, want := range pos.seqs {
			cp, err := getCheckpoint(ctx, d.qr(), consumer, geo)
			if err != nil {
				return err
			}
			if cp < want {
				done = false
				break
			}
		}
		if done {
			return nil
		}
		if time.Now().After(deadline) {
			return ErrWaitTimeout
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// RebuildProjection baut das Read-Model eines ES-Models komplett neu aus
// dem Event-Strom auf (synchron). Läuft neben Workern und Appends; die Zeilen
// bleiben währenddessen lesbar.
func RebuildProjection[T any](ctx context.Context, h Handle) error {
	d := h.db()
	m := d.reg.models[reflect.TypeFor[T]()]
	if m == nil || m.kind != kindEventSourced {
		return fmt.Errorf("orm: RebuildProjection[%T]: kein registriertes EventSourced-Model", *new(T))
	}
	for after := ""; ; {
		keys, err := d.aggregateKeys(ctx, readQ(h), m, after)
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			break
		}
		err = inTransaction(ctx, h, func(h Handle) error {
			for _, k := range keys {
				if err := d.rebuildAggregate(ctx, h.q(), m, k); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		after = keys[len(keys)-1].id
	}
	_, err := h.q().ExecContext(ctx, fmt.Sprintf(
		`DELETE FROM %q WHERE "id" NOT IN (SELECT aggregate_id FROM %q)`, m.table, esEventsTable(m)))
	return err
}

// RebuildView spielt den Event-Strom erneut durch einen benannten
// OnEvent-Konsumenten (synchron). Handler müssen idempotent sein.
func RebuildView(ctx context.Context, d *DB, name string) error {
	d.reactorMu.Lock()
	var target *reactor
	for _, r := range d.reactors {
		if r.name == name {
			target = r
			break
		}
	}
	d.reactorMu.Unlock()
	if target == nil {
		return fmt.Errorf("orm: unbekannte View %q", name)
	}
	if _, err := d.q().ExecContext(ctx, `DELETE FROM ormpp_checkpoints WHERE consumer = ?`, "view:"+name); err != nil {
		return err
	}
	m := d.reg.models[target.typ]
	if m == nil || m.kind != kindEventSourced || m.es.prefix == "" {
		return nil
	}
	geos, err := d.eventGeos(ctx, m)
	if err != nil {
		return err
	}
	// Ohne Lease: arbeitet ein Worker gleichzeitig, teilt der Checkpoint die
	// Events zwischen beiden auf.
	for _, geo := range geos {
		if err := d.reactRegion(ctx, m, target, "view:"+name, geo); err != nil {
			return err
		}
	}
	return nil
}
