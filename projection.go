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
	"slices"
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

// claimCheckpoint liest den Stand eines Konsumenten und legt seine Zeile vor
// dem ersten Stapel an: Ein Umzug findet sie, auch wenn er ihn nicht kennt.
func (d *DB) claimCheckpoint(ctx context.Context, m *model, consumer, geo string) (checkpoint, error) {
	held, err := hasCheckpoint(ctx, d.qr(), consumer, geo)
	if err != nil {
		return checkpoint{}, err
	}
	if !held {
		err = d.Tx(ctx, func(tx Tx) error {
			// Die Sperre der Region ordnet die Zeile vor oder hinter einen Umzug.
			if err := d.dial.lockGeoSeq(ctx, tx.q(), esEventsTable(m), geo); err != nil {
				return err
			}
			_, err := tx.q().ExecContext(ctx, `INSERT INTO ormpp_checkpoints (consumer, geo, seq, model)
				VALUES (?, ?, 0, ?) ON CONFLICT (consumer, geo) DO NOTHING`, consumer, geo, m.table)
			return err
		})
		if err != nil {
			return checkpoint{}, err
		}
	}
	return readCheckpoint(ctx, d.qr(), consumer, geo)
}

func hasCheckpoint(ctx context.Context, q queryer, consumer, geo string) (bool, error) {
	var n int
	err := q.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM ormpp_checkpoints WHERE consumer = ? AND geo = ?`, consumer, geo).Scan(&n)
	return n > 0, err
}

// errCheckpointMoved: ein anderer Worker war schneller; die Tx mit den
// Wirkungen des Stapels rollt zurück, der Lauf liest den Stand neu.
var errCheckpointMoved = errors.New("orm: Checkpoint wurde inzwischen fortgeschrieben")

// advanceCheckpoint setzt den Checkpoint eines Konsumenten von from auf to,
// aber nur, wenn er noch auf from steht. Eine Lease kann mitten in der Arbeit
// ablaufen; erst diese Bedingung verhindert, dass zwei Worker dieselben
// Events verarbeiten. Die Zeile legt claimCheckpoint an.
func advanceCheckpoint(ctx context.Context, q queryer, m *model, consumer, geo string, from checkpoint, to int64) error {
	res, err := q.ExecContext(ctx,
		`UPDATE ormpp_checkpoints SET seq = ?, model = ? WHERE consumer = ? AND geo = ? AND seq = ? AND epoch = ?`,
		to, m.table, consumer, geo, from.seq, from.epoch)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	return errCheckpointMoved
}

// capCheckpoints senkt die Checkpoints eines Models auf die Spitze des Logs,
// in den genannten Regionen oder, ohne, in allen. Nach dem Löschen oder
// Umziehen von Events vergibt die Region deren Sequenzen neu; ein höherer
// Checkpoint übersprünge die neuen Events. Die Konsumenten stehen in der
// Tabelle, denn diese Instanz muss sie nicht kennen.
func (d *DB) capCheckpoints(ctx context.Context, q queryer, m *model, geos ...string) error {
	consumers := d.consumersOf(m)
	// Ein Konsument, der in einer Region seinen ersten Stapel liest, hat dort
	// noch keine Zeile, an deren epoch er scheitern könnte.
	for _, geo := range geos {
		for _, c := range consumers {
			if _, err := q.ExecContext(ctx, `INSERT INTO ormpp_checkpoints (consumer, geo, seq, model)
				VALUES (?, ?, 0, ?) ON CONFLICT (consumer, geo) DO NOTHING`, c, geo, m.table); err != nil {
				return err
			}
		}
	}
	top := fmt.Sprintf(`(SELECT COALESCE(MAX(e.seq), 0) FROM %q e WHERE e.geo = ormpp_checkpoints.geo)`, esEventsTable(m))
	args := []any{m.table}
	for _, c := range consumers { // Zeilen aus älteren Ständen tragen noch kein Model
		args = append(args, c)
	}
	where := fmt.Sprintf(`(model = ? OR consumer IN (?%s))`, strings.Repeat(", ?", len(consumers)-1))
	if len(geos) > 0 {
		where += ` AND geo IN (` + sqlLits(geos) + `)`
	}
	_, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE ormpp_checkpoints
		SET epoch = epoch + 1, seq = CASE WHEN seq > %[1]s THEN %[1]s ELSE seq END
		WHERE %[2]s`, top, where), args...)
	return err
}

// consumersOf nennt die Konsumenten eines Models, die diese Instanz kennt.
func (d *DB) consumersOf(m *model) []string {
	out := []string{"projection:" + m.table}
	d.reactorMu.Lock()
	defer d.reactorMu.Unlock()
	for _, r := range d.reactors {
		if r.typ == m.goType {
			out = append(out, "view:"+r.name)
		}
	}
	return out
}

// andRegion beschneidet die Abfrage eines Workers auf seine Region ("" = alle). Der
// Wert steht fest im Text, siehe geoIs.
func andRegion(col, region string) string {
	if region == "" {
		return ""
	}
	return ` AND ` + col + ` = ` + sqlLit(region)
}

// workGeos liefert die Regionen eines Workers: seine eigene oder, ohne, alle.
func (d *DB) workGeos(ctx context.Context, m *model, region string) ([]string, error) {
	if region != "" {
		return []string{region}, nil
	}
	return d.eventGeos(ctx, m)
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

// --- Mandantengrenze ---

// Aggregat-IDs stammen auch aus Importen: Gleiche IDs verschiedener Mandanten
// sind verschiedene Aggregate. Was nach aggregate_id greift, nennt den Mandanten.

// aggRef benennt ein Aggregat.
type aggRef struct {
	id     string
	tenant ID // TenantFree: leer
}

// aggColumns sind die Spalten, die ein Aggregat benennen.
func aggColumns(m *model, prefix string) string {
	if !m.tenanted() {
		return prefix + "aggregate_id"
	}
	return prefix + "aggregate_id, " + prefix + "tenant_id"
}

// scanAggRef liest die Spalten von aggColumns, gefolgt von rest.
func scanAggRef(m *model, sc rowScanner, rest ...any) (aggRef, error) {
	var r aggRef
	dest := []any{&r.id}
	if m.tenanted() {
		dest = append(dest, &r.tenant)
	}
	return r, sc.Scan(append(dest, rest...)...)
}

// ownedBy hängt die Mandantenbedingung an (TenantFree: keine).
func ownedBy(m *model, tenant ID, args []any) (string, []any) {
	if !m.tenanted() {
		return "", args
	}
	return ` AND tenant_id = ?`, append(args, tenant.String())
}

// sameOwner verknüpft zwei Tabellen auch über den Mandanten.
func sameOwner(m *model, left, right string) string {
	if !m.tenanted() {
		return ""
	}
	return ` AND ` + left + `.tenant_id = ` + right + `.tenant_id`
}

// ownerKey ergänzt den Schlüssel einer Zeile um den Mandanten.
func ownerKey(m *model, key []string) []string {
	if !m.tenanted() {
		return key
	}
	return append(slices.Clip(key), "tenant_id")
}

// --- Eingebaute Projektion (Read-Model) ---

func (w *regionWorker) processProjection(ctx context.Context, m *model) error {
	consumer := "projection:" + m.table
	return w.eachRegion(ctx, m, "worker:es:"+m.table, consumer, func(ctx context.Context, geo string) error {
		return w.projectRegion(ctx, m, consumer, geo)
	})
}

// projectBatch begrenzt, wie viele Events ein Projektionsschritt einliest:
// ein Rückstand (neue Instanz, lange Pause) landet nicht auf einmal im
// Speicher und in einer einzigen Transaktion.
const projectBatch = 1000

// projectRegion bringt das Read-Model einer Region auf den Stand des Logs,
// in Stapeln von projectBatch Events.
func (w *regionWorker) projectRegion(ctx context.Context, m *model, consumer, geo string) error {
	for {
		done, err := w.projectRegionBatch(ctx, m, consumer, geo)
		if errors.Is(err, errCheckpointMoved) {
			continue
		}
		if err != nil || done {
			return err
		}
	}
}

func (w *regionWorker) projectRegionBatch(ctx context.Context, m *model, consumer, geo string) (done bool, err error) {
	cp, err := w.claimCheckpoint(ctx, m, consumer, geo)
	if err != nil {
		return false, err
	}
	var order []aggRef
	seen := map[aggRef]bool{}
	var last int64
	inGeo, args := w.geoIs(geo, nil)
	query := fmt.Sprintf(`SELECT %s, seq FROM %q WHERE %s AND seq > ? ORDER BY seq LIMIT %d`,
		aggColumns(m, ""), esEventsTable(m), inGeo, projectBatch)
	rows, err := w.qr().QueryContext(ctx, query, append(args, cp.seq)...)
	if err != nil {
		return false, err
	}
	var events int
	for rows.Next() {
		var seq int64
		t, err := scanAggRef(m, rows, &seq)
		if err != nil {
			rows.Close()
			return false, err
		}
		if !seen[t] {
			seen[t] = true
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
	w.projected[m] = true
	var broken []error
	err = w.Tx(ctx, func(tx Tx) (err error) {
		broken, err = eachAggregate(ctx, tx, order, func(t aggRef) error {
			return w.projectAggregate(ctx, tx.q(), m, t.id, t.tenant, geo)
		})
		if err != nil {
			return err
		}
		return advanceCheckpoint(ctx, tx.q(), m, consumer, geo, cp, last)
	})
	if err == nil && len(broken) > 0 {
		slog.Error("orm: Aggregate nicht projiziert, sie werden nachgeholt",
			"model", m.name, "anzahl", len(broken), "fehler", errors.Join(broken...))
		w.reconciled[m] = false
	}
	return events < projectBatch, err
}

// projectAggregate faltet ein Aggregat der Region geo und schreibt es ins Read-Model.
func (d *DB) projectAggregate(ctx context.Context, q queryer, m *model, aggID string, tenant ID, geo string) error {
	id, err := ParseID(aggID)
	if err != nil {
		return aggregateFault(err)
	}
	inst := reflect.New(m.goType)
	agg := wireAggregate(m, inst.Interface(), d, id)
	if err := d.foldInto(ctx, q, m, agg, tenant, geo, 0, nil); err != nil {
		return err
	}
	if agg.version == 0 {
		return nil
	}
	// Seit dem Falten kann ein Umzug das Aggregat verlegt haben; die Zeile
	// entstünde sonst in der alten Region ein zweites Mal.
	if held, err := d.holdHome(ctx, q, m, aggID, tenant, agg.version, geo); err != nil || !held {
		return err
	}
	return d.upsertReadModel(ctx, q, m, aggID, tenant, geo, inst.Elem(), agg.version)
}

// rebuildAggregate faltet ein Aggregat ab dem ersten Event, ohne Snapshot,
// und ersetzt Read-Model-Zeile und Snapshots: beide können noch den Zustand
// einer früheren Fassung von Apply tragen.
func (d *DB) rebuildAggregate(ctx context.Context, q queryer, m *model, key aggKey) error {
	id, err := ParseID(key.id)
	if err != nil {
		return aggregateFault(err)
	}
	inst := reflect.New(m.goType)
	agg := wireAggregate(m, inst.Interface(), d, id)
	if err := d.foldEvents(ctx, q, m, agg, key.tenant, "", math.MaxInt64, nil); err != nil {
		return err
	}
	if key.geo, err = d.holdRegion(ctx, q, m, key, agg.version); err != nil {
		return err
	}
	owned, args := ownedBy(m, key.tenant, []any{key.id})
	res, err := q.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %q WHERE aggregate_id = ?%s`, esSnapsTable(m), owned), args...)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n > 0 && m.snapshots() {
		if err := d.saveSnapshot(ctx, q, m, agg, key.tenant, key.geo); err != nil {
			return err
		}
	}
	// Die Zeile hat meist schon diese Version; ohne das Zurücksetzen bliebe
	// sie stehen. Ein gleichzeitiger Append gewinnt über seine höhere Version.
	owned, args = ownedBy(m, key.tenant, []any{key.id, agg.version})
	if _, err := q.ExecContext(ctx, fmt.Sprintf(
		`UPDATE %q SET "aggregate_seq" = 0 WHERE "id" = ? AND "aggregate_seq" <= ?%s`, m.table, owned), args...); err != nil {
		return err
	}
	return d.upsertReadModel(ctx, q, m, key.id, key.tenant, key.geo, inst.Elem(), agg.version)
}

// holdRegion hält die Region fest, in der das Aggregat jetzt liegt: Seit dem
// Lesen der Schlüssel kann ein Umzug es verlegt haben.
func (d *DB) holdRegion(ctx context.Context, q queryer, m *model, key aggKey, version int64) (string, error) {
	owned, args := ownedBy(m, key.tenant, []any{key.id})
	now := fmt.Sprintf(`SELECT geo FROM %q WHERE aggregate_id = ?%s ORDER BY aggregate_seq DESC LIMIT 1`,
		esEventsTable(m), owned)
	for range appendRetries {
		held, err := d.holdEvent(ctx, q, m, key.id, key.tenant, version, key.geo)
		if err != nil || held {
			return key.geo, err
		}
		if err := q.QueryRowContext(ctx, now, args...).Scan(&key.geo); err != nil {
			return "", err
		}
	}
	return "", errHomeMoved
}

type aggKey struct {
	aggRef
	geo string
}

// aggregateKeys liest die Aggregate der nächsten rebuildBatch IDs nach after,
// bei gleicher ID eines je Mandant. Die Grenze kommt aus dem Primärschlüssel,
// sonst sortierte jeder Stapel den ganzen Rest.
func (d *DB) aggregateKeys(ctx context.Context, q queryer, m *model, after string) ([]aggKey, error) {
	ev := esEventsTable(m)
	rows, err := q.QueryContext(ctx, fmt.Sprintf(`SELECT %[1]s, MAX(geo) FROM %[2]q
		WHERE aggregate_id > ? AND aggregate_id <= (SELECT MAX(n.aggregate_id) FROM
			(SELECT DISTINCT aggregate_id FROM %[2]q WHERE aggregate_id > ? ORDER BY aggregate_id LIMIT %[3]d) n)
		GROUP BY %[1]s ORDER BY %[1]s`, aggColumns(m, ""), ev, rebuildBatch), after, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []aggKey
	for rows.Next() {
		var k aggKey
		if k.aggRef, err = scanAggRef(m, rows, &k.geo); err != nil {
			return nil, err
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
			return nil, aggregateFault(err)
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
	query := fmt.Sprintf(` ON CONFLICT (%s) DO UPDATE SET %s WHERE %q."aggregate_seq" < excluded."aggregate_seq"`,
		target, strings.Join(updates, ", "), m.table)
	return query + sameOwner(m, fmt.Sprintf("%q", m.table), "excluded")
}

// reconcileProjection projiziert Aggregate nach, deren Read-Model-Zeile
// fehlt oder hinter dem Hot-Log zurückliegt.
//
// Ein Sicherheitsnetz, kein Normalfall: Append schreibt die Zeile selbst
// (inline), der Worker zieht nach. Bleibt trotzdem etwas liegen — ein
// übersprungener Checkpoint, ein Rebuild, das abbrach —, holt dieser
// Durchlauf es nach, statt es dauerhaft zu verlieren. Er läuft einmal je
// Instanz, Model und Region, sobald sie die Projektions-Lease hält.
func (d *DB) reconcileProjection(ctx context.Context, m *model, region string) error {
	group := aggColumns(m, "e.") + `, r."aggregate_seq"`
	query := fmt.Sprintf(`SELECT %s FROM %q e LEFT JOIN %q r ON r."id" = e."aggregate_id"%s%s
		WHERE 1 = 1%s GROUP BY %s HAVING r."aggregate_seq" IS NULL OR r."aggregate_seq" < MAX(e."aggregate_seq")`,
		aggColumns(m, "e."), esEventsTable(m), m.table, sameOwner(m, "r", "e"), andRegion("r.geo", region),
		andRegion("e.geo", region), group)
	var todo []aggRef
	rows, err := d.qr().QueryContext(ctx, query)
	if err != nil {
		return err
	}
	for rows.Next() {
		b, err := scanAggRef(m, rows)
		if err != nil {
			rows.Close()
			return err
		}
		todo = append(todo, b)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	return keepGoing(todo, func(b aggRef) error {
		geo, err := d.aggregateGeo(ctx, m, b.id, b.tenant, region)
		if err != nil {
			return err
		}
		return d.Tx(ctx, func(tx Tx) error {
			return d.projectAggregate(ctx, tx.q(), m, b.id, b.tenant, geo)
		})
	})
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
// Checkpoint, und der zweite bekäme nie ein Event. Ein ungültiges Muster passte
// auf keines, der Checkpoint liefe trotzdem weiter.
func (d *DB) checkReactors() error {
	d.reactorMu.Lock()
	defer d.reactorMu.Unlock()
	seen := map[string]bool{}
	for _, r := range d.reactors {
		if seen[r.name] {
			return fmt.Errorf("orm: OnEvent-Konsument %q ist doppelt — mit orm.Named unterscheiden", r.name)
		}
		seen[r.name] = true
		if _, err := r.matches(""); err != nil {
			return err
		}
	}
	return nil
}

func (r *reactor) matches(name string) (bool, error) {
	ok, err := path.Match(r.pattern, name)
	if err != nil {
		return false, fmt.Errorf("orm: OnEvent-Konsument %q: ungültiges Muster %q: %w", r.name, r.pattern, err)
	}
	return ok, nil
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

func (w *regionWorker) processReactor(ctx context.Context, r *reactor) error {
	m := w.reg.models[r.typ]
	if m == nil || m.kind != kindEventSourced || m.es.prefix == "" {
		return nil
	}
	consumer := "view:" + r.name
	return w.eachRegion(ctx, m, "worker:view:"+r.name, consumer, func(ctx context.Context, geo string) error {
		return w.reactRegion(ctx, m, r, consumer, geo)
	})
}

// reactRegion stellt dem Reaktor die neuen Events einer Region zu.
func (d *DB) reactRegion(ctx context.Context, m *model, r *reactor, consumer, geo string) error {
	for limit := eventPage; ; {
		cp, err := d.claimCheckpoint(ctx, m, consumer, geo)
		if err != nil {
			return err
		}
		// Reaktoren lesen Hot + Archiv: RebuildView spielt auch bereits
		// archivierte Events erneut ein.
		inGeo, args := d.geoIs(geo, nil)
		query := fmt.Sprintf(`SELECT %s FROM %s WHERE %s AND seq > ? ORDER BY seq LIMIT %d`,
			esEventSelect(m), esEventsFrom(m, true), inGeo, limit)
		batch, err := fetchEventRows(ctx, d.qr(), m, query, append(args, cp.seq))
		if err != nil || len(batch) == 0 {
			return err
		}
		limit = nextPage(limit, batch)
		// Erst nach den Events gelesen: Zu jedem Event eines noch offenen Imports
		// ist dessen Marke dann sichtbar.
		imports, err := d.importMarks(ctx)
		if err != nil {
			return err
		}
		for _, row := range batch {
			unfinished, importing := imports[row.tenant.String()]
			if importing && unfinished.running {
				return nil // der Checkpoint wartet, bis der Import fertig ist
			}
			ce, err := d.readEvent(ctx, d.qr(), m, row)
			if err != nil {
				return err // Checkpoint bleibt stehen
			}
			name, _, ok := m.es.parseType(ce.Type)
			matched, err := r.matches(name)
			if err != nil {
				return err
			}
			matched = matched && ok && !importing
			err = d.Tx(ctx, func(tx Tx) error {
				if importing {
					// Der nächste Versuch ersetzt diese Events, sie gelten nicht.
					if same, err := closeImport(ctx, tx.q(), row.tenant, unfinished); err != nil {
						return err
					} else if !same {
						return errCheckpointMoved
					}
				}
				if matched {
					if err := withoutPanic(func() error { return r.fn(finishing(ctx), ce, tx) }); err != nil {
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
func (d *DB) maybeSnapshot(ctx context.Context, m *model, region string) error {
	if !m.snapshots() {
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
		aggRef
		cur    int64
		oldest time.Time // ältestes Event (Basis für MaxAge ohne Snapshot)
	}
	var cands []candidate
	{
		rows, err := d.qr().QueryContext(ctx, fmt.Sprintf(
			`SELECT %[1]s, MAX("aggregate_seq"), MIN("occurred_at") FROM %[2]q WHERE 1 = 1%[3]s GROUP BY %[1]s`,
			aggColumns(m, ""), ev, andRegion("geo", region)))
		if err != nil {
			return err
		}
		for rows.Next() {
			var c candidate
			var oldest string
			var err error
			if c.aggRef, err = scanAggRef(m, rows, &c.cur, &oldest); err != nil {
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
	snaps := map[aggRef]snapState{}
	{
		rows, err := d.qr().QueryContext(ctx, fmt.Sprintf(
			`SELECT %[1]s, MAX("aggregate_seq"), MAX("taken_at") FROM %[2]q WHERE 1 = 1%[3]s GROUP BY %[1]s`,
			aggColumns(m, ""), sn, andRegion("geo", region)))
		if err != nil {
			return err
		}
		for rows.Next() {
			var taken string
			var seq int64
			ref, err := scanAggRef(m, rows, &seq, &taken)
			if err != nil {
				rows.Close()
				return err
			}
			st := snapState{seq: seq}
			if t, err := time.Parse(time.RFC3339Nano, taken); err == nil {
				st.taken = t
			}
			snaps[ref] = st
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}

	now, taken := nowUTC(), 0
	return keepGoing(cands, func(c candidate) error {
		st := snaps[c.aggRef]
		if taken == maintainBatch || c.cur <= st.seq {
			return nil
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
			return nil
		}
		if err := d.snapshotAggregate(ctx, m, c.id, c.tenant, region); err != nil {
			return err
		}
		taken++
		return nil
	})
}

func (d *DB) snapshotAggregate(ctx context.Context, m *model, aggID string, tenant ID, region string) error {
	id, err := ParseID(aggID)
	if err != nil {
		return aggregateFault(err)
	}
	inst := reflect.New(m.goType)
	agg := wireAggregate(m, inst.Interface(), d, id)
	if err := d.foldInto(ctx, d.qr(), m, agg, tenant, region, 0, nil); err != nil {
		return err
	}
	if agg.version == 0 {
		return nil
	}
	// Der Snapshot residiert wie sein Aggregat: das Geo kommt aus dem
	// Event-Log (Hot, sonst Archiv) — gepinnt seit dem ersten Event.
	geo, err := d.aggregateGeo(ctx, m, aggID, tenant, region)
	if err != nil {
		return err
	}
	return d.Tx(ctx, func(tx Tx) error {
		return d.saveSnapshot(ctx, tx.q(), m, agg, tenant, geo)
	})
}

// holdEvent sperrt das Event (aggID, seq) bis zum Ende der Tx: Weder ein Umzug
// noch ein Purge entfernt es dann unter dem Schreiber. false heißt, es ist weg.
// holdHome genügt dafür nicht, es prüft nur partitionierte Tabellen.
func (d *DB) holdEvent(ctx context.Context, q queryer, m *model, aggID string, tenant ID, seq int64, geo string) (bool, error) {
	owned, args := ownedBy(m, tenant, []any{aggID, seq})
	query := fmt.Sprintf(`SELECT 1 FROM %q WHERE aggregate_id = ? AND aggregate_seq = ?%s`, esEventsTable(m), owned)
	inGeo, args := d.geoIs(geo, args)
	query += ` AND ` + inGeo
	if d.dial.forUpdate() != "" { // SQLite hat ohnehin nur einen Schreiber
		query += ` FOR SHARE`
	}
	var held int
	err := q.QueryRowContext(ctx, query, args...).Scan(&held)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// saveSnapshot schreibt den Zustand als Snapshot und räumt ältere ab, aber nur,
// solange es das Event dazu noch gibt.
func (d *DB) saveSnapshot(ctx context.Context, q queryer, m *model, agg *Aggregate, tenant ID, geo string) error {
	held, err := d.holdEvent(ctx, q, m, agg.id.String(), tenant, agg.version, geo)
	if err != nil || !held {
		return err
	}
	state, err := marshalSnapshot(m, agg.self)
	if err != nil {
		return aggregateFault(fmt.Errorf("orm: Snapshot von %s serialisieren: %w", m.name, err))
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
	if m.tenanted() {
		query += fmt.Sprintf(` WHERE %q.tenant_id = excluded.tenant_id`, sn)
	}
	if _, err := q.ExecContext(ctx, query, vals...); err != nil {
		return err
	}
	return d.pruneSnapshots(ctx, q, m, aggID, tenant, geo)
}

// pruneSnapshots räumt die Stände eines Aggregats bis auf die jüngsten ab.
func (d *DB) pruneSnapshots(ctx context.Context, q queryer, m *model, aggID string, tenant ID, geo string) error {
	inGeo, args := d.geoIs(geo, []any{aggID})
	owned, args := ownedBy(m, tenant, args)
	prune := fmt.Sprintf(`DELETE FROM %[1]q WHERE aggregate_id = ? AND %[2]s AND aggregate_seq NOT IN
		(SELECT aggregate_seq FROM %[1]q WHERE aggregate_id = ? AND %[2]s ORDER BY aggregate_seq DESC LIMIT %[3]d)`,
		esSnapsTable(m), inGeo+owned, max(m.opts.snapshotKeepLast, 1))
	_, err := q.ExecContext(ctx, prune, append(args, args...)...)
	return err
}

// --- Archivierung ---

// maybeArchive verschiebt Events unterhalb des zweitjüngsten Snapshots in
// die Archiv-Nebentabelle — batchweise, idempotent, nie über den
// Projektions-Checkpoint hinaus (das Read-Model liest nur den Hot-Log).
// Laden bleibt korrekt: Der Normalpfad faltet Snapshot + Hot-Events;
// Historie/Zeitreisen/Rebuilds lesen transparent Hot + Archiv.
func (d *DB) maybeArchive(ctx context.Context, m *model, region string) error {
	if !m.snapshots() {
		return nil // ohne Snapshots keine sichere Archiv-Grenze
	}
	jobs, err := d.archiveCandidates(ctx, m, region)
	if err != nil {
		return err
	}
	return keepGoing(jobs, func(j archiveJob) error {
		err := d.Tx(ctx, func(tx Tx) error { return d.archiveAggregate(ctx, tx.q(), m, j) })
		if err != nil {
			return fmt.Errorf("orm: Archivierung %s: %w", m.name, err)
		}
		return nil
	})
}

// archiveJob: die Events eines Aggregats bis bound, soweit die Projektion der
// Region geo sie gelesen hat.
type archiveJob struct {
	aggRef
	geo               string
	bound, checkpoint int64
}

// archiveCandidates liefert die Aggregate, deren ältestes Event im Hot-Log
// unter der Archiv-Grenze liegt: der zweitjüngste Snapshot.
func (d *DB) archiveCandidates(ctx context.Context, m *model, region string) ([]archiveJob, error) {
	ev, sn := esEventsTable(m), esSnapsTable(m)
	bounds := fmt.Sprintf(`SELECT %[1]s, MAX(s.aggregate_seq) AS bound FROM %[2]q s
		WHERE s.aggregate_seq < (SELECT MAX(s2.aggregate_seq) FROM %[2]q s2
			WHERE s2.aggregate_id = s.aggregate_id%[3]s%[4]s)%[5]s
		GROUP BY %[1]s`,
		aggColumns(m, "s."), sn, sameOwner(m, "s2", "s"), andRegion("s2.geo", region), andRegion("s.geo", region))
	query := fmt.Sprintf(`SELECT %[1]s, b.bound, e.geo, c.seq FROM (%[2]s) b
		JOIN %[3]q e ON e.aggregate_id = b.aggregate_id%[4]s AND e.aggregate_seq =
			(SELECT MIN(f.aggregate_seq) FROM %[3]q f WHERE f.aggregate_id = b.aggregate_id%[5]s%[6]s)
		JOIN ormpp_checkpoints c ON c.consumer = ? AND c.geo = e.geo
		WHERE e.aggregate_seq <= b.bound AND e.seq <= c.seq%[7]s LIMIT %[8]d`,
		aggColumns(m, "b."), bounds, ev, sameOwner(m, "e", "b"), sameOwner(m, "f", "b"),
		andRegion("f.geo", region), andRegion("e.geo", region), maintainBatch)
	rows, err := d.qr().QueryContext(ctx, query, "projection:"+m.table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []archiveJob
	for rows.Next() {
		var j archiveJob
		if j.aggRef, err = scanAggRef(m, rows, &j.bound, &j.geo, &j.checkpoint); err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

// archiveAggregate kopiert die Events ins Archiv und löscht sie im Hot-Log.
func (d *DB) archiveAggregate(ctx context.Context, q queryer, m *model, j archiveJob) error {
	ev, arch := esEventsTable(m), esArchiveTable(m)
	inGeo, args := d.geoIs(j.geo, []any{j.id, j.bound, j.checkpoint})
	owned, args := ownedBy(m, j.tenant, args)
	which := `aggregate_id = ? AND aggregate_seq <= ? AND seq <= ? AND ` + inGeo + owned
	// Ein Umzug zwischen Kopieren und Löschen ließe die Events doppelt zurück, ein
	// Purge die Kopie: Beide warten auf die gesperrten Zeilen.
	lock := fmt.Sprintf(`SELECT seq FROM %q WHERE %s%s`, ev, which, d.dial.forUpdate())
	if _, err := q.ExecContext(ctx, lock, args...); err != nil {
		return err
	}
	move := fmt.Sprintf(`INSERT INTO %[1]q (%[2]s) SELECT %[2]s FROM %[3]q WHERE %[4]s ON CONFLICT DO NOTHING`,
		arch, esEventSelect(m), ev, which)
	if _, err := q.ExecContext(ctx, move, args...); err != nil {
		return err
	}
	// Gelöscht wird nur, was im Archiv der Region steht.
	del := fmt.Sprintf(`DELETE FROM %[1]q WHERE %[2]s AND EXISTS (SELECT 1 FROM %[3]q a
		WHERE a.aggregate_id = %[1]q.aggregate_id AND a.aggregate_seq = %[1]q.aggregate_seq%[4]s%[5]s)`,
		ev, which, arch, sameOwner(m, "a", fmt.Sprintf("%q", ev)), andRegion("a.geo", j.geo))
	_, err := q.ExecContext(ctx, del, args...)
	return err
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
	var broken []error
	for after := ""; ; {
		keys, err := d.aggregateKeys(ctx, readQ(h), m, after)
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			break
		}
		var failed []error
		err = inTransaction(ctx, h, func(h Handle) (err error) {
			failed, err = eachAggregate(ctx, h, keys, func(k aggKey) error {
				return d.rebuildAggregate(ctx, h.q(), m, k)
			})
			return err
		})
		if err != nil {
			return err
		}
		broken = append(broken, failed...)
		after = keys[len(keys)-1].id
	}
	return errors.Join(append(broken, d.deleteOrphanedRows(ctx, h.q(), m))...)
}

// deleteOrphanedRows entfernt Read-Model-Zeilen ohne Ereignisse ihres Mandanten.
func (d *DB) deleteOrphanedRows(ctx context.Context, q queryer, m *model) error {
	_, err := q.ExecContext(ctx, fmt.Sprintf(
		`DELETE FROM %[1]q WHERE NOT EXISTS (SELECT 1 FROM %[2]q e WHERE e.aggregate_id = %[1]q."id"%[3]s)`,
		m.table, esEventsTable(m), sameOwner(m, "e", fmt.Sprintf("%q", m.table))))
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
