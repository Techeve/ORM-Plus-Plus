package orm

import (
	"context"
	"fmt"
	"iter"
	"reflect"
	"slices"
)

// rowsPerInsert ist die größte Zahl Zeilen je INSERT. Jede Anweisung ist ein Weg
// zur Datenbank, auf YugabyteDB dazu eine eigene Abstimmung im Cluster.
const rowsPerInsert = 500

// insertPlan ist ein INSERT mit fester Spaltenreihenfolge.
type insertPlan struct {
	table string
	cols  []string
	kinds []colKind
}

func (p insertPlan) one() string { return insertSQL(p.table, p.cols) }

// insertRows schreibt Zeilen in einer Transaktion.
func insertRows(ctx context.Context, h Handle, p insertPlan, rows [][]any) error {
	if !h.db().writesInBulk() {
		return execEach(ctx, h, p.one(), rows)
	}
	many := fmt.Sprintf("INSERT INTO %q (%s) SELECT * FROM %s", p.table, quoteAll(p.cols...), h.db().dial.unnest(p.kinds))
	for batch := range insertBatches(rows) {
		if _, err := h.q().ExecContext(ctx, many, columnArrays(batch)...); err != nil {
			return err
		}
	}
	return nil
}

// insertBatches teilt nach Zeilen und Bytes: Eine Nachricht an die Datenbank hat
// eine Obergrenze. Eine Zeile kommt immer durch.
func insertBatches(rows [][]any) iter.Seq[[][]any] {
	return func(yield func([][]any) bool) {
		start, size := 0, 0
		for i, row := range rows {
			next := rowBytes(row)
			if i > start && (i-start == rowsPerInsert || size+next > batchBytes) {
				if !yield(rows[start:i]) {
					return
				}
				start, size = i, 0
			}
			size += next
		}
		if start < len(rows) {
			yield(rows[start:])
		}
	}
}

// rowBytes schätzt, was eine Zeile in der Anweisung belegt.
func rowBytes(row []any) (size int) {
	for _, v := range row {
		switch v := v.(type) {
		case string:
			size += len(v)
		case []byte:
			size += len(v)
		default:
			size += 8
		}
	}
	return size
}

// writesInBulk: Jenseits eines Netzes spart jede Anweisung mit vielen Zeilen
// Wege. SQLite läuft im eigenen Prozess, dort ist Zeile für Zeile schneller.
func (d *DB) writesInBulk() bool { return d.dial.unnest(nil) != "" }

// columnArrays dreht Zeilen in eine Liste je Spalte.
func columnArrays(rows [][]any) []any {
	args := make([]any, len(rows[0]))
	for c := range args {
		column := make([]any, len(rows))
		for i, row := range rows {
			column[i] = row[c]
		}
		args[c] = column
	}
	return args
}

// execEach führt eine vorbereitete Anweisung für jede Zeile aus.
func execEach(ctx context.Context, h Handle, query string, rows [][]any) error {
	stmt, err := h.(*txHandle).tx.PrepareContext(ctx, h.db().dial.rebind(query))
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for _, vals := range rows {
		if _, err := stmt.ExecContext(ctx, vals...); err != nil {
			return err
		}
	}
	return nil
}

// refBatch sammelt die Verweise mehrerer Zeilen, damit jedes Ziel nur einmal
// und alle Ziele eines Feldes zusammen nachgeschlagen werden.
type refBatch struct {
	open    map[*field][]string // noch nicht geprüfte Ziele
	known   map[*field]map[string]bool
	pending map[string]bool // Zeilen desselben Stapels, noch nicht geschrieben
	fromLog bool            // Import: ES-Ziele stehen erst im Log, die Read-Models entstehen am Ende
}

func newRefBatch() *refBatch {
	return &refBatch{open: map[*field][]string{}, known: map[*field]map[string]bool{}, pending: map[string]bool{}}
}

func (b *refBatch) add(m *model, f *field, target string) {
	if b.known[f][target] || f.ref == m && b.pending[target] {
		return
	}
	if b.known[f] == nil {
		b.known[f] = map[string]bool{}
	}
	b.known[f][target] = true
	b.open[f] = append(b.open[f], target)
}

// check schlägt die gesammelten Verweise der Felder von m im Tenant nach.
func (b *refBatch) check(ctx context.Context, h Handle, m *model, tenant ID) error {
	missing, err := b.missing(ctx, h, m, tenant)
	if err == nil && len(missing) > 0 {
		err = refError(m, missing[0].f, missing[0].target)
	}
	return err
}

// missing liefert die gesammelten Ziele, die es im Tenant nicht gibt.
func (b *refBatch) missing(ctx context.Context, h Handle, m *model, tenant ID) ([]rowRef, error) {
	d := h.db()
	var missing []rowRef
	for _, f := range m.fields {
		targets := b.open[f]
		delete(b.open, f)
		var found []string
		for in, args := range inIDs(targets) {
			query := b.targetQuery(f.ref) + in
			if f.ref.tenanted() {
				query += ` AND tenant_id = ?`
				args = append(args, tenant.String())
			}
			query, args = d.scopeToHome(ctx, f.ref, query, args)
			if d.locksRef(f) {
				query += d.dial.forKeyShare()
			}
			part, err := queryStrings(ctx, readQ(h), query, args)
			if err != nil {
				return nil, err
			}
			found = append(found, part...)
		}
		for _, target := range targets {
			if !slices.Contains(found, target) {
				missing = append(missing, rowRef{f: f, target: target})
			}
		}
	}
	return missing, nil
}

// targetQuery endet auf der Schlüsselspalte, die IN-Liste folgt.
func (b *refBatch) targetQuery(target *model) string {
	if b.fromLog && target.kind == kindEventSourced {
		return fmt.Sprintf(`SELECT DISTINCT "aggregate_id" FROM %q WHERE "aggregate_id"`, esEventsTable(target))
	}
	return fmt.Sprintf("SELECT %q FROM %q WHERE %q", target.pkColumn(), target.table, target.pkColumn())
}

func refError(m *model, f *field, target string) error {
	return fmt.Errorf("%w: %s.%s → %s(%s)", ErrInvalidReference, m.name, f.name, f.refModel, target)
}

func (r *repo[T]) InsertMany(ctx context.Context, entities []*T, opts ...BatchOption) error {
	bo := batchOptions{}
	for _, o := range opts {
		o(&bo)
	}
	// In der Tx der Anwendung gibt es keine Teil-Commits: alles oder nichts.
	if bo.chunk <= 0 || r.h.inTx() {
		bo.chunk = max(1, len(entities))
	}
	tenant, geo, err := r.scope(ctx)
	if err != nil {
		return err
	}
	entities, err = r.parentsFirst(entities)
	if err != nil {
		return fmt.Errorf("orm: InsertMany nach 0 Zeilen: %w", err)
	}
	done := 0
	for chunk := range slices.Chunk(entities, bo.chunk) {
		err := allOrNothing(ctx, r.h, func(h Handle) error {
			many := &repo[T]{h: h, m: r.m, refs: newRefBatch(), batch: batchValues{}}
			for batch := range slices.Chunk(chunk, rowsPerInsert) {
				if err := many.insertBatch(ctx, batch, tenant, geo); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("orm: InsertMany nach %d Zeilen: %w", done, err)
		}
		done += len(chunk)
	}
	return nil
}

// parentsFirst stellt jede Zeile hinter die Zeilen des Aufrufs, auf die sie im
// eigenen Model zeigt; sonst bleibt die Reihenfolge. Das Slice bleibt unberührt.
func (r *repo[T]) parentsFirst(entities []*T) ([]*T, error) {
	if len(r.m.selfRefs) == 0 {
		return entities, nil
	}
	order, cycle := parentOrder(r.parentsOf(entities))
	if cycle >= 0 {
		return nil, fmt.Errorf("%w: %s: Verweise im Kreis bei entities[%d]", ErrInvalidReference, r.m.name, cycle)
	}
	out := make([]*T, len(order))
	for i, at := range order {
		out[i] = entities[at]
	}
	return out, nil
}

// parentsOf nennt je Zeile die Zeilen des Aufrufs, auf die sie zeigt.
func (r *repo[T]) parentsOf(entities []*T) [][]int {
	byID, byAddr := map[ID]int{}, map[*ID]int{}
	for i, e := range entities {
		pk := reflect.ValueOf(e).Elem().FieldByIndex(r.m.pk.index)
		byAddr[pk.Addr().Interface().(*ID)] = i
		if id := pk.Interface().(ID); !id.IsZero() {
			byID[id] = i
		}
	}
	parents := make([][]int, len(entities))
	for i, e := range entities {
		rv := reflect.ValueOf(e).Elem()
		for _, f := range r.m.selfRefs {
			if at, ok := referencedRow(rv.FieldByIndex(f.index), byID, byAddr); ok {
				parents[i] = append(parents[i], at)
			}
		}
	}
	return parents
}

// referencedRow findet die gemeinte Zeile über den Zeiger auf ihre ID, die noch
// leer sein darf, sonst über den Wert.
func referencedRow(ref reflect.Value, byID map[ID]int, byAddr map[*ID]int) (int, bool) {
	if ref.Kind() == reflect.Pointer {
		if ref.IsNil() {
			return 0, false
		}
		ref = ref.Elem()
		if at, ok := byAddr[ref.Addr().Interface().(*ID)]; ok {
			return at, true
		}
	}
	at, ok := byID[ref.Interface().(ID)]
	return at, ok
}

// parentOrder sortiert topologisch und stabil; cycle ist eine Zeile in einem Kreis, sonst -1.
// Ohne Rekursion, weil eine Kette so lang wie der ganze Aufruf sein kann.
func parentOrder(parents [][]int) (order []int, cycle int) {
	const waiting, placed = 1, 2
	state := make([]byte, len(parents))
	order = make([]int, 0, len(parents))
	var path []int
	for start := range parents {
		if state[start] != placed {
			path = append(path, start)
		}
		for len(path) > 0 {
			at := path[len(path)-1]
			state[at] = waiting
			next := slices.IndexFunc(parents[at], func(p int) bool { return state[p] != placed })
			if next < 0 {
				state[at], order, path = placed, append(order, at), path[:len(path)-1]
				continue
			}
			parent := parents[at][next]
			if state[parent] == waiting {
				return nil, parent
			}
			path = append(path, parent)
		}
	}
	return order, -1
}

func (r *repo[T]) insertBatch(ctx context.Context, entities []*T, tenant ID, geo string) error {
	rows := make([][]any, len(entities))
	clear(r.refs.pending)
	clear(r.batch) // frühere Stapel stehen schon in der Tabelle
	var supplied []string
	for i, e := range entities {
		check := r.checksKey(ctx, reflect.ValueOf(e).Elem())
		vals, err := r.prepareWrite(ctx, e, tenant, geo)
		if err != nil {
			return err
		}
		if err := r.checkLimits(ctx, reflect.ValueOf(e).Elem(), tenant, r.m.fields, vals, false); err != nil {
			return err
		}
		if err := r.checkUniques(ctx, e, tenant, nil); err != nil {
			return err
		}
		rows[i] = vals
		pk, _ := rawString(vals[r.m.pkPos])
		if check {
			if r.refs.pending[pk] {
				return r.keyConflict()
			}
			supplied = append(supplied, pk)
		}
		r.refs.pending[pk] = true
	}
	if err := r.keysFree(ctx, supplied...); err != nil {
		return err
	}
	if err := r.refs.check(ctx, r.h, r.m, tenant); err != nil {
		return err
	}
	if err := insertRows(ctx, r.h, r.m.sqlc.rows, rows); err != nil {
		return constraintErr(err, ErrInvalidReference)
	}
	for _, e := range entities {
		r.startVersion(reflect.ValueOf(e).Elem())
	}
	return nil
}
