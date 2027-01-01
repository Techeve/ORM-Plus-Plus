package orm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Ein Reaktor bekommt mehrere Events je Transaktion. Jeder Handler läuft in
// einem Sicherungspunkt: Scheitert er, bleiben die Events davor zugestellt.

const (
	reactorCalls  = 64 // Handler-Aufrufe je Transaktion
	reactorTxTime = 500 * time.Millisecond
)

// delivery ist ein gelesenes Event vor der Zustellung.
type delivery struct {
	row     eventRow
	ce      CloudEvent
	matched bool
	imports *importMark // abgeschlossener Versuch eines Imports
}

// reactRegion stellt dem Reaktor die neuen Events einer Region zu.
func (d *DB) reactRegion(ctx context.Context, m *model, r *reactor, consumer, geo string) error {
	progressed := false
	for limit := eventPage; ; {
		next, delivered, done, err := d.reactPage(ctx, m, r, consumer, geo, limit)
		limit, progressed = next, progressed || delivered
		switch {
		case errors.Is(err, errCheckpointMoved):
		case err != nil && progressed && errors.Is(ctx.Err(), context.DeadlineExceeded):
			return nil // ohne Pause weiter im nächsten Durchlauf
		case err != nil || done:
			return err
		}
	}
}

// reactPage stellt eine Seite zu: next ist die Größe der folgenden, delivered,
// ob der Checkpoint vorankam, done, ob der Durchlauf endet.
func (d *DB) reactPage(ctx context.Context, m *model, r *reactor, consumer, geo string,
	limit int) (next int, delivered, done bool, err error) {
	cp, err := d.claimCheckpoint(ctx, m, consumer, geo)
	if err != nil {
		return limit, false, false, err
	}
	// Reaktoren lesen Hot + Archiv: RebuildView spielt auch bereits
	// archivierte Events erneut ein.
	inGeo, args := d.geoIs(geo, nil)
	query := fmt.Sprintf(`SELECT %s FROM %s WHERE %s AND seq > ? ORDER BY seq LIMIT %d`,
		esEventSelect(m), esEventsFrom(m, true), inGeo, limit)
	batch, err := d.fetchEventRows(ctx, d.qr(), m, query, append(args, cp.seq))
	if err != nil || len(batch) == 0 {
		return limit, false, true, err
	}
	todo, waits, readErr := d.deliveries(ctx, m, r, batch)
	delivered, err = d.deliverAll(ctx, m, r, consumer, geo, cp, todo)
	err = cmp.Or(err, readErr)
	return d.nextPage(limit, batch), delivered, waits, err
}

// deliveries bereitet die Events vor. waits: Der Rest wartet auf einen Import.
func (d *DB) deliveries(ctx context.Context, m *model, r *reactor, batch []eventRow) (
	out []delivery, waits bool, err error) {
	// Erst nach den Events gelesen: Zu jedem Event eines noch offenen Imports
	// ist dessen Marke dann sichtbar.
	imports, err := d.importMarks(ctx)
	if err != nil {
		return nil, false, err
	}
	for _, row := range batch {
		unfinished, importing := imports[row.tenant.String()]
		if importing && unfinished.running {
			return out, true, nil // der Checkpoint wartet, bis der Import fertig ist
		}
		ce, err := d.readEvent(ctx, d.qr(), m, row)
		if err != nil {
			return out, false, err
		}
		name, _, known := m.es.parseType(ce.Type)
		matched, err := r.matches(name)
		if err != nil {
			return out, false, err
		}
		next := delivery{row: row, ce: ce, matched: matched && known && !importing}
		if importing { // der nächste Versuch ersetzt diese Events, sie gelten nicht
			next.imports = &unfinished
		}
		out = append(out, next)
	}
	return out, false, nil
}

// deliverAll stellt in Gruppen zu und meldet, ob der Checkpoint vorankam.
func (d *DB) deliverAll(ctx context.Context, m *model, r *reactor, consumer, geo string,
	cp checkpoint, todo []delivery) (progressed bool, err error) {
	key := workKey{"reactor", consumer, geo}
	for len(todo) > 0 {
		var n int
		var failed error
		err := d.Tx(ctx, func(tx Tx) error {
			n, failed = d.deliver(ctx, tx.(*txHandle), r, todo, d.work.batch(key))
			if isRetryable(failed) || n == 0 {
				return failed
			}
			return advanceCheckpoint(ctx, tx.q(), m, consumer, geo, cp, todo[n-1].row.seq)
		})
		if err != nil {
			if n > 0 && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				d.work.setBatch(key, n) // die Events davor beim nächsten Mal für sich
			}
			return progressed, err // Checkpoint bleibt stehen
		}
		d.work.setBatch(key, 2*d.work.batch(key))
		cp.seq, todo, progressed = todo[n-1].row.seq, todo[n:], true
		if failed != nil {
			return progressed, failed
		}
	}
	return progressed, nil
}

// deliver ruft die Handler von höchstens limit Events auf und meldet, wie viele
// erledigt sind.
func (d *DB) deliver(ctx context.Context, tx *txHandle, r *reactor, todo []delivery, limit int) (int, error) {
	closed := map[ID]bool{}
	start, calls := time.Now(), 0
	for i, next := range todo {
		if i > 0 && (i >= limit || calls >= reactorCalls || time.Since(start) >= reactorTxTime) {
			return i, nil
		}
		if tenant := next.row.tenant; next.imports != nil && !closed[tenant] {
			same, err := closeImport(ctx, tx.q(), tenant, *next.imports)
			if err != nil {
				return i, err
			}
			if !same {
				return i, errCheckpointMoved
			}
			closed[tenant] = true
		}
		if !next.matched {
			continue
		}
		calls++
		if err := savepointed(ctx, tx, func() error { return r.fn(finishing(ctx), next.ce, tx) }); err != nil {
			return i, err
		}
	}
	return len(todo), nil
}

// savepointed führt fn in einem Sicherungspunkt aus. Bei einem Fehler verfällt
// auch, was fn für den Commit vorgemerkt hat.
func savepointed(ctx context.Context, tx *txHandle, fn func() error) error {
	commits, rollbacks := len(tx.onCommit), len(tx.onRollback)
	err := atomically(context.WithoutCancel(ctx), tx, func() error { return withoutPanic(fn) })
	if err != nil {
		for _, undo := range slices.Backward(tx.onRollback[rollbacks:]) {
			undo()
		}
		tx.onCommit, tx.onRollback = tx.onCommit[:commits], tx.onRollback[:rollbacks]
	}
	return err
}
