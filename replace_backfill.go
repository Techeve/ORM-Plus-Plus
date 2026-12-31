package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Der Umbau überträgt den Bestand eines ReplaceModel in Stapeln.

// lastOldKey ist das Ende des Umbaus, nil bei leerer Tabelle.
func lastOldKey(ctx context.Context, q queryer, m *model) (any, error) {
	var last any
	err := q.QueryRowContext(ctx, fmt.Sprintf("SELECT %q FROM %q ORDER BY %[1]q DESC LIMIT 1",
		m.pk.column, m.table)).Scan(&last)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return last, err
}

// nextLimit passt die Zeilenzahl des nächsten Stapels an die Größe der letzten an.
func nextLimit(batch []oldRow, most int) int {
	total := 0
	for _, r := range batch {
		total += r.size
	}
	return min(most, max(1, batchBytes*len(batch)/max(total, 1)))
}

// backfillReplace kopiert/transformiert die Alt-Tabelle in Batches —
// checkpointed (wiederaufnehmbar) und drosselbar.
func (d *DB) backfillReplace(ctx context.Context, version int, cr *compiledReplace, plan MigrationPlan) error {
	p, err := d.readProgress(ctx, version, cr.name)
	if err != nil {
		return err
	}
	if p.state == "done" {
		return nil
	}
	if err := d.markOrigins(ctx, cr, p); err != nil {
		return err
	}
	complete, err := d.keepsOrigins(ctx, cr)
	if err != nil {
		return err
	}
	// Gelesen nach dem Setzen der Trigger: Was danach entsteht, steht in der Warteschlange.
	end, err := lastOldKey(ctx, d.q(), cr.oldM)
	if err != nil {
		return err
	}
	last, done, limit := p.lastKey, p.rowsDone, plan.BatchSize
	var after *rowKey
	if last != "" {
		// Gespeichert ist nur der Primärschlüssel: seine Zeilen noch einmal lesen.
		after = &rowKey{pk: last, geo: ""}
	}
	for end != nil {
		cond, args := cr.oldM.pageWhere(fmt.Sprintf("%q <= ?", cr.oldM.pk.column), []any{end}, after)
		batch, err := d.queryOldRows(ctx, d.q(), cr.oldM, cond, args, limit, batchBytes, "")
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		started := time.Now()
		err = d.Tx(ctx, func(tx Tx) error {
			if err := d.backfillRows(ctx, tx, cr, batch, complete); err != nil {
				return err
			}
			return d.writeProgress(ctx, tx.q(), version, cr.name, batch[len(batch)-1].pk, done+int64(len(batch)), "running")
		})
		if err != nil {
			return fmt.Errorf("orm: Backfill %s: %w", cr.name, err)
		}
		done += int64(len(batch))
		tail := batch[len(batch)-1]
		last, after = tail.pk, &rowKey{pk: tail.pk, geo: tail.geo}
		limit = nextLimit(batch, plan.BatchSize)
		if d.afterBackfillBatch != nil {
			d.afterBackfillBatch()
		}
		throttleBatch(plan.Throttle, len(batch), started)
	}
	return d.writeProgress(ctx, d.q(), version, cr.name, last, done, "done")
}

// backfillRows rechnet den Stapel um, prüft die Verweise und schreibt dann.
func (d *DB) backfillRows(ctx context.Context, tx Tx, cr *compiledReplace, batch []oldRow, complete bool) error {
	ids := make([]string, len(batch))
	for i, r := range batch {
		ids[i] = r.pk
	}
	origins, err := loadOrigins(ctx, tx.q(), cr.oldM.table, ids)
	if err != nil {
		return err
	}
	rows := make([]*newRow, len(batch))
	for i, r := range batch {
		if rows[i], err = d.convertKnown(ctx, cr, r, origins, complete); err != nil {
			return rowError(cr.oldM, r.pk, err)
		}
	}
	if complete {
		if err := d.checkTaken(ctx, tx.q(), cr, rows, origins); err != nil {
			return err
		}
	}
	if bad, err := d.checkRefs(ctx, tx, cr.newM, rows); err != nil {
		if bad != nil {
			return rowError(cr.oldM, bad.source.pk, err)
		}
		return err
	}
	for _, n := range rows {
		if err := d.writeRow(ctx, tx.q(), cr, n, nil); err != nil {
			return rowError(cr.oldM, n.source.pk, err)
		}
	}
	return nil
}
