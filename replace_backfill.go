package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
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
func nextLimit(batch []oldRow, most, bytes int) int {
	total := 0
	for _, r := range batch {
		total += r.size
	}
	return min(most, max(1, bytes*len(batch)/max(total, 1)))
}

// backfillPending überträgt den Bestand aller offenen Schritte.
func (d *DB) backfillPending(ctx context.Context, pending []versionSteps, plan MigrationPlan) error {
	filled := map[string]*compiledReplace{}
	for _, vs := range pending {
		if err := d.backfillVersion(ctx, vs, plan, filled); err != nil {
			return err
		}
	}
	// Vor den Indizes: unique gilt erst, wenn jeder Wert seinen Suchwert hat.
	if err := d.reformat(ctx, d.lookupFillReformat(), plan.BatchSize); err != nil {
		return err
	}
	if err := d.addMissingIndexes(ctx); err != nil {
		return err
	}
	if err := d.applyQueued(ctx, filled); err != nil {
		return err
	}
	return d.warnQueued(ctx, pending)
}

func (d *DB) backfillVersion(ctx context.Context, vs versionSteps, plan MigrationPlan,
	filled map[string]*compiledReplace) error {
	for _, cr := range vs.replaces {
		if err := d.applyQueued(ctx, filled); err != nil {
			return err
		}
		if err := d.backfillReplace(ctx, vs.version, cr, plan, filled); err != nil {
			return err
		}
		filled[cr.oldM.table] = cr
	}
	for _, ce := range vs.encrypts {
		if err := d.backfillEncrypt(ctx, vs.version, ce, plan); err != nil {
			return err
		}
	}
	for _, bs := range vs.scripts {
		if err := d.runBatchScript(ctx, vs.version, bs); err != nil {
			return err
		}
	}
	return nil
}

// backfillReplace kopiert/transformiert die Alt-Tabelle in Batches —
// checkpointed (wiederaufnehmbar) und drosselbar.
func (d *DB) backfillReplace(ctx context.Context, version int, cr *compiledReplace, plan MigrationPlan,
	filled map[string]*compiledReplace) error {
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
	after := resumeAfter(last)
	for end != nil {
		cond, args := cr.oldM.pageWhere(fmt.Sprintf("%q <= ?", cr.oldM.pk.column), []any{end}, after)
		batch, err := d.queryOldRows(ctx, d.q(), cr.oldM, cond, args, limit, d.backfillBytes, "")
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		started := time.Now()
		done += int64(len(batch))
		if err := d.backfillBatch(ctx, cr, batch, complete, done, filled); err != nil {
			return fmt.Errorf("orm: Backfill %s: %w", cr.name, err)
		}
		tail := batch[len(batch)-1]
		last, after = tail.pk, &rowKey{pk: tail.pk, geo: tail.geo}
		limit = nextLimit(batch, plan.BatchSize, d.backfillBytes)
		if d.afterBackfillBatch != nil {
			d.afterBackfillBatch()
		}
		throttleBatch(plan.Throttle, len(batch), started)
	}
	return d.writeProgress(ctx, d.q(), version, cr.name, last, done, "done")
}

// resumeAfter: Gespeichert ist nur der Primärschlüssel, seine Zeilen werden noch einmal gelesen.
func resumeAfter(last string) *rowKey {
	if last == "" {
		return nil
	}
	return &rowKey{pk: last, geo: ""}
}

// backfillBatch überträgt einen Stapel und merkt, wie weit der Umbau ist. Scheitert er
// an den Daten, geht er Zeile für Zeile.
func (d *DB) backfillBatch(ctx context.Context, cr *compiledReplace, batch []oldRow, complete bool, done int64,
	filled map[string]*compiledReplace) error {
	mark := func(q queryer) error {
		return d.writeProgress(ctx, q, cr.version, cr.name, batch[len(batch)-1].pk, done, "running")
	}
	copyAll := func() error {
		return d.Tx(ctx, func(tx Tx) error {
			if err := d.backfillRows(ctx, tx, cr, batch, complete); err != nil {
				return err
			}
			return mark(tx.q())
		})
	}
	err := copyAll()
	// Das Ziel kann seit dem Umbau seiner Tabelle in der Warteschlange stehen.
	if errors.Is(err, ErrInvalidReference) {
		if err = d.applyDue(ctx, filled); err == nil {
			err = copyAll()
		}
	}
	if !queueable(ctx, err) {
		return err
	}
	queued := 0
	for i, r := range batch {
		cause, err := d.backfillSingle(ctx, cr, r, complete)
		if err != nil {
			return err
		}
		if cause != nil {
			queued++
		}
		if done == int64(len(batch)) && queued == brokenStepRows && i+1 == queued {
			return fmt.Errorf("keine der ersten %d Zeilen lässt sich übertragen: %w", queued, cause)
		}
	}
	return mark(d.q())
}

// brokenStepRows: Scheitern gleich zu Beginn so viele Zeilen, und keine gelingt, liegt es am
// Schritt und nicht an ihnen. Die neue Generation soll dann nicht mit leerer Tabelle starten.
const brokenStepRows = 10

// backfillSingle legt eine Zeile, die an cause scheitert, dem Nachlauf vor.
func (d *DB) backfillSingle(ctx context.Context, cr *compiledReplace, r oldRow, complete bool) (cause, err error) {
	err = d.Tx(ctx, func(tx Tx) error {
		return d.backfillRows(ctx, tx, cr, []oldRow{r}, complete)
	})
	if !queueable(ctx, err) {
		return nil, err
	}
	return err, d.queueRow(ctx, cr, r, err)
}

// queueable: Liegt es an dieser Zeile, wartet sie. Ohne Schlüssel träfe es jede.
func queueable(ctx context.Context, err error) bool {
	return err != nil && isDataError(ctx, err) &&
		!errors.Is(err, errNoMACKey) && !errors.Is(err, errKeyMissing)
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
		if r.err != nil {
			return rowError(cr.oldM, r.pk, r.err)
		}
		if rows[i], err = d.convertKnown(ctx, cr, r, origins, complete); err != nil {
			return rowError(cr.oldM, r.pk, err)
		}
	}
	if complete {
		if err := d.checkTaken(ctx, tx.q(), cr, rows, origins); err != nil {
			return err
		}
	}
	emptied, err := d.emptySelfRefs(ctx, tx.q(), cr.newM, rows)
	if err != nil {
		return err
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
	return requeue(ctx, tx.q(), cr.oldM.table, emptied)
}

// warnQueued nennt je Tabelle, wie viele Zeilen auf den Nachlauf warten.
func (d *DB) warnQueued(ctx context.Context, pending []versionSteps) error {
	for _, vs := range pending {
		for _, cr := range vs.replaces {
			var n int
			if err := d.q().QueryRowContext(ctx, `SELECT COUNT(*) FROM ormpp_dualwrite_queue
				WHERE tbl = ? AND attempts > 0`, cr.oldM.table).Scan(&n); err != nil {
				return err
			}
			if n > 0 {
				slog.Warn("orm: Zeilen beim Umbau zurückgestellt, FinalizeMigration wartet auf sie",
					"tabelle", cr.oldM.table, "anzahl", n)
			}
		}
	}
	return nil
}
