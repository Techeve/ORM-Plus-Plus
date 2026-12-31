package orm

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"slices"
	"time"
)

// Zustandsmaschine der Online-Migration (Expand/Contract):
// idle → expanding → backfill → dual-write → finalizing → idle
const (
	phaseIdle       = "idle"
	phaseExpanding  = "expanding"
	phaseBackfill   = "backfill"
	phaseDualWrite  = "dual-write"
	phaseFinalizing = "finalizing"
)

const (
	migrationLease    = "migration"
	migrationLeaseTTL = 30 * time.Second
)

// schemaState ist die eine Zeile in ormpp_schema_state.
type schemaState struct {
	current  int
	target   int // 0 = keine Migration unterwegs
	phase    string
	checksum string
}

func (d *DB) readSchemaState(ctx context.Context) (schemaState, error) {
	return readSchemaStateFrom(ctx, d.q())
}

// readSchemaStateFrom liest den Zustand auch in der Transaktion eines Aufrufers.
func readSchemaStateFrom(ctx context.Context, q queryer) (schemaState, error) {
	var st schemaState
	row := q.QueryRowContext(ctx,
		`SELECT schema_version, target_version, phase, models_checksum FROM ormpp_schema_state WHERE id = 1`)
	switch err := row.Scan(&st.current, &st.target, &st.phase, &st.checksum); err {
	case nil:
		return st, nil
	case sql.ErrNoRows:
		return schemaState{phase: phaseIdle}, nil
	default:
		return schemaState{}, err
	}
}

func (d *DB) writeSchemaState(ctx context.Context, q queryer, st schemaState) error {
	_, err := q.ExecContext(ctx, `
		INSERT INTO ormpp_schema_state (id, schema_version, target_version, phase, models_checksum, updated_at)
		VALUES (1, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET schema_version = excluded.schema_version,
			target_version = excluded.target_version, phase = excluded.phase,
			models_checksum = excluded.models_checksum, updated_at = excluded.updated_at`,
		st.current, st.target, st.phase, st.checksum, nowUTC().Format(timeFormat))
	return err
}

// setPhase schreibt den Phasenwechsel in den Zustand und ins Audit-Log.
func (d *DB) setPhase(ctx context.Context, st *schemaState, phase string) error {
	from := st.phase
	if from == "" {
		from = phaseIdle
	}
	st.phase = phase
	if err := d.writeSchemaState(ctx, d.q(), *st); err != nil {
		return err
	}
	version := st.target
	if version == 0 {
		version = st.current
	}
	_, err := d.q().ExecContext(ctx, `
		INSERT INTO ormpp_schema_history (version, phase_from, phase_to, applied_at, applied_by)
		VALUES (?, ?, ?, ?, ?)`,
		version, from, phase, nowUTC().Format(timeFormat), d.instanceID.String())
	return err
}

// --- Upgrade-Lauf (expanding → backfill → dual-write) ---

// versionSteps sind die kompilierten Schritte einer Zielversion.
type versionSteps struct {
	version  int
	replaces []*compiledReplace
	encrypts []*compiledEncrypt
	scripts  []*batchScript
}

// compileSteps kompiliert die Schritte für die Versionen from..to (aufsteigend).
func (d *DB) compileSteps(from, to int) ([]versionSteps, error) {
	var out []versionSteps
	for v := from; v <= to; v++ {
		vs := versionSteps{version: v}
		for _, s := range d.migrations[v] {
			switch step := s.(type) {
			case *replaceStep:
				cr, err := d.compileReplace(step)
				if err != nil {
					return nil, err
				}
				cr.version = v
				vs.replaces = append(vs.replaces, cr)
			case *encryptFieldsStep:
				ce, err := d.compileEncrypt(step)
				if err != nil {
					return nil, err
				}
				vs.encrypts = append(vs.encrypts, ce)
			case *batchScript:
				vs.scripts = append(vs.scripts, step)
			default:
				return nil, fmt.Errorf("orm: unbekannter Migrationsschritt %T", s)
			}
		}
		out = append(out, vs)
	}
	return out, nil
}

// setActiveReplaces aktiviert die Replace-Schritte für den Dual-Write-Drain
// (Worker verarbeitet die Trigger-Queue nur mit bekannter Transformation).
func (d *DB) setActiveReplaces(pending []versionSteps) {
	active := map[string]*compiledReplace{}
	for _, vs := range pending {
		for _, cr := range vs.replaces {
			active[cr.oldM.table] = cr
		}
	}
	d.dwMu.Lock()
	d.activeReplace = active
	d.dwMu.Unlock()
}

// runUpgrade fährt die Migration von st.current auf d.schemaVersion bis in
// die Dual-Write-Phase. Wiederaufnehmbar: Phase und Backfill-Checkpoints
// liegen in der DB.
func (d *DB) runUpgrade(ctx context.Context, st schemaState, plan MigrationPlan) error {
	target := d.schemaVersion

	pending, err := d.compileSteps(st.current+1, target)
	if err != nil {
		return err
	}
	d.setActiveReplaces(pending)

	// Leader-Lease: genau eine Instanz führt aus, die anderen warten.
	ok, err := d.awaitLease(ctx, migrationLease, migrationLeaseTTL, func() (bool, error) {
		cur, err := d.readSchemaState(ctx)
		return cur.current >= target || cur.target == target &&
			(cur.phase == phaseDualWrite || cur.phase == phaseFinalizing), err
	})
	if err != nil || !ok {
		return err
	}
	ctx, release := d.holdLease(ctx, migrationLease, migrationLeaseTTL)
	defer release()

	// Zustand ggf. neu laden (Lease-Wartezeit) und Ziel setzen.
	st, err = d.readSchemaState(ctx)
	if err != nil {
		return err
	}
	if st.current >= target {
		return nil
	}
	if st.phase == phaseFinalizing && st.target == target {
		// Eine Finalisierung brach ab: Alt-Tabellen können schon fehlen.
		// FinalizeMigration setzt sie fort, hier ist nichts mehr zu tun.
		return nil
	}
	// Vor der ersten Änderung, solange der alte Stand noch arbeitet.
	if err := d.checkLookupDuplicates(ctx, plan.BatchSize); err != nil {
		return err
	}
	if st.phase == phaseIdle || st.phase == "" || st.target != target {
		st.target = target
		if err := d.setPhase(ctx, &st, phaseExpanding); err != nil {
			return err
		}
	}

	// expanding — idempotent, läuft auch bei Wiederaufnahme:
	// additive DDL, Deprecated-Markierung, Dual-Write-Trigger auf Alt-Tabellen.
	if err := d.applySchema(ctx); err != nil {
		return err
	}
	if err := d.loadForeignKeys(ctx); err != nil { // BatchScripts löschen schon
		return err
	}
	if err := d.markDeprecated(ctx, target); err != nil {
		return err
	}
	if err := d.openEncrypts(ctx, pending, plan.BatchSize); err != nil {
		return err
	}
	for _, vs := range pending {
		if len(vs.replaces) > 0 {
			if err := d.ensureQueueIndex(ctx); err != nil {
				return err
			}
		}
		for _, cr := range vs.replaces {
			if err := d.createDualWriteTriggers(ctx, cr); err != nil {
				return err
			}
		}
		for _, ce := range vs.encrypts {
			if err := d.convertEncryptColumns(ctx, ce); err != nil {
				return err
			}
		}
	}
	if st.phase == phaseExpanding {
		if err := d.setPhase(ctx, &st, phaseBackfill); err != nil {
			return err
		}
	}

	// backfill — checkpointed und drosselbar; erledigte Schritte werden übersprungen.
	if st.phase == phaseBackfill {
		for _, vs := range pending {
			for _, cr := range vs.replaces {
				if err := d.backfillReplace(ctx, vs.version, cr, plan); err != nil {
					return err
				}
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
		}
		// Vor den Indizes: unique gilt erst, wenn jeder Wert seinen Suchwert hat.
		if err := d.reformat(ctx, d.lookupFillReformat(), plan.BatchSize); err != nil {
			return err
		}
		if err := d.addMissingIndexes(ctx); err != nil {
			return err
		}
		if err := d.setPhase(ctx, &st, phaseDualWrite); err != nil {
			return err
		}
	}
	return nil
}

// markDeprecated registriert alle deprecated-Felder im Register (nie löschen —
// entfernt wird erst bei FinalizeMigration, wenn das Feld aus dem Struct ist).
func (d *DB) markDeprecated(ctx context.Context, version int) error {
	for _, m := range d.reg.ordered {
		for _, f := range m.fields {
			if !f.deprecated {
				continue
			}
			if _, err := d.q().ExecContext(ctx, `
				INSERT INTO ormpp_deprecated (model, column_name, deprecated_in) VALUES (?, ?, ?)
				ON CONFLICT (model, column_name) DO NOTHING`, m.name, f.column, version); err != nil {
				return err
			}
		}
	}
	return nil
}

// createDualWriteTriggers legt Insert/Update/Delete-Trigger auf die alte
// Tabelle: jede Änderung einer Alt-Instanz landet in der Nachlauf-Queue.
// Die Trigger-DDL liefert der Dialekt (SQLite: drei Trigger; PG/YB:
// plpgsql-Funktion + Zeilen-Trigger).
func (d *DB) createDualWriteTriggers(ctx context.Context, cr *compiledReplace) error {
	t := cr.oldM.table
	if err := d.dial.installDualWriteTriggers(ctx, d, t, cr.oldM.pk.column, cr.oldM.tenanted()); err != nil {
		return fmt.Errorf("orm: Dual-Write-Trigger auf %s: %w", t, err)
	}
	return nil
}

// --- Backfill ---

// oldRow ist eine gelesene Zeile der Alt-Tabelle samt Scope-Spalten.
type oldRow struct {
	ptr    any // *Old
	pk     string
	tenant string
	geo    string
}

// rawScopedCell liefert die Stelle einer Zeile, wenn tenant_id hinter den
// gelesenen Spalten mitgelesen ist.
func (m *model) rawScopedCell(raws []any) (cellRef, error) {
	var tenant ID
	if m.tenanted() {
		if err := tenant.Scan(raws[m.selectWidth()]); err != nil {
			return cellRef{}, err
		}
	}
	pk, _ := rawString(raws[m.pkPos])
	c := m.cell(tenant, pk)
	if m.opts.verified && m.tenanted() {
		c.tenant, _ = rawString(raws[m.selectWidth()]) // wie versiegelt, nicht normalisiert
	}
	return c, nil
}

// queryOldRows liest Zeilen der Alt-Tabelle (materialisiert, PK-sortiert).
func (d *DB) queryOldRows(ctx context.Context, q queryer, m *model, cond string, args []any, limit int, lock string) ([]oldRow, error) {
	sel := m.readColumns()
	if m.tenanted() {
		sel = append(sel, "tenant_id")
	}
	sel = append(sel, "geo")
	query := fmt.Sprintf("SELECT %s FROM %q %s", quoteAll(sel...), m.table, cond) + m.pageTail(limit) + lock
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []oldRow
	for rows.Next() {
		raws := make([]any, len(sel))
		ptrs := make([]any, len(sel))
		for i := range raws {
			ptrs[i] = &raws[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		inst := reflect.New(m.goType)
		rv := inst.Elem()
		cell, err := m.rawScopedCell(raws)
		if err != nil {
			return nil, badRow(err)
		}
		// Alt-Struct einer Verified-Quelle: ungeprüft bekäme ein veränderter
		// Wert in der neuen Tabelle einen gültigen Hash.
		if m.opts.verified {
			if _, err := d.verifyRow(m, cell, raws); err != nil {
				return nil, rowError(m, cell.pk, err)
			}
		}
		for i, f := range m.fields {
			if err := decodeField(d, f, cell, rv.FieldByIndex(f.index), raws[i]); err != nil {
				return nil, rowError(m, cell.pk, badRow(err))
			}
		}
		r := oldRow{ptr: inst.Interface(), pk: rv.FieldByIndex(m.pk.index).Interface().(ID).String()}
		i := m.selectWidth()
		if m.tenanted() {
			r.tenant, _ = rawString(raws[i])
			i++
		}
		r.geo, _ = rawString(raws[i])
		out = append(out, r)
	}
	return out, rows.Err()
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
	last, done := p.lastKey, p.rowsDone
	var after *rowKey
	if last != "" {
		// Gespeichert ist nur der Primärschlüssel: seine Zeilen noch einmal lesen.
		after = &rowKey{pk: last, geo: ""}
	}
	for {
		cond, args := cr.oldM.pageWhere("", nil, after)
		batch, err := d.queryOldRows(ctx, d.q(), cr.oldM, cond, args, plan.BatchSize, "")
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		started := time.Now()
		err = d.Tx(ctx, func(tx Tx) error {
			if err := d.backfillRows(ctx, tx, cr, batch); err != nil {
				return err
			}
			return d.writeProgress(ctx, tx.q(), version, cr.name, batch[len(batch)-1].pk, done+int64(len(batch)), "running")
		})
		if err != nil {
			return fmt.Errorf("orm: Backfill %s: %w", cr.name, err)
		}
		done += int64(len(batch))
		end := batch[len(batch)-1]
		last, after = end.pk, &rowKey{pk: end.pk, geo: end.geo}
		throttleBatch(plan.Throttle, len(batch), started)
	}
	return d.writeProgress(ctx, d.q(), version, cr.name, last, done, "done")
}

// backfillRows rechnet den Stapel um, prüft die Verweise und schreibt dann.
func (d *DB) backfillRows(ctx context.Context, tx Tx, cr *compiledReplace, batch []oldRow) error {
	ids := make([]string, len(batch))
	for i, r := range batch {
		ids[i] = r.pk
	}
	known, err := mappedIDs(ctx, tx.q(), cr.oldM.table, ids)
	if err != nil {
		return err
	}
	rows := make([]*newRow, len(batch))
	for i, r := range batch {
		if rows[i], err = convertRow(ctx, cr, r, known); err != nil {
			return rowError(cr.oldM, r.pk, err)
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

// runBatchScript führt ein Skript aus; den Checkpoint verwaltet das Skript
// selbst über Batch. Erfolg markiert den Schritt als erledigt.
func (d *DB) runBatchScript(ctx context.Context, version int, bs *batchScript) error {
	step := "script:" + bs.name
	p, err := d.readProgress(ctx, version, step)
	if err != nil {
		return err
	}
	if p.state == "done" {
		return nil
	}
	if err := bs.fn(finishing(ctx), Batch{d: d, version: version, step: step}); err != nil {
		return fmt.Errorf("orm: BatchScript %q: %w", bs.name, err)
	}
	p, err = d.readProgress(ctx, version, step)
	if err != nil {
		return err
	}
	return d.writeProgress(ctx, d.q(), version, step, p.lastKey, p.rowsDone, "done")
}

func throttleBatch(rate Rate, n int, started time.Time) {
	if rate <= 0 {
		return
	}
	minTime := time.Duration(float64(n) / float64(rate) * float64(time.Second))
	if d := minTime - time.Since(started); d > 0 {
		time.Sleep(d)
	}
}

// --- Finalisierung ---

// finalizeBatch ist der Stapel, in dem FinalizeMigration nachgelaufene Werte umrechnet.
const finalizeBatch = 1000

// FinalizeMigration schließt eine Migration explizit ab: Vorbedingung ist,
// dass keine lebende Instanz eine ältere Schema-Version meldet. Dann wird
// die Nachlauf-Queue geleert, Alt-Tabellen und als deprecated markierte,
// aus den Structs entfernte Spalten werden gedroppt, der Zustand geht auf idle.
func (d *DB) FinalizeMigration(ctx context.Context, version int) error {
	if !d.migrated {
		return fmt.Errorf("orm: Migrate muss vor FinalizeMigration laufen")
	}
	st, err := d.readSchemaState(ctx)
	if err != nil {
		return err
	}
	if st.current == version && st.target == 0 && st.phase == phaseIdle {
		return nil // bereits finalisiert — idempotent
	}
	// finalizing: ein früherer Aufruf brach ab, dieser setzt ihn fort.
	if st.target != version || st.phase != phaseDualWrite && st.phase != phaseFinalizing {
		return fmt.Errorf("orm: Version %d ist nicht im Dual-Write (Phase %q, Ziel v%d): %w",
			version, st.phase, st.target, ErrMigrationPending)
	}
	if d.schemaVersion != version {
		return fmt.Errorf("orm: FinalizeMigration(%d) erfordert eine Instanz mit SchemaVersion %d (diese: %d): %w",
			version, version, d.schemaVersion, ErrMigrationPending)
	}
	if id, v, err := d.livingInstance(ctx, "schema_version", version); err != nil {
		return err
	} else if id != "" {
		return fmt.Errorf("orm: Instanz %s meldet noch Schema v%d: %w", id, v, ErrMigrationPending)
	}
	ok, err := d.acquireLease(ctx, migrationLease, migrationLeaseTTL)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("orm: Migrations-Lease ist belegt: %w", ErrMigrationPending)
	}
	ctx, release := d.holdLease(ctx, migrationLease, migrationLeaseTTL)
	defer release()

	if err := d.closeTrailing(ctx, finalizeBatch, true); err != nil {
		return err
	}

	d.drainMu.Lock()
	defer d.drainMu.Unlock()
	if st.phase != phaseFinalizing {
		// Bleibt etwas liegen, bleibt es beim Dual-Write.
		if err := d.catchUp(ctx); err != nil {
			return err
		}
		if err := d.setPhase(ctx, &st, phaseFinalizing); err != nil {
			return err
		}
	}
	if err := d.retireOldTables(ctx); err != nil {
		return err
	}
	if err := d.dropRemovedDeprecated(ctx); err != nil {
		return err
	}
	if err := d.refreshSeals(ctx); err != nil {
		return err
	}

	st.current, st.target = version, 0
	st.checksum = d.reg.checksum()
	return d.setPhase(ctx, &st, phaseIdle)
}

// retireOldTables arbeitet Nachzügler ein und entfernt die Alt-Tabellen.
// Wiederaufnehmbar: bis zum Ende bleiben die Schritte bekannt, eine schon
// entfernte Tabelle verliert nur noch ihre Queue-Einträge.
func (d *DB) retireOldTables(ctx context.Context) error {
	if err := d.catchUp(ctx); err != nil {
		return err
	}
	for tbl, cr := range d.replaces() {
		if err := d.dropTableMarks(ctx, cr.oldM); err != nil {
			return err
		}
		// Trigger fallen mit der Tabelle.
		if _, err := d.q().ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %q", tbl)); err != nil {
			return fmt.Errorf("orm: Alt-Tabelle %s entfernen: %w", tbl, err)
		}
		if err := d.dropLeftovers(ctx, tbl); err != nil {
			return err
		}
	}
	d.dwMu.Lock()
	d.activeReplace = nil
	d.dwMu.Unlock()
	return nil
}

// dropRemovedDeprecated entfernt Spalten, die als deprecated markiert wurden
// UND nicht mehr im Struct stehen. Felder mit deprecated-Tag im Struct
// bleiben — sie fallen erst, wenn der Entwickler sie aus dem Code nimmt.
func (d *DB) dropRemovedDeprecated(ctx context.Context) error {
	type entry struct{ model, column string }
	var entries []entry
	{
		rows, err := d.q().QueryContext(ctx, `SELECT model, column_name FROM ormpp_deprecated`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var e entry
			if err := rows.Scan(&e.model, &e.column); err != nil {
				rows.Close()
				return err
			}
			entries = append(entries, e)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	for _, e := range entries {
		m := d.reg.byName[e.model]
		if m == nil {
			// Model existiert nicht mehr (z. B. ersetzt) — Eintrag erledigt.
			if _, err := d.q().ExecContext(ctx,
				`DELETE FROM ormpp_deprecated WHERE model = ? AND column_name = ?`, e.model, e.column); err != nil {
				return err
			}
			continue
		}
		if m.usesColumn(e.column) {
			continue // Feld noch im Struct — Spalte bleibt bis zur nächsten Contract-Runde
		}
		if err := d.dropRemovedColumn(ctx, m, e.column); err != nil {
			return fmt.Errorf("orm: deprecated-Spalte %s.%s entfernen: %w", m.table, e.column, err)
		}
		if err := d.dropColumnMarks(ctx, m.table, e.column); err != nil {
			return err
		}
		if _, err := d.q().ExecContext(ctx,
			`DELETE FROM ormpp_deprecated WHERE model = ? AND column_name = ?`, e.model, e.column); err != nil {
			return err
		}
	}
	return nil
}

// usesColumn: ein heutiges Feld schreibt in die Spalte, selbst oder als Suchspalte.
func (m *model) usesColumn(column string) bool {
	return m.fieldByColumn(column) != nil ||
		slices.ContainsFunc(m.fields, func(f *field) bool { return f.lookup && f.lookupColumn() == column })
}

// dropRemovedColumn entfernt die Spalte eines Feldes samt Indizes. Die Suchspalte
// eines verschlüsselten Feldes geht zuerst: bricht es dazwischen ab, bleibt der
// Vermerk und die Spalte, an der beides wieder erkannt wird.
func (d *DB) dropRemovedColumn(ctx context.Context, m *model, column string) error {
	cols, err := d.dial.tableColumns(d.q(), m.table)
	if err != nil {
		return err
	}
	blobs, err := d.dial.blobColumns(d.q(), m.table)
	if err != nil {
		return err
	}
	// Nur ein Paar aus Binärspalten ist Feld und Suchindex, nicht zufällig gleich benannt.
	lookup := column + lookupSuffix
	if slices.Contains(blobs, lookup) && !m.usesColumn(lookup) &&
		(slices.Contains(blobs, column) || !slices.Contains(cols, column)) {
		if err := d.dropColumn(ctx, m.table, lookup); err != nil {
			return err
		}
	}
	if !slices.Contains(cols, column) {
		return nil
	}
	return d.dropColumn(ctx, m.table, column)
}

func (d *DB) dropColumn(ctx context.Context, table, column string) error {
	indexes, err := d.dial.columnIndexes(d.q(), table, column)
	if err != nil {
		return err
	}
	for _, name := range indexes {
		if _, err := d.q().ExecContext(ctx, fmt.Sprintf("DROP INDEX IF EXISTS %q", name)); err != nil {
			return err
		}
	}
	_, err = d.q().ExecContext(ctx, fmt.Sprintf("ALTER TABLE %q DROP COLUMN %q", table, column))
	return err
}
