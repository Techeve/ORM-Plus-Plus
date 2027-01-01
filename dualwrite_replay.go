package orm

import (
	"context"
	"errors"
	"fmt"
)

// Anwenden eines Eintrags der Warteschlange. Gelesen wird immer der heutige
// Stand der Alt-Zeile; op sagt nur, was die Änderung war: "insert", "update",
// "delete" oder von älteren Triggern "upsert". Diese nennen weder Tenant noch
// Region, die Region eines Eintrags ist die vor der Änderung.

// replay bringt die neue Tabelle auf den Stand der Alt-Zeile.
func (d *DB) replay(ctx context.Context, tx Tx, cr *compiledReplace, e queueEntry, st stepState) error {
	rows, err := d.sourceRows(ctx, tx, cr.oldM, e)
	if err != nil {
		return err
	}
	origins, err := loadOrigins(ctx, tx.q(), cr.oldM.table, []string{e.pk})
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		if e.op != "delete" {
			return nil // der Löschung folgt ein eigener Eintrag
		}
		return d.replayDelete(ctx, tx, cr, e, origins, st)
	}
	// Die Alt-Zeile gibt es noch: Gelöscht wurde sie nur aus ihrer Region.
	if e.op == "delete" && e.geo != "" && rows[0].geo != e.geo {
		if err := markMoved(ctx, tx.q(), e, rows[0].geo); err != nil {
			return err
		}
	}
	for _, r := range rows {
		if err := d.replayRow(ctx, tx, cr, e, r, origins, st); err != nil {
			return rowError(cr.oldM, r.pk, err)
		}
	}
	return nil
}

// markMoved: Das Anlegen nach einem Regionswechsel ist eine Änderung, sonst
// entstünde eine von der neuen Generation gelöschte Zeile neu.
func markMoved(ctx context.Context, q queryer, e queueEntry, geo string) error {
	_, err := q.ExecContext(ctx, `UPDATE ormpp_dualwrite_queue SET op = 'update'
		WHERE tbl = ? AND pk = ? AND tenant_id = ? AND op = 'insert' AND geo = ? AND id > ?`,
		e.tbl, e.pk, e.tenant, geo, e.id)
	return err
}

// inRegionFirst fragt erst die Region und nur bei leerem Ergebnis alle: eine
// ausgefallene Region hält so die übrigen nicht auf.
func inRegionFirst[T any](d *DB, geo, where string, args []any, query func(where string, args []any) ([]T, error)) ([]T, error) {
	if geo != "" {
		cond, scoped := d.geoIs(geo, args[:len(args):len(args)])
		if rows, err := query(where+" AND "+cond, scoped); err != nil || len(rows) > 0 {
			return rows, err
		}
	}
	return query(where, args)
}

// rowFilter ist das WHERE für pk, mit Tenant, soweit bekannt.
func rowFilter(pkColumn, pk, tenant string) (string, []any) {
	where, args := fmt.Sprintf("WHERE %q = ?", pkColumn), []any{pk}
	if tenant != "" {
		where, args = where+" AND tenant_id = ?", append(args, tenant)
	}
	return where, args
}

// sourceRows liest die Alt-Zeile gesperrt. Ohne Tenant im Eintrag können es
// mehrere sein.
func (d *DB) sourceRows(ctx context.Context, tx Tx, m *model, e queueEntry) ([]oldRow, error) {
	where, args := rowFilter(m.pk.column, e.pk, e.tenant)
	return inRegionFirst(d, e.geo, where, args, func(where string, args []any) ([]oldRow, error) {
		return d.queryOldRows(ctx, tx.q(), m, where, args, idChunk, 0, d.dial.forUpdate())
	})
}

// targetRow ist der Stand einer Zeile der neuen Tabelle.
type targetRow struct {
	tenant, geo string
	version     int64
}

// targetRows liest gesperrt die Zeilen der neuen Tabelle: die in der Region,
// sonst alle, denn die neue Generation kann die Zeile verlegt haben.
func (d *DB) targetRows(ctx context.Context, tx Tx, m *model, pk, tenant, geo string) ([]targetRow, error) {
	tenantCol, versionCol := "''", "0"
	if m.tenanted() {
		tenantCol = "tenant_id"
	}
	if m.version != nil {
		versionCol = fmt.Sprintf("%q", m.version.column)
	}
	if !m.tenanted() {
		tenant = ""
	}
	where, args := rowFilter(m.pk.column, pk, tenant)
	return inRegionFirst(d, geo, where, args, func(where string, args []any) ([]targetRow, error) {
		query := fmt.Sprintf("SELECT %s, geo, %s FROM %q %s", tenantCol, versionCol, m.table, where)
		rows, err := tx.q().QueryContext(ctx, query+d.dial.forUpdate(), args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []targetRow
		for rows.Next() {
			var r targetRow
			if err := rows.Scan(&r.tenant, &r.geo, &r.version); err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		return out, rows.Err()
	})
}

// replayRow überträgt eine Alt-Zeile, wenn sich an ihr etwas geändert hat.
func (d *DB) replayRow(ctx context.Context, tx Tx, cr *compiledReplace, e queueEntry, r oldRow,
	origins map[oldKey]origin, st stepState) error {
	if r.err != nil {
		return r.err
	}
	o, known := origins[r.key()]
	if known {
		key, err := d.checkOrigin(cr.oldM.table, r.key(), o, st.complete)
		if err != nil || o.state != "" && o.state == fingerprint(key, r.digest) {
			return err
		}
	}
	n, err := convertRow(ctx, cr, r, o.newID)
	if err != nil {
		return err
	}
	m := cr.newM
	before := e.geo
	if before == "" {
		before = r.geo
	}
	targets, err := d.targetRows(ctx, tx, m, n.id(m), r.tenant, before)
	if err != nil {
		return err
	}
	switch {
	case known && len(targets) == 0: // schon übertragen und dort gelöscht
		return forgetRecreated(ctx, tx.q(), cr.oldM.table, e, r)
	case !known && st.complete && len(targets) > 0:
		return notFromRow(m, n.id(m))
	case len(targets) != 1 && !e.creates(st):
		return nil
	}
	var emptied []*newRow
	if len(targets) == 0 {
		if emptied, err = d.emptySelfRefs(ctx, tx.q(), m, []*newRow{n}); err != nil {
			return err
		}
	}
	if err := d.checkReplayed(ctx, tx, m, n); err != nil {
		return err
	}
	if len(targets) != 1 {
		if err := d.writeRow(ctx, tx.q(), cr, n, nil); err != nil {
			return err
		}
		return requeue(ctx, tx.q(), cr.oldM.table, emptied)
	}
	return d.overwriteRow(ctx, tx, cr, e, n, targets[0])
}

// checkReplayed prüft wie beim Insert: Verweise und was der Index der Datenbank nicht sieht.
func (d *DB) checkReplayed(ctx context.Context, tx Tx, m *model, n *newRow) error {
	if _, err := d.checkRefs(ctx, tx, m, []*newRow{n}); err != nil {
		return err
	}
	r := &repo[struct{}]{h: tx, m: m}
	return r.checkValueUniques(rowScope(ctx, m, n.tenant, n.geo), n.value, n.tenant, nil)
}

// creates: Darf dieser Eintrag eine Zeile anlegen, die noch keine Herkunft hat?
func (e queueEntry) creates(st stepState) bool {
	return e.op == "insert" || e.op == "upsert" || e.op == "update" && !st.backfilled
}

// forgetRecreated: Hat die alte Generation die ID gelöscht und neu angelegt, legt der
// folgende Eintrag die neue Zeile an.
func forgetRecreated(ctx context.Context, q queryer, table string, e queueEntry, r oldRow) error {
	if e.op != "delete" || e.geo != "" && e.geo != r.geo {
		return nil
	}
	// Ein Anlegen in einer anderen Region heißt: Die Zeile ist nur umgezogen.
	var moved int
	if err := q.QueryRowContext(ctx, `SELECT COUNT(*) FROM ormpp_dualwrite_queue
		WHERE tbl = ? AND pk = ? AND tenant_id = ? AND op = 'insert' AND geo <> ?`,
		e.tbl, e.pk, e.tenant, r.geo).Scan(&moved); err != nil || moved > 0 {
		return err
	}
	return forgetID(ctx, q, table, r.key())
}

func (d *DB) overwriteRow(ctx context.Context, tx Tx, cr *compiledReplace, e queueEntry, n *newRow, at targetRow) error {
	m := cr.newM
	// Hat die alte Generation sie nicht verlegt, bleibt sie, wo die neue sie hat.
	if e.geo == n.source.geo {
		n.geo = at.geo
	}
	if err := d.writeRow(ctx, tx.q(), cr, n, &at.version); err != nil {
		return err
	}
	if at.geo == n.geo || !d.partModel(m) {
		return nil
	}
	// Partitioniert bliebe der alte Stand in seiner Region stehen.
	return d.deleteMoved(ctx, tx, m, n.id(m), at)
}

func (d *DB) deleteMoved(ctx context.Context, tx Tx, m *model, pk string, at targetRow) error {
	where, args := rowFilter(m.pk.column, pk, at.tenant)
	cond, args := d.geoIs(at.geo, args)
	_, err := tx.q().ExecContext(ctx, fmt.Sprintf("DELETE FROM %q %s AND %s", m.table, where, cond), args...)
	return err
}

var errAmbiguousDelete = errors.New("orm: Löschung ohne Tenant ist nicht eindeutig")

// deletedRow bestimmt, wessen Zeile gelöscht wurde. Ältere Einträge nennen keinen Tenant,
// dann muss die Herkunft ihn eindeutig nennen. known: Es gibt einen Eintrag dazu.
func (d *DB) deletedRow(ctx context.Context, tx Tx, cr *compiledReplace, e queueEntry,
	origins map[oldKey]origin) (key oldKey, known bool, err error) {
	key = oldKey{e.tenant, e.pk}
	if e.tenant != "" || !cr.oldM.tenanted() {
		_, known = origins[key]
		return key, known, nil
	}
	for k := range origins {
		key, known = k, true
	}
	if len(origins) == 1 {
		return key, known, nil
	}
	// Ohne jedes Ziel dieser ID steht auch nichts auf dem Spiel.
	targets, err := d.targetRows(ctx, tx, cr.newM, e.pk, "", e.geo)
	if err == nil && (len(origins) > 1 || len(targets) > 0) {
		err = badRow(errAmbiguousDelete)
	}
	return oldKey{"", e.pk}, false, err
}

// replayDelete zieht ein Löschen im eigenen Tenant und in der eigenen Region nach.
func (d *DB) replayDelete(ctx context.Context, tx Tx, cr *compiledReplace, e queueEntry,
	origins map[oldKey]origin, st stepState) error {
	key, known, err := d.deletedRow(ctx, tx, cr, e, origins)
	id := e.pk
	if err == nil && known {
		id = origins[key].newID
		_, err = d.checkOrigin(cr.oldM.table, key, origins[key], st.complete)
	}
	// Ohne Herkunft kam die Zeile nie hinüber: Ein Ziel gleicher ID gehört nicht zu ihr.
	if err == nil && (known || !st.complete) {
		err = d.deleteTarget(ctx, tx, cr.newM, id, key.tenant, e.geo)
	}
	if err != nil {
		return rowError(cr.oldM, e.pk, err)
	}
	return forgetID(ctx, tx.q(), cr.oldM.table, key)
}

func (d *DB) deleteTarget(ctx context.Context, tx Tx, m *model, id, owner, geo string) error {
	targets, err := d.targetRows(ctx, tx, m, id, owner, geo)
	if err != nil || len(targets) == 0 {
		return err
	}
	if len(targets) > 1 {
		if geo != "" {
			return nil // keine davon liegt in der Region der gelöschten Zeile
		}
		return badRow(errAmbiguousDelete)
	}
	var tenant ID
	if m.tenanted() {
		if tenant, err = ParseID(targets[0].tenant); err != nil {
			return badRow(err)
		}
	}
	return d.deleteReplaced(ctx, tx, m, id, tenant, targets[0].geo)
}
