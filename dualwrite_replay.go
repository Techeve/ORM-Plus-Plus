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

// replay bringt die neue Tabelle auf den Stand der Alt-Zeile. backfilled: fehlt
// eine geänderte Zeile dort, hat die neue Generation sie gelöscht.
func (d *DB) replay(ctx context.Context, tx Tx, cr *compiledReplace, e queueEntry, backfilled bool) error {
	rows, err := d.sourceRows(ctx, tx, cr.oldM, e)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		if e.op != "delete" {
			return nil // der Löschung folgt ein eigener Eintrag
		}
		return d.replayDelete(ctx, tx, cr, e)
	}
	// Die Alt-Zeile gibt es noch: Gelöscht wurde sie nur aus ihrer Region.
	if e.op == "delete" && e.geo != "" && rows[0].geo != e.geo {
		if err := markMoved(ctx, tx.q(), e, rows[0].geo); err != nil {
			return err
		}
	}
	create := e.op == "insert" || e.op == "upsert" || e.op == "update" && !backfilled
	known, err := mappedIDs(ctx, tx.q(), cr.oldM.table, []string{e.pk})
	if err != nil {
		return err
	}
	for _, r := range rows {
		if err := d.replayRow(ctx, tx, cr, e, r, known, create); err != nil {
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
		return d.queryOldRows(ctx, tx.q(), m, where, args, idChunk, d.dial.forUpdate())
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

// replayRow überträgt eine Alt-Zeile; create erlaubt, sie anzulegen.
func (d *DB) replayRow(ctx context.Context, tx Tx, cr *compiledReplace, e queueEntry, r oldRow,
	known map[oldKey]string, create bool) error {
	n, err := convertRow(ctx, cr, r, known)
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
	if len(targets) != 1 && !create {
		return nil
	}
	if _, err := d.checkRefs(ctx, tx, m, []*newRow{n}); err != nil {
		return err
	}
	if len(targets) != 1 {
		return d.writeRow(ctx, tx.q(), cr, n, nil)
	}
	at := targets[0]
	// Hat die alte Generation sie nicht verlegt, bleibt sie, wo die neue sie hat.
	if e.geo == r.geo {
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

// deletedKey ergänzt den Tenant, den ältere Einträge nicht nennen, und liefert
// die ID, unter der die Zeile in der neuen Tabelle steht.
func deletedKey(ctx context.Context, q queryer, table string, e queueEntry) (oldKey, string, error) {
	known, err := mappedIDs(ctx, q, table, []string{e.pk})
	if err != nil {
		return oldKey{}, "", err
	}
	key := oldKey{e.tenant, e.pk}
	if e.tenant == "" && len(known) > 1 {
		return key, "", badRow(errors.New("orm: Löschung ohne Tenant trifft mehrere Zeilen"))
	}
	for k, id := range known {
		if e.tenant == "" || k == key {
			return k, id, nil
		}
	}
	return key, e.pk, nil
}

// replayDelete zieht ein Löschen im eigenen Tenant und in der eigenen Region nach.
func (d *DB) replayDelete(ctx context.Context, tx Tx, cr *compiledReplace, e queueEntry) error {
	key, id, err := deletedKey(ctx, tx.q(), cr.oldM.table, e)
	if err == nil {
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
		return badRow(errors.New("orm: Löschung ohne Tenant trifft mehrere Zeilen"))
	}
	var tenant ID
	if m.tenanted() {
		if tenant, err = ParseID(targets[0].tenant); err != nil {
			return badRow(err)
		}
	}
	return d.deleteReplaced(ctx, tx, m, id, tenant, targets[0].geo)
}
