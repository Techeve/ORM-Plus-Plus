package orm

import (
	"context"
	"database/sql"
	"fmt"
)

// beforeDelete erledigt, was vor dem Löschen der Zeilen ids stehen muss, und
// liefert die Ebenen der Kaskade, deren Regeln ORM++ durchsetzt. Gesammelt wird
// vor dem Löschen: Was eine Kaskade der Datenbank mitnimmt, ist danach fort.
func (d *DB) beforeDelete(ctx context.Context, h Handle, m *model, ids []string, tenant ID) ([]deletedRows, error) {
	// Der FK verhindert es auch; die Vorprüfung nennt das verweisende Feld.
	if err := d.checkRestrict(ctx, h, m, ids, tenant); err != nil {
		return nil, err
	}
	enforces := d.enforcesRefs(m)
	if !enforces && !m.sealedRefs {
		return nil, nil
	}
	levels, doomed, err := d.lockCascade(ctx, h, m, ids, tenant)
	if err != nil {
		return nil, err
	}
	if m.sealedRefs {
		if err := d.releaseSealedRefs(ctx, h, levels, doomed, tenant); err != nil {
			return nil, err
		}
	}
	if !enforces {
		return nil, nil
	}
	return levels, d.forestallForeignKeys(ctx, h, levels)
}

// collects: Muss ORM++ die Kinder kennen, die die Kaskade über f mitnimmt? Nicht,
// wenn der Fremdschlüssel sie löscht und bei ihnen und darunter nichts zu tun ist.
func (d *DB) collects(parent, by *model, f *field) bool {
	return f.byEngine() || d.geoEngine(parent) || by.engineRefs
}

// forestallForeignKeys kommt Fremdschlüsseln zuvor, die beim Löschen anders
// handelten als deklariert: restrict scheitert, setnull leert die Verweise.
func (d *DB) forestallForeignKeys(ctx context.Context, h Handle, levels []deletedRows) error {
	for i, level := range levels {
		for by, f := range refsTo(level.m) {
			if !f.hasFK || !f.byEngine() {
				continue
			}
			var err error
			switch {
			case f.refOn == odRestrict && i > 0: // die erste Ebene ist geprüft
				err = d.restrictedBy(ctx, h, by, f, level.ids, level.owner)
			case f.refOn == odSetNull && f.fkRule == odCascade:
				err = d.nullRefs(ctx, h, by, f, level.ids, level.owner)
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// afterDelete zieht restrict, cascade und setnull nach, wo kein Fremdschlüssel
// sie durchsetzt. levels[0] ist schon gelöscht; wo es Fremdschlüssel gibt, ist
// auch darunter nichts mehr zu finden.
func (d *DB) afterDelete(ctx context.Context, h Handle, levels []deletedRows) error {
	for i, level := range levels {
		if i > 0 {
			if err := d.deleteLevel(ctx, h, level); err != nil {
				return err
			}
		}
		for by, f := range refsTo(level.m) {
			if f.refOn != odSetNull || !d.geoEngine(level.m) && !f.byEngine() {
				continue
			}
			if err := d.nullRefs(ctx, h, by, f, level.ids, level.owner); err != nil {
				return err
			}
		}
	}
	return nil
}

// deleteLevel löscht die Kinder einer Kaskade; restrict hält sie auf, wie nativ.
func (d *DB) deleteLevel(ctx context.Context, h Handle, level deletedRows) error {
	if err := d.checkRestrict(ctx, h, level.m, level.ids, level.owner); err != nil {
		return err
	}
	for in, args := range inIDs(level.ids) {
		where, args := d.childScope(ctx, level.m, fmt.Sprintf(" WHERE %q", level.m.pkColumn())+in, args, level.owner)
		if _, err := h.q().ExecContext(ctx, fmt.Sprintf("DELETE FROM %q", level.m.table)+where, args...); err != nil {
			return constraintErr(err, ErrReferenceInUse)
		}
	}
	return nil
}

// checkRestrict scheitert, wenn eine Zeile mit ondelete=restrict auf eine der
// IDs zeigt. Referenzen anderer Tenants zählen nicht: sonst verriete der
// Fehler, dass eine fremde ID existiert. Ohne Tenant (TenantFree-Model als
// Ausgangspunkt) zählen alle.
func (d *DB) checkRestrict(ctx context.Context, h Handle, m *model, ids []string, tenant ID) error {
	for by, f := range refsTo(m) {
		if f.refOn != odRestrict {
			continue
		}
		if err := d.restrictedBy(ctx, h, by, f, ids, tenant); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) restrictedBy(ctx context.Context, h Handle, by *model, f *field, ids []string, tenant ID) error {
	for in, args := range inIDs(ids) {
		where := f.restrictSQL + in
		query, scoped := d.childScope(ctx, by, where, args, tenant)
		if f.hasFK && f.byEngine() {
			// Der vorhandene Fremdschlüssel wirkt in jeder Region und nähme die Zeile mit.
			query, scoped = d.refScope(ctx, by, f, where, args, tenant)
		}
		var one int
		err := h.q().QueryRowContext(ctx, query+" LIMIT 1", scoped...).Scan(&one)
		if err == nil {
			return fmt.Errorf("%w: %s.%s", ErrReferenceInUse, by.name, f.name)
		}
		if err != sql.ErrNoRows {
			return err
		}
	}
	return nil
}

// nullRefs leert by.f, wo es auf eine der ids zeigt.
func (d *DB) nullRefs(ctx context.Context, h Handle, by *model, f *field, ids []string, owner ID) error {
	// Versiegelte Zeilen bekommen einen neuen Hash. Ungültige leert die
	// Anweisung darunter ohne ihn.
	if by.opts.verified {
		if err := d.nullSealed(ctx, h, by, f, ids, owner, func(*sealedRow) bool { return true }); err != nil {
			return err
		}
	}
	for in, args := range inIDs(ids) {
		where, args := d.refScope(ctx, by, f, fmt.Sprintf(" WHERE %q", f.column)+in, args, owner)
		query := fmt.Sprintf("UPDATE %q SET %q = NULL", by.table, f.column) + where
		if _, err := h.q().ExecContext(ctx, query, args...); err != nil {
			return err
		}
	}
	return nil
}
