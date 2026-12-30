package orm

import (
	"context"
	"fmt"
	"maps"
	"slices"
)

// Ein nativer Fremdschlüssel mit SET NULL änderte Verified-Zeilen ohne neuen
// Hash. Deshalb leert ORM++ diese Verweise vor dem Löschen selbst.

// deleteTx führt ein Löschen in einer Transaktion aus. Fasst es versiegelte
// Zeilen an, nimmt ein Fehler auch in einer Tx der Anwendung alles zurück.
func deleteTx(ctx context.Context, h Handle, m *model, del func(Handle) error) error {
	return inTransaction(ctx, h, func(h Handle) error {
		if !m.sealedRefs {
			return del(h)
		}
		return atomically(ctx, h, func() error { return del(h) })
	})
}

// lockRows sperrt die zu löschenden Zeilen — das hält neue Kinder fern — und
// liefert ihre Schlüssel.
func (d *DB) lockRows(ctx context.Context, h Handle, m *model, where string, args []any) ([]string, error) {
	query := fmt.Sprintf("SELECT %q FROM %q", m.pkColumn(), m.table) + where + d.dial.forUpdate()
	return queryStrings(ctx, h.q(), query, args)
}

// deletedRows sind Zeilen eines Models, die ein Löschen direkt oder über
// Kaskaden entfernt.
type deletedRows struct {
	m   *model
	ids []string
}

// releaseSealedRefs leert vor dem Löschen der Zeilen ids alle setnull-Verweise
// versiegelter Zeilen und versiegelt diese neu.
func (d *DB) releaseSealedRefs(ctx context.Context, h Handle, m *model, ids []string, tenant ID) error {
	levels, doomed, err := d.lockCascade(ctx, h, m, ids)
	if err != nil {
		return err
	}
	for _, level := range levels {
		for _, by := range slices.Compact(slices.Clone(level.m.referencedBy)) {
			for _, f := range by.fields {
				if f.ref != level.m || f.refOn != odSetNull || !by.opts.verified {
					continue
				}
				// Eine veränderte Zeile stört nicht, wenn sie selbst gelöscht
				// wird. Die eines fremden Tenants bleibt ungültig liegen, statt
				// im Fehler ihre ID zu verraten.
				tolerate := func(r *sealedRow) bool {
					return doomed[by][r.cell.pk] || by.tenanted() && !tenant.IsZero() && r.cell.tenant != tenant.String()
				}
				if err := d.nullSealed(ctx, h, by, f, level.ids, tolerate); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// refScope begrenzt die Kinder auf das, was das Löschen wirklich trifft: ein
// nativer Fremdschlüssel wirkt in allen Regionen, die Emulation (Ziel
// partitioniert) nur in der Heimatregion.
func (d *DB) refScope(ctx context.Context, by *model, f *field, where string, args []any) (string, []any) {
	if d.partModel(f.ref) {
		return d.scopeToHome(ctx, by, where, args)
	}
	return where, args
}

// lockCascade sammelt und sperrt alles, was die Kaskade mitnimmt, wie der native
// Fremdschlüssel über alle Tenants.
func (d *DB) lockCascade(ctx context.Context, h Handle, m *model, ids []string) ([]deletedRows, map[*model]map[string]bool, error) {
	doomed := map[*model]map[string]bool{}
	var levels []deletedRows
	add := func(m *model, ids []string) {
		if doomed[m] == nil {
			doomed[m] = map[string]bool{}
		}
		fresh := map[string]bool{}
		for _, id := range ids {
			if !doomed[m][id] {
				doomed[m][id], fresh[id] = true, true
			}
		}
		if len(fresh) > 0 {
			levels = append(levels, deletedRows{m: m, ids: slices.Sorted(maps.Keys(fresh))})
		}
	}
	add(m, ids)
	for i := 0; i < len(levels); i++ { // wächst währenddessen
		parent := levels[i]
		for _, by := range slices.Compact(slices.Clone(parent.m.referencedBy)) {
			for _, f := range by.fields {
				if f.ref != parent.m || f.refOn != odCascade {
					continue
				}
				for in, args := range inIDs(parent.ids) {
					where, args := d.refScope(ctx, by, f, fmt.Sprintf(" WHERE %q", f.column)+in, args)
					children, err := d.lockRows(ctx, h, by, where, args)
					if err != nil {
						return nil, nil, err
					}
					add(by, children)
				}
			}
		}
	}
	return levels, doomed, nil
}

// nullSealed setzt by.f auf NULL, wo es auf ids zeigt, und versiegelt neu.
// Eine ungültige Zeile, die tolerate zulässt, bleibt unangetastet.
func (d *DB) nullSealed(ctx context.Context, h Handle, by *model, f *field, ids []string, tolerate func(*sealedRow) bool) error {
	update := fmt.Sprintf("UPDATE %q SET %q = NULL, %q = ? WHERE %q = ?", by.table, f.column, rowMACColumn, by.pk.column)
	for in, args := range inIDs(ids) {
		where, args := d.refScope(ctx, by, f, fmt.Sprintf(" WHERE %q", f.column)+in, args)
		rows, err := d.lockSealed(ctx, h, by, where, args, "")
		if err != nil {
			return err
		}
		for _, row := range rows {
			if err := row.rewritable(by); err != nil {
				if tolerate(row) {
					continue
				}
				return err
			}
			row.set(by, f.column, nil)
			mac, err := d.sealRow(by, row)
			if err != nil {
				return err
			}
			if _, err := h.q().ExecContext(ctx, update, mac, row.cell.pk); err != nil {
				return err
			}
		}
	}
	return nil
}

// deleteReplaced entfernt beim Migrations-Nachlauf eine Zeile der neuen Tabelle,
// mit denselben Folgen wie Repository.Delete im Tenant und in der Region.
func (d *DB) deleteReplaced(ctx context.Context, tx Tx, m *model, pk string, tenant ID, geo string) error {
	ctx = WithGeo(WithTenant(ctx, tenant), geo)
	owner := ""
	if m.tenanted() {
		owner = tenant.String()
	}
	where, args := rowFilter(m.pk.column, pk, owner)
	cond, args := d.geoIs(geo, args)
	where = " " + where + " AND " + cond
	ids, err := d.lockRows(ctx, tx, m, where, args)
	if err != nil || len(ids) == 0 {
		return err
	}
	if err := d.checkRestrict(ctx, tx, m, ids, tenant); err != nil {
		return err
	}
	if m.sealedRefs {
		if err := d.releaseSealedRefs(ctx, tx, m, ids, tenant); err != nil {
			return err
		}
	}
	if _, err := tx.q().ExecContext(ctx, fmt.Sprintf("DELETE FROM %q", m.table)+where, args...); err != nil {
		return constraintErr(err, ErrReferenceInUse)
	}
	return d.emulateOnDelete(ctx, tx, m, ids, tenant)
}
