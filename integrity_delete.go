package orm

import (
	"context"
	"fmt"
	"maps"
	"slices"
)

// Ein nativer Fremdschlüssel mit SET NULL änderte Verified-Zeilen ohne neuen
// Hash. Deshalb leert ORM++ diese Verweise vor dem Löschen selbst.

// allOrNothing führt fn auf einer Transaktion aus. Scheitert fn, bleibt davon
// nichts stehen, auch in einer Tx der Anwendung.
func allOrNothing(ctx context.Context, h Handle, fn func(Handle) error) error {
	if !h.inTx() {
		return inTransaction(ctx, h, fn)
	}
	return atomically(ctx, h, func() error { return fn(h) })
}

// lockRows sperrt die zu löschenden Zeilen — das hält neue Kinder fern — und
// liefert ihre Schlüssel.
func (d *DB) lockRows(ctx context.Context, h Handle, m *model, where string, args []any) ([]string, error) {
	query := fmt.Sprintf("SELECT %q FROM %q", m.pkColumn(), m.table) + where + d.dial.forUpdate()
	return queryStrings(ctx, h.q(), query, args)
}

// Der Primärschlüssel ist auf partitionierten Tabellen nur je Region eindeutig:
// Dieselbe ID kann bei zwei Mandanten liegen. Jede Änderung trägt deshalb den
// Mandanten und, wo die Zeile vorher gelesen wurde, ihre Region.

// rowScope bindet eine Anweisung an die gelesene Zeile.
func (d *DB) rowScope(m *model, tenant, geo, query string, args []any) (string, []any) {
	args = slices.Clip(args)
	if m.tenanted() {
		query += ` AND tenant_id = ?`
		args = append(args, tenant)
	}
	cond, args := d.geoIs(geo, args)
	return query + ` AND ` + cond, args
}

// childScope begrenzt auf die Kinder, deren Ziel dem Mandanten owner gehört.
// Ohne owner (Ziel ohne Mandant) zählen alle. Die Heimatregion aus dem Context
// gilt nur für dessen Mandanten.
func (d *DB) childScope(ctx context.Context, by *model, where string, args []any, owner ID) (string, []any) {
	if !owner.IsZero() && by.tenanted() {
		where += ` AND "tenant_id" = ?`
		args = append(slices.Clip(args), owner.String())
	}
	if t, ok := tenantFrom(ctx); owner.IsZero() || !ok || t != owner {
		return where, args
	}
	return d.scopeToHome(ctx, by, where, args)
}

// groupBy teilt items nach key, in der Reihenfolge des ersten Auftretens.
func groupBy[T any](items []T, key func(T) string) [][]T {
	at := map[string]int{}
	var out [][]T
	for _, item := range items {
		k := key(item)
		i, ok := at[k]
		if !ok {
			i, at[k] = len(out), len(out)
			out = append(out, nil)
		}
		out[i] = append(out[i], item)
	}
	return out
}

func queryPairs(ctx context.Context, q queryer, query string, args []any) ([][2]string, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][2]string
	for rows.Next() {
		var pair [2]string
		if err := rows.Scan(&pair[0], &pair[1]); err != nil {
			return nil, err
		}
		out = append(out, pair)
	}
	return out, rows.Err()
}

// firsts liefert je Paar den ersten Wert, den Primärschlüssel.
func firsts(pairs [][2]string) []string {
	out := make([]string, len(pairs))
	for i, pair := range pairs {
		out[i] = pair[0]
	}
	return out
}

// lockKeys sperrt die Zeilen und liefert je Zeile Primärschlüssel und Region.
func (d *DB) lockKeys(ctx context.Context, h Handle, m *model, where string, args []any) ([][2]string, error) {
	query := fmt.Sprintf("SELECT %q, geo FROM %q", m.pkColumn(), m.table) + where + d.dial.forUpdate()
	return queryPairs(ctx, h.q(), query, args)
}

// deleteKeys löscht genau die gelesenen Zeilen und liefert ihre Anzahl.
func (d *DB) deleteKeys(ctx context.Context, h Handle, m *model, tenant ID, keys [][2]string) (total int64, err error) {
	for _, region := range groupBy(keys, func(k [2]string) string { return k[1] }) {
		for in, args := range inIDs(firsts(region)) {
			query := fmt.Sprintf("DELETE FROM %q WHERE %q", m.table, m.pkColumn()) + in
			query, args = d.rowScope(m, tenant.String(), region[0][1], query, args)
			res, err := h.q().ExecContext(ctx, query, args...)
			if err != nil {
				return 0, constraintErr(err, ErrReferenceInUse)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return 0, err
			}
			total += n
		}
	}
	return total, nil
}

// ownedRows sind die Schlüssel der Zeilen eines Mandanten.
type ownedRows struct {
	owner ID // leer bei Models ohne Mandant
	ids   []string
}

// lockOwned sperrt die Zeilen und fasst ihre Schlüssel je Mandant zusammen.
func (d *DB) lockOwned(ctx context.Context, h Handle, m *model, where string, args []any) ([]ownedRows, error) {
	tenant := `''`
	if m.tenanted() {
		tenant = `"tenant_id"`
	}
	query := fmt.Sprintf("SELECT %q, %s FROM %q", m.pkColumn(), tenant, m.table) + where + d.dial.forUpdate()
	pairs, err := queryPairs(ctx, h.q(), query, args)
	if err != nil {
		return nil, err
	}
	var out []ownedRows
	for _, group := range groupBy(pairs, func(p [2]string) string { return p[1] }) {
		rows := ownedRows{ids: firsts(group)}
		if m.tenanted() {
			if rows.owner, err = ParseID(group[0][1]); err != nil {
				return nil, fmt.Errorf("orm: %s: tenant_id: %w", m.name, err)
			}
		}
		out = append(out, rows)
	}
	return out, nil
}

// deletedRows sind Zeilen eines Models, die ein Löschen direkt oder über
// Kaskaden entfernt.
type deletedRows struct {
	m *model
	ownedRows
}

// doomedKey: Ohne Mandant gilt der Eintrag für jeden.
func doomedKey(tenant, pk string) string { return tenant + "/" + pk }

// releaseSealedRefs leert vor dem Löschen alle setnull-Verweise versiegelter
// Zeilen auf die Ebenen der Kaskade und versiegelt diese neu; tenant ist der
// Mandant des Löschens, doomed sind die Zeilen, die mitgelöscht werden.
func (d *DB) releaseSealedRefs(ctx context.Context, h Handle, levels []deletedRows, doomed map[*model]map[string]bool, tenant ID) error {
	for _, level := range levels {
		for by, f := range refsTo(level.m) {
			if f.refOn != odSetNull || !by.opts.verified {
				continue
			}
			// Eine veränderte Zeile stört nicht, wenn sie selbst gelöscht
			// wird. Die eines fremden Tenants bleibt ungültig liegen, statt
			// im Fehler ihre ID zu verraten.
			tolerate := func(r *sealedRow) bool {
				dies := doomed[by][doomedKey(r.cell.tenant, r.cell.pk)] || doomed[by][doomedKey("", r.cell.pk)]
				return dies || by.tenanted() && !tenant.IsZero() && r.cell.tenant != tenant.String()
			}
			if err := d.nullSealed(ctx, h, by, f, level.ids, level.owner, tolerate); err != nil {
				return err
			}
		}
	}
	return nil
}

// refScope begrenzt die Kinder auf das, was das Löschen wirklich trifft: ein
// nativer Fremdschlüssel wirkt in allen Regionen und über alle Mandanten, die
// Durchsetzung ohne ihn nur beim Mandanten des Ziels und in dessen
// Heimatregion.
func (d *DB) refScope(ctx context.Context, by *model, f *field, where string, args []any, owner ID) (string, []any) {
	if !f.hasFK {
		return d.childScope(ctx, by, where, args, owner)
	}
	return where, args
}

// lockCascade sammelt und sperrt alles, was die Kaskade mitnimmt; owner ist der
// Mandant der Zeilen ids.
func (d *DB) lockCascade(ctx context.Context, h Handle, m *model, ids []string, owner ID) ([]deletedRows, map[*model]map[string]bool, error) {
	doomed := map[*model]map[string]bool{}
	var levels []deletedRows
	add := func(m *model, rows ownedRows) {
		if doomed[m] == nil {
			doomed[m] = map[string]bool{}
		}
		tenant := ""
		if !rows.owner.IsZero() {
			tenant = rows.owner.String()
		}
		fresh := map[string]bool{}
		for _, id := range rows.ids {
			if key := doomedKey(tenant, id); !doomed[m][key] {
				doomed[m][key], fresh[id] = true, true
			}
		}
		if len(fresh) > 0 {
			rows.ids = slices.Sorted(maps.Keys(fresh))
			levels = append(levels, deletedRows{m: m, ownedRows: rows})
		}
	}
	add(m, ownedRows{owner: owner, ids: ids})
	for i := 0; i < len(levels); i++ { // wächst währenddessen
		parent := levels[i]
		for by, f := range refsTo(parent.m) {
			// Für versiegelte Verweise zählt die ganze Kaskade: Was ohnehin
			// gelöscht wird, braucht keinen neuen Hash.
			if f.refOn != odCascade || !m.sealedRefs && !d.collects(parent.m, by, f) {
				continue
			}
			for in, args := range inIDs(parent.ids) {
				where, args := d.refScope(ctx, by, f, fmt.Sprintf(" WHERE %q", f.column)+in, args, parent.owner)
				children, err := d.lockOwned(ctx, h, by, where, args)
				if err != nil {
					return nil, nil, err
				}
				for _, rows := range children {
					add(by, rows)
				}
			}
		}
	}
	return levels, doomed, nil
}

// nullSealed setzt by.f auf NULL, wo es auf Ziele ids des Mandanten owner zeigt,
// und versiegelt neu. Eine ungültige Zeile, die tolerate zulässt, bleibt
// unangetastet.
func (d *DB) nullSealed(ctx context.Context, h Handle, by *model, f *field, ids []string, owner ID, tolerate func(*sealedRow) bool) error {
	for in, args := range inIDs(ids) {
		where, args := d.refScope(ctx, by, f, fmt.Sprintf(" WHERE %q", f.column)+in, args, owner)
		err := d.eachSealed(ctx, h, by, where, args, func(rows []*sealedRow) error {
			return d.nullRows(ctx, h, by, f, rows, tolerate)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// nullRows leert den Verweis in einem Stapel, je Region in einer Anweisung.
func (d *DB) nullRows(ctx context.Context, h Handle, by *model, f *field, rows []*sealedRow, tolerate func(*sealedRow) bool) error {
	var writable []*sealedRow
	for _, row := range rows {
		err := row.rewritable(by)
		if err == nil {
			writable = append(writable, row)
		} else if !tolerate(row) {
			return err
		}
	}
	for _, region := range groupBy(writable, func(r *sealedRow) string { return r.geo }) {
		macs := make([][]any, len(region))
		for i, row := range region {
			row.set(by, f.column, nil)
			mac, err := d.sealRow(by, row)
			if err != nil {
				return err
			}
			macs[i] = append([]any{mac}, row.key(by).values(by)...)
		}
		if err := d.writeMACs(ctx, h, by, macs, fmt.Sprintf("%q = NULL, ", f.column), region[0].geo); err != nil {
			return err
		}
	}
	return nil
}

// deleteReplaced entfernt beim Migrations-Nachlauf eine Zeile der neuen Tabelle,
// mit denselben Folgen wie Repository.Delete im Tenant und in der Region.
func (d *DB) deleteReplaced(ctx context.Context, tx Tx, m *model, pk string, tenant ID, geo string) error {
	ctx = rowScope(ctx, m, tenant, geo)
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
	levels, err := d.beforeDelete(ctx, tx, m, ids, tenant)
	if err != nil {
		return err
	}
	if _, err := tx.q().ExecContext(ctx, fmt.Sprintf("DELETE FROM %q", m.table)+where, args...); err != nil {
		return constraintErr(err, ErrReferenceInUse)
	}
	return d.afterDelete(ctx, tx, levels)
}
