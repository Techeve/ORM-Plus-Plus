package orm

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
)

// Umrechnen und Schreiben der Zeilen eines ReplaceModel, gemeinsam für Backfill
// und Nachlauf.

// newRow ist eine umgerechnete Alt-Zeile.
type newRow struct {
	source oldRow
	value  reflect.Value // das neue Struct
	tenant ID
	geo    string // Region, in die die Zeile gehört
}

func (n *newRow) id(m *model) string {
	return n.value.FieldByIndex(m.pk.index).Interface().(ID).String()
}

func (r oldRow) key() oldKey { return oldKey{r.tenant, r.pk} }

// transformRow rechnet eine Alt-Zeile um; eine Panik ist ein Fehler wie jeder andere.
func transformRow(ctx context.Context, cr *compiledReplace, old any) (newPtr any, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
		if err != nil {
			err = badRow(fmt.Errorf("orm: Transformation %s: %w", cr.name, err))
		}
	}()
	return cr.step.fwd(ctx, old)
}

// rowError nennt die Alt-Zeile, an der etwas scheitert.
func rowError(m *model, pk string, err error) error {
	if err == nil {
		return nil
	}
	if m.hasEncrypted {
		err = redacted{err}
	}
	return fmt.Errorf("orm: Zeile %s %s: %w", m.table, pk, err)
}

// redacted nennt nur die Art eines Fehlers: Sein Text kann entschlüsselte Werte zitieren,
// und er landet in Log und Warteschlange.
type redacted struct{ cause error }

func (e redacted) Unwrap() error { return e.cause }

func (e redacted) Error() string {
	for _, known := range []error{errNoMACKey, errKeyMissing, ErrRequiredField, ErrInvalidValue,
		ErrInvalidReference, ErrReferenceInUse, ErrUniqueConflict, ErrIntegrity} {
		if errors.Is(e.cause, known) {
			return known.Error()
		}
	}
	inner := e.cause
	for next := errors.Unwrap(inner); next != nil; next = errors.Unwrap(inner) {
		inner = next
	}
	return fmt.Sprintf("Fehler der Art %T", inner)
}

// convertKnown prüft den Eintrag zur Alt-Zeile, bevor dessen ID gilt.
func (d *DB) convertKnown(ctx context.Context, cr *compiledReplace, r oldRow, origins map[oldKey]origin, complete bool) (*newRow, error) {
	o, known := origins[r.key()]
	if known {
		if _, err := d.checkOrigin(cr.oldM.table, r.key(), o, complete); err != nil {
			return nil, err
		}
	}
	return convertRow(ctx, cr, r, o.newID)
}

// convertRow rechnet um. Die ID ist die früher zugeordnete (mapped), sonst die der
// Transformation, sonst die alte.
func convertRow(ctx context.Context, cr *compiledReplace, r oldRow, mapped string) (*newRow, error) {
	newPtr, err := transformRow(ctx, cr, r.ptr)
	if err != nil {
		return nil, err
	}
	m := cr.newM
	n := &newRow{source: r, value: reflect.ValueOf(newPtr).Elem(), geo: r.geo}
	pkv := n.value.FieldByIndex(m.pk.index)
	if mapped == "" && pkv.Interface().(ID).IsZero() {
		mapped = r.pk
	}
	if mapped != "" {
		id, err := ParseID(mapped)
		if err != nil {
			return nil, badRow(err)
		}
		pkv.Set(reflect.ValueOf(id))
	}
	if m.tenanted() {
		if n.tenant, err = ParseID(r.tenant); err != nil {
			return nil, badRow(err)
		}
	}
	return n, nil
}

// writeRow legt die Zeile an oder überschreibt die des eigenen Tenants. stored
// ist die dort gespeicherte Version, nil ohne Zeile: sie zählt weiter, was die
// Transformation liefert, gilt nur beim Anlegen.
func (d *DB) writeRow(ctx context.Context, q queryer, cr *compiledReplace, n *newRow, stored *int64) error {
	m := cr.newM
	if m.version != nil && stored != nil {
		n.value.FieldByIndex(m.version.index).SetInt(*stored + 1)
	}
	cols, vals, err := d.rowValues(cr, n)
	if err != nil {
		return err
	}
	res, err := q.ExecContext(ctx, insertSQL(m.table, cols)+d.onConflictSQL(m, cols), vals...)
	if err != nil {
		return err
	}
	if hit, err := res.RowsAffected(); err != nil {
		return err
	} else if hit == 0 {
		return fmt.Errorf("%w: %s(%s) gehört einem anderen Tenant", ErrUniqueConflict, m.name, n.id(m))
	}
	return d.rememberOrigin(ctx, q, cr.oldM.table, n.source.key(), n.id(m), n.source.digest)
}

func notFromRow(m *model, id string) error {
	return fmt.Errorf("%w: %s(%s) stammt nicht aus dieser Zeile", ErrUniqueConflict, m.name, id)
}

// checkTaken lehnt Zeilen ab, deren Ziel es gibt, ohne aus ihnen entstanden zu sein.
func (d *DB) checkTaken(ctx context.Context, q queryer, cr *compiledReplace, rows []*newRow, origins map[oldKey]origin) error {
	m := cr.newM
	ids := make([]string, len(rows))
	for i, n := range rows {
		ids[i] = n.id(m)
	}
	taken, err := takenIDs(ctx, q, m, ids)
	if err != nil {
		return err
	}
	for _, n := range rows {
		target := oldKey{id: n.id(m)}
		if m.tenanted() {
			target.tenant = n.source.tenant
		}
		if _, known := origins[n.source.key()]; !known && taken[target] {
			return rowError(cr.oldM, n.source.pk, notFromRow(m, target.id))
		}
		taken[target] = true
	}
	return nil
}

// takenIDs liefert, welche der IDs es in der neuen Tabelle schon gibt, je Tenant.
func takenIDs(ctx context.Context, q queryer, m *model, ids []string) (map[oldKey]bool, error) {
	tenantCol := "''"
	if m.tenanted() {
		tenantCol = "tenant_id"
	}
	out := map[oldKey]bool{}
	for in, args := range inIDs(ids) {
		rows, err := q.QueryContext(ctx, fmt.Sprintf("SELECT %s, %q FROM %q WHERE %q",
			tenantCol, m.pk.column, m.table, m.pk.column)+in, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var k oldKey
			if err := rows.Scan(&k.tenant, &k.id); err != nil {
				rows.Close()
				return nil, err
			}
			out[k] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// rowValues prüft die Zeile und kodiert sie samt Tenant, Geo und Hash.
func (d *DB) rowValues(cr *compiledReplace, n *newRow) (cols []string, vals []any, err error) {
	m := cr.newM
	cell := m.cell(n.tenant, n.id(m))
	add := func(column string, v any) { cols, vals = append(cols, column), append(vals, v) }
	for _, f := range m.fields {
		fv := n.value.FieldByIndex(f.index)
		if f.required && fv.IsZero() {
			return nil, nil, fmt.Errorf("%w: %s.%s (%s)", ErrRequiredField, m.name, f.name, cr.name)
		}
		if err := checkEnum(m, f, fv); err != nil {
			return nil, nil, err
		}
		v, err := encodeField(d, f, cell, fv)
		if err != nil {
			return nil, nil, badRow(err)
		}
		add(f.column, v)
	}
	for _, f := range m.lookups {
		v, err := encodeLookup(d, cell, f, n.value.FieldByIndex(f.index))
		if err != nil {
			return nil, nil, err
		}
		add(f.lookupColumn(), v)
	}
	if m.tenanted() {
		add("tenant_id", n.source.tenant)
	}
	add("geo", n.geo)
	if m.opts.verified {
		mac, err := d.sealValues(m, cell, vals)
		if errors.Is(err, errValueType) || errors.Is(err, errKind) {
			err = badRow(err)
		}
		if err != nil {
			return nil, nil, err
		}
		add(rowMACColumn, mac)
	}
	return cols, vals, nil
}

// onConflictSQL überschreibt nur Zeilen desselben Tenants. Versiegelte Zeilen
// bekommen die Version schon mit den Werten, der Hash deckt sie ab.
func (d *DB) onConflictSQL(m *model, cols []string) string {
	var sets []string
	for _, c := range cols {
		switch {
		case c == m.pk.column:
		case m.version != nil && c == m.version.column && !m.opts.verified:
			sets = append(sets, fmt.Sprintf("%q = %q.%q + 1", c, m.table, c))
		default:
			sets = append(sets, fmt.Sprintf("%q = excluded.%q", c, c))
		}
	}
	// Partitionierte Ziel-Tabelle: der Unique hinter ON CONFLICT ist (pk, geo).
	target := fmt.Sprintf("%q", m.pk.column)
	if d.partModel(m) {
		target = quoteAll(m.pk.column, "geo")
	}
	clause := fmt.Sprintf(" ON CONFLICT (%s) DO UPDATE SET %s", target, strings.Join(sets, ", "))
	if m.tenanted() {
		clause += fmt.Sprintf(" WHERE %q.tenant_id = excluded.tenant_id", m.table)
	}
	return clause
}
