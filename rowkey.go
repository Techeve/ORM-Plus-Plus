package orm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Umstellungen lesen und schreiben Zeilen an ihrer Stelle: Auf geo-partitionierten
// Tabellen ist der Primärschlüssel allein nur je Region eindeutig.

// rowKey ist die Stelle einer Zeile. Die Werte bleiben roh, damit auch ein von
// Hand geschriebener Binärwert beim Blättern und Schreiben derselbe bleibt.
type rowKey struct{ pk, geo, tenant any }

func (k rowKey) pkText() string {
	s, _ := rawString(k.pk)
	return s
}

// keyColumns stehen beim Lesen einer Umstellung vorn.
func (m *model) keyColumns() []string {
	cols := []string{m.pk.column, "geo"}
	if m.tenanted() {
		cols = append(cols, "tenant_id")
	}
	return cols
}

// splitKey teilt eine Zeile, die mit keyColumns beginnt, in Stelle und Rest.
func (m *model) splitKey(raws []any) (rowKey, []any) {
	k, rest := rowKey{pk: raws[0], geo: raws[1]}, raws[2:]
	if m.tenanted() {
		k.tenant, rest = rest[0], rest[1:]
	}
	if k.pk == nil {
		k.pk = "" // mit NULL ließe sich nicht weiterblättern
	}
	return k, rest
}

// cellAt ist die Stelle, an die Ciphertext gebunden wird.
func (m *model) cellAt(k rowKey) (cellRef, error) {
	var tenant ID
	if m.tenanted() {
		if err := tenant.Scan(k.tenant); err != nil {
			return cellRef{}, fmt.Errorf("orm: %s (%s): tenant_id: %w", m.table, k.pkText(), err)
		}
	}
	return m.cell(tenant, k.pkText()), nil
}

// rowWhere trifft genau diese Zeile; eine bekannte Region steht wie bei geoIs
// fest in der Abfrage.
func (d *DB) rowWhere(m *model, k rowKey) (string, []any) {
	geo, args := `"geo" = ?`, []any{k.pk}
	if name, ok := k.geo.(string); ok && d.validGeo(name) {
		geo, args = d.geoIs(name, args)
	} else {
		args = append(args, k.geo)
	}
	where := fmt.Sprintf(" WHERE %q = ? AND %s", m.pk.column, geo)
	if m.tenanted() {
		where += ` AND tenant_id = ?`
		args = append(args, k.tenant)
	}
	return where, args
}

// pageWhere setzt beim Blättern über (Primärschlüssel, geo) hinter after auf.
// Der erste Stapel hat keine Bedingung dafür, sonst entginge ein leerer Schlüssel.
func (m *model) pageWhere(cond string, args []any, after *rowKey) (string, []any) {
	var conds []string
	if cond != "" {
		conds = append(conds, cond)
	}
	if after != nil {
		conds = append(conds, fmt.Sprintf("%[1]q >= ? AND (%[1]q > ? OR geo > ?)", m.pk.column))
		args = append(slices.Clip(args), after.pk, after.pk, after.geo)
	}
	if len(conds) == 0 {
		return "", args
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

func (m *model) pageTail(limit int) string {
	return fmt.Sprintf(" ORDER BY %q, geo LIMIT %d", m.pk.column, limit)
}

// pageWhereUpTo ist pageWhere bis zum Schlüssel top. Der erste Stapel bleibt
// ohne Grenze, siehe pageWhere.
func (m *model) pageWhereUpTo(cond string, args []any, after *rowKey, top any) (string, []any) {
	if after == nil {
		return m.pageWhere(cond, args, nil)
	}
	bound := fmt.Sprintf("%q <= ?", m.pk.column)
	if cond != "" {
		bound = cond + " AND " + bound
	}
	return m.pageWhere(bound, append(slices.Clip(args), top), after)
}

// highestKey ist der größte Primärschlüssel beim Beginn eines Durchlaufs: Was
// später dazukommt, hält ihn nicht am Laufen. nil bei leerer Tabelle.
func highestKey(ctx context.Context, q queryer, m *model) (top any, err error) {
	err = q.QueryRowContext(ctx, fmt.Sprintf("SELECT MAX(%q) FROM %q", m.pkColumn(), m.table)).Scan(&top)
	return top, err
}

// values sind die Werte zu keyColumns.
func (k rowKey) values(m *model) []any {
	if m.tenanted() {
		return []any{k.pk, k.geo, k.tenant}
	}
	return []any{k.pk, k.geo}
}

// queryRaw liest die Zeilen roh und schließt den Cursor, bevor geschrieben wird.
func queryRaw(ctx context.Context, q queryer, query string, args []any, width int) ([][]any, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][]any
	for rows.Next() {
		raws, ptrs := make([]any, width), make([]any, width)
		for i := range raws {
			ptrs[i] = &raws[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		out = append(out, raws)
	}
	return out, rows.Err()
}

// rowChangedAttempts: Anläufe eines Stapels, bevor eine Umstellung aufgibt.
const rowChangedAttempts = 25

// staleBatch zählt die Anläufe ohne Fortschritt.
type staleBatch int

// wait pausiert vor dem nächsten Anlauf oder gibt mit der Zeile als Fehler auf.
func (s *staleBatch) wait(ctx context.Context, m *model, k rowKey, attempts int) error {
	*s++
	if int(*s) >= attempts {
		return fmt.Errorf("%w: %s (%s), auch nach %d Versuchen", errRowChanged, m.table, k.pkText(), *s)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(min(retryBackoff<<(*s-1), retryBackoffMax)):
		return nil
	}
}
