package orm

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// rowsWithinBytes kürzt den nächsten Stapel auf die Zeilen, deren Werte zusammen batchBytes nicht
// übersteigen. Gelesen werden dafür nur die Längen.
func (d *DB) rowsWithinBytes(ctx context.Context, m *model, cols []string, cond string, condArgs []any,
	after *rowKey, limit int) (int, error) {
	sizes := make([]string, len(cols))
	for i, col := range cols {
		sizes[i] = fmt.Sprintf("COALESCE(length(%q), 0)", col)
	}
	where, args := m.pageWhere(cond, condArgs, after)
	query := fmt.Sprintf("SELECT %s FROM %q", strings.Join(sizes, " + "), m.table) + where + m.pageTail(limit)
	rows, err := d.q().QueryContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var n int
	var total int64
	for rows.Next() {
		var size sql.NullInt64
		if err := rows.Scan(&size); err != nil {
			return 0, err
		}
		if total += size.Int64; n > 0 && total > batchBytes {
			break
		}
		n++
	}
	return max(n, 1), rows.Err()
}
