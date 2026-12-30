package orm

import (
	"context"
	"database/sql"
	"slices"
	"strings"
)

// Vergibt die Transformation eine eigene ID, merkt sich die Datenbank die
// Zuordnung: Nur so treffen spätere Änderungen dieselbe Zeile.

type oldKey struct{ tenant, id string }

// mappedIDs liefert die neuen IDs zu alten, je Tenant. Alte Einträge der
// Warteschlange nennen keinen Tenant, deshalb wird nur nach der ID gesucht.
func mappedIDs(ctx context.Context, q queryer, table string, oldIDs []string) (map[oldKey]string, error) {
	out := map[oldKey]string{}
	for chunk := range slices.Chunk(oldIDs, 500) {
		marks := strings.TrimSuffix(strings.Repeat("?, ", len(chunk)), ", ")
		args := []any{table}
		for _, id := range chunk {
			args = append(args, id)
		}
		rows, err := q.QueryContext(ctx, `SELECT tenant_id, old_id, new_id FROM ormpp_dualwrite_ids
			WHERE tbl = ? AND old_id IN (`+marks+`)`, args...)
		if err != nil {
			return nil, err
		}
		if err := scanIDs(rows, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func scanIDs(rows *sql.Rows, out map[oldKey]string) error {
	defer rows.Close()
	for rows.Next() {
		var k oldKey
		var id string
		if err := rows.Scan(&k.tenant, &k.id, &id); err != nil {
			return err
		}
		out[k] = id
	}
	return rows.Err()
}

// rememberID hält nur abweichende IDs fest.
func rememberID(ctx context.Context, q queryer, table string, old oldKey, newID string) error {
	if newID == old.id {
		return nil
	}
	_, err := q.ExecContext(ctx, `INSERT INTO ormpp_dualwrite_ids (tbl, tenant_id, old_id, new_id)
		VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`, table, old.tenant, old.id, newID)
	return err
}

func forgetID(ctx context.Context, q queryer, table string, old oldKey) error {
	_, err := q.ExecContext(ctx, `DELETE FROM ormpp_dualwrite_ids
		WHERE tbl = ? AND tenant_id = ? AND old_id = ?`, table, old.tenant, old.id)
	return err
}
