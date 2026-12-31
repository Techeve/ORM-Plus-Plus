package orm

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
)

// Ungebundener Geheimtext passt an jede Stelle. Steht derselbe in verschiedenen Spalten oder bei
// verschiedenen Mandanten, ist nicht zu entscheiden, wohin er gehört: er wird dann an keine gebunden.
// In einer Spalte eines Mandanten schrieben ihn ältere Stände bei Massenänderungen selbst mehrfach.

type cipherSum [16]byte

func sumOf(blob []byte) cipherSum {
	full := sha256.Sum256(blob)
	return cipherSum(full[:len(cipherSum{})])
}

// copiedCiphertexts liest alle ungebundenen Werte, bevor der erste gebunden wird.
func (d *DB) copiedCiphertexts(ctx context.Context, batch int) (map[cipherSum]bool, error) {
	seen := map[cipherSum]cipherSum{} // Geheimtext → Ort, an dem er zuerst stand
	copied := map[cipherSum]bool{}
	for _, m := range d.reg.ordered {
		if !m.hasEncrypted {
			continue
		}
		repeated := 0
		if err := d.eachUnbound(ctx, m, batch, func(blob []byte, place cipherSum) {
			sum := sumOf(blob)
			first, known := seen[sum]
			switch {
			case !known:
				seen[sum] = place
			case first != place:
				copied[sum] = true
			default:
				repeated++
			}
		}); err != nil {
			return nil, err
		}
		if repeated > 0 {
			slog.Warn("orm: derselbe Geheimtext steht in mehreren Zeilen einer Spalte, vermutlich aus einer "+
				"Massenänderung älterer Stände, und wird an jede gebunden", "tabelle", m.table, "zeilen", repeated)
		}
	}
	return copied, nil
}

func (d *DB) eachUnbound(ctx context.Context, m *model, batch int, visit func(blob []byte, place cipherSum)) error {
	cond, condArgs, fields := unboundCond(m)
	cols := m.keyColumns()
	var values []string
	for _, f := range fields {
		cols, values = append(cols, f.column), append(values, f.column)
	}
	var after *rowKey
	for {
		limit, err := d.rowsWithinBytes(ctx, m, values, cond, condArgs, after, batch)
		if err != nil {
			return err
		}
		where, args := m.pageWhere(cond, condArgs, after)
		query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(cols...), m.table) + where + m.pageTail(limit)
		rows, err := queryRaw(ctx, d.q(), query, args, len(cols))
		if err != nil || len(rows) == 0 {
			return err
		}
		for _, raws := range rows {
			key, values := m.splitKey(raws)
			after = &key
			cell, err := m.cellAt(key)
			if err != nil {
				continue // bindRow lässt die Zeile liegen
			}
			for i, raw := range values {
				if blob, ok := rawBytes(raw); ok && len(blob) > 0 && blob[0] == cipherUnbound {
					visit(blob, sumOf(fmt.Appendf(nil, "%q %q %q", m.table, fields[i].column, cell.tenant)))
				}
			}
		}
	}
}

func warnCopied(m *model, f *field, cell cellRef) {
	slog.Warn("orm: derselbe Geheimtext steht in mehreren Spalten oder Mandanten und bleibt ungebunden — Wert über die Anwendung neu setzen",
		"tabelle", m.table, "spalte", f.column, "schlüssel", cell.pk)
}
