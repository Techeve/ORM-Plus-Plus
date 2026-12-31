package orm

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
)

// Ungebundener Geheimtext passt an jede Stelle. Steht derselbe in mehreren Zellen, ist nicht zu
// entscheiden, wohin er gehört: er wird dann an keine gebunden.

type cipherSum [16]byte

func sumOf(blob []byte) cipherSum {
	full := sha256.Sum256(blob)
	return cipherSum(full[:len(cipherSum{})])
}

// copiedCiphertexts liest alle ungebundenen Werte, bevor der erste gebunden wird.
func (d *DB) copiedCiphertexts(ctx context.Context, batch int) (map[cipherSum]bool, error) {
	seen := map[cipherSum]bool{}
	copied := map[cipherSum]bool{}
	for _, m := range d.reg.ordered {
		if !m.hasEncrypted {
			continue
		}
		if err := d.eachUnbound(ctx, m, batch, func(blob []byte) {
			sum := sumOf(blob)
			if seen[sum] {
				copied[sum] = true
			}
			seen[sum] = true
		}); err != nil {
			return nil, err
		}
	}
	return copied, nil
}

func (d *DB) eachUnbound(ctx context.Context, m *model, batch int, visit func([]byte)) error {
	cond, condArgs, fields := unboundCond(m)
	cols := m.keyColumns()
	for _, f := range fields {
		cols = append(cols, f.column)
	}
	var after *rowKey
	for {
		where, args := m.pageWhere(cond, condArgs, after)
		query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(cols...), m.table) + where + m.pageTail(batch)
		rows, err := queryRaw(ctx, d.q(), query, args, len(cols))
		if err != nil || len(rows) == 0 {
			return err
		}
		for _, raws := range rows {
			key, values := m.splitKey(raws)
			for _, raw := range values {
				if blob, ok := rawBytes(raw); ok && len(blob) > 0 && blob[0] == cipherUnbound {
					visit(blob)
				}
			}
			after = &key
		}
	}
}

func warnCopied(m *model, f *field, cell cellRef) {
	slog.Warn("orm: derselbe Geheimtext steht in mehreren Zellen und bleibt ungebunden — Wert über die Anwendung neu setzen",
		"tabelle", m.table, "spalte", f.column, "schlüssel", cell.pk)
}
