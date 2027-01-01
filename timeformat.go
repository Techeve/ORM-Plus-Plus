package orm

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// timeFormat hat feste Breite, denn Zeiten liegen als Text in der Datenbank
// und werden dort verglichen und sortiert. RFC3339Nano lässt Nullen am Ende
// weg: "…:05Z" stünde hinter "…:05.5Z".
const timeFormat = "2006-01-02T15:04:05.000000000Z07:00"

// timeReformat bringt Zeiten aus älteren Bibliotheksständen auf feste
// Breite. Das Event-Log bleibt unangetastet: seine Zeiten vergleicht nur Go.
func (d *DB) timeReformat() reformat {
	return reformat{
		name:   "time-format",
		format: formatFixedTime,
		applies: func(m *model) bool {
			return slices.ContainsFunc(m.fields, func(f *field) bool { return f.dk == dTime })
		},
		convert: func(ctx context.Context, m *model, batch int) (bool, error) {
			return true, d.fixTimes(ctx, m, batch)
		},
	}
}

func (d *DB) fixTimes(ctx context.Context, m *model, batch int) error {
	var sets, short []string
	for _, f := range m.fields {
		if f.dk != dTime {
			continue
		}
		// 20 bis 29 Zeichen: Sekunde, höchstens acht Nachkommastellen, "Z".
		cond := fmt.Sprintf(`length(%q) BETWEEN 20 AND 29`, f.column)
		digits := fmt.Sprintf(`replace(replace(substr(%q, 20), 'Z', ''), '.', '')`, f.column)
		sets = append(sets, fmt.Sprintf(`%[1]q = CASE WHEN %[2]s
			THEN substr(%[1]q, 1, 19) || '.' || substr(%[3]s || '000000000', 1, 9) || 'Z' ELSE %[1]q END`,
			f.column, cond, digits))
		short = append(short, cond)
	}
	if len(sets) == 0 {
		return nil
	}
	return d.updateMatching(ctx, m, strings.Join(sets, ", "), strings.Join(short, " OR "), batch)
}

// updateMatching setzt set stapelweise in den Zeilen, die cond treffen, bis zum
// höchsten Schlüssel vom Beginn. Spätere schreibt eine ältere Instanz, die
// nimmt der nächste Start.
func (d *DB) updateMatching(ctx context.Context, m *model, set, cond string, batch int) error {
	top, err := highestKey(ctx, d.q(), m)
	if err != nil || top == nil {
		return err
	}
	pk := m.pkColumn()
	next := fmt.Sprintf(`SELECT %[1]q FROM %[2]q WHERE %[1]q > ? AND %[1]q <= ? AND (%[3]s) ORDER BY %[1]q LIMIT %[4]d`,
		pk, m.table, cond, batch)
	update := fmt.Sprintf(`UPDATE %q SET %s WHERE %q`, m.table, set, pk)
	for last := ""; ; {
		ids, err := queryStrings(ctx, d.q(), next, []any{last, top})
		if err != nil || len(ids) == 0 {
			return err
		}
		for in, args := range inIDs(ids) {
			err := retryConflicts(ctx, func() error {
				_, err := d.q().ExecContext(ctx, update+in, args...)
				return err
			})
			if err != nil {
				return err
			}
		}
		if len(ids) < batch {
			return nil
		}
		last = ids[len(ids)-1]
	}
}
