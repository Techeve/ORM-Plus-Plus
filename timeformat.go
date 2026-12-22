package orm

import (
	"context"
	"fmt"
	"strings"
)

// timeFormat hat feste Breite, denn Zeiten liegen als Text in der Datenbank
// und werden dort verglichen und sortiert. RFC3339Nano lässt Nullen am Ende
// weg: "…:05Z" stünde hinter "…:05.5Z".
const timeFormat = "2006-01-02T15:04:05.000000000Z07:00"

const (
	timeFixLease = "time-format"
	timeFixStep  = "time-format"
)

// fixTimeColumns bringt Zeiten aus älteren Bibliotheksständen auf feste
// Breite. Das Event-Log bleibt unangetastet: seine Zeiten vergleicht nur Go.
func (d *DB) fixTimeColumns(ctx context.Context, batch int) error {
	due, err := d.timeFixDue(ctx)
	if err != nil || !due {
		return err
	}
	ok, err := d.acquireLease(ctx, timeFixLease, migrationLeaseTTL)
	if err != nil || !ok {
		return err // eine andere Instanz ist dabei
	}
	ctx, release := d.holdLease(ctx, timeFixLease, migrationLeaseTTL)
	defer release()
	// Der Stand zählt ab Beginn: was eine alte Instanz währenddessen
	// schreibt, holt der nächste Start nach.
	started := nowUTC()
	for _, m := range d.reg.ordered {
		if err := d.fixTimes(ctx, m, batch); err != nil {
			return fmt.Errorf("orm: Zeitformat von %s: %w", m.table, err)
		}
	}
	return d.writeProgress(ctx, d.q(), 0, timeFixStep, started.Format(timeFormat), 0, "done")
}

// timeFixDue: noch nie gelaufen, oder seit dem letzten Lauf hat eine Instanz
// mit älterem Bibliotheksstand gearbeitet (rollendes Upgrade, Rückschritt).
func (d *DB) timeFixDue(ctx context.Context) (bool, error) {
	p, err := d.readProgress(ctx, 0, timeFixStep)
	if err != nil || p.lastKey == "" {
		return true, err
	}
	var old int64
	err = d.q().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM ormpp_instances WHERE fixed_time = 0 AND last_heartbeat >= ?`, p.lastKey).Scan(&old)
	return old > 0, err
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
	pk := m.pkColumn()
	next := fmt.Sprintf(`SELECT %[1]q FROM %[2]q WHERE %[1]q > ? AND (%[3]s) ORDER BY %[1]q LIMIT %[4]d`,
		pk, m.table, strings.Join(short, " OR "), batch)
	update := fmt.Sprintf(`UPDATE %q SET %s WHERE %q`, m.table, strings.Join(sets, ", "), pk)
	for last := ""; ; {
		ids, err := queryStrings(ctx, d.q(), next, []any{last})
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
		last = ids[len(ids)-1]
	}
}
