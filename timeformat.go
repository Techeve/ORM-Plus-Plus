package orm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// timeFormat hat feste Breite, denn Zeiten liegen als Text in der Datenbank
// und werden dort verglichen und sortiert. RFC3339Nano lässt Nullen am Ende
// weg: "…:05Z" stünde hinter "…:05.5Z".
const timeFormat = "2006-01-02T15:04:05.000000000Z07:00"

const (
	timeFixLease = "time-format"
	timeFixStep  = "time-format:" // + Tabelle

	// timeFixSettle: so lange prüft jeder Start erneut. Bei einem rollenden
	// Upgrade schreiben ältere Instanzen noch kurze Zeiten und tragen sich
	// beim Beenden aus dem Register aus, sind danach also nicht mehr zu sehen.
	timeFixSettle = 24 * time.Hour
)

// timeFix ist der Stand einer Tabelle: umgestellt wird bei jedem Start, bis
// sie seit since ohne ältere Instanz blieb.
type timeFix struct {
	since time.Time
	runs  int64
	done  bool
}

// fixTimeColumns bringt Zeiten aus älteren Bibliotheksständen auf feste
// Breite. Das Event-Log bleibt unangetastet: seine Zeiten vergleicht nur Go.
func (d *DB) fixTimeColumns(ctx context.Context, batch int) error {
	due, before, err := d.timeFixDue(ctx)
	if err != nil || len(due) == 0 {
		return err
	}
	// Starten mehrere Instanzen zugleich, stellt eine um; die anderen warten,
	// sonst bedienten sie Abfragen auf gemischtem Bestand.
	finished := func() (bool, error) {
		now, err := d.timeFixes(ctx)
		return err == nil && !slices.ContainsFunc(due, func(m *model) bool {
			return now[m.table].runs == before[m.table].runs
		}), err
	}
	ok, err := d.awaitLease(ctx, timeFixLease, migrationLeaseTTL, finished)
	if err != nil || !ok {
		return err
	}
	ctx, release := d.holdLease(ctx, timeFixLease, migrationLeaseTTL)
	defer release()
	if ok, err := finished(); err != nil || ok {
		return err
	}
	old, err := d.oldInstances(ctx)
	if err != nil {
		return err
	}
	for _, m := range due {
		if err := d.fixTimes(ctx, m, batch); err != nil {
			return fmt.Errorf("orm: Zeitformat von %s: %w", m.table, constraintErr(err, ErrInvalidReference))
		}
		fix := before[m.table]
		if fix.done || fix.since.IsZero() {
			fix.since = nowUTC()
		}
		state := "open"
		if !old && time.Since(fix.since) >= timeFixSettle {
			state = "done"
		}
		if err := d.writeProgress(ctx, d.q(), 0, timeFixStep+m.table, fix.since.Format(timeFormat), fix.runs+1, state); err != nil {
			return err
		}
	}
	return nil
}

// timeFixDue liefert die Modelle, deren Tabellen (noch einmal) dran sind.
func (d *DB) timeFixDue(ctx context.Context) ([]*model, map[string]timeFix, error) {
	st, err := d.readSchemaState(ctx)
	if err != nil {
		return nil, nil, err
	}
	if st.target > d.schemaVersion {
		// Alt-Instanz während einer Migration: Änderungen an ihren Tabellen
		// trügen die Trigger als alten Stand in die neuen.
		return nil, nil, nil
	}
	fixes, err := d.timeFixes(ctx)
	if err != nil {
		return nil, nil, err
	}
	old, err := d.oldInstances(ctx)
	if err != nil {
		return nil, nil, err
	}
	var due []*model
	for _, m := range d.reg.ordered {
		hasTime := slices.ContainsFunc(m.fields, func(f *field) bool { return f.dk == dTime })
		if hasTime && (old || !fixes[m.table].done) {
			due = append(due, m)
		}
	}
	return due, fixes, nil
}

func (d *DB) timeFixes(ctx context.Context) (map[string]timeFix, error) {
	rows, err := d.q().QueryContext(ctx,
		`SELECT step, last_key, rows_done, state FROM ormpp_migration_progress WHERE version = 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	fixes := map[string]timeFix{}
	for rows.Next() {
		var step, since, state string
		var fix timeFix
		if err := rows.Scan(&step, &since, &fix.runs, &state); err != nil {
			return nil, err
		}
		table, ok := strings.CutPrefix(step, timeFixStep)
		if !ok {
			continue
		}
		if fix.since, err = time.Parse(timeFormat, since); err != nil {
			return nil, err
		}
		fix.done = state == "done"
		fixes[table] = fix
	}
	return fixes, rows.Err()
}

// oldInstances meldet, ob eine Instanz im Register noch kurze Zeiten schreibt.
func (d *DB) oldInstances(ctx context.Context) (bool, error) {
	var n int64
	err := d.q().QueryRowContext(ctx, `SELECT COUNT(*) FROM ormpp_instances WHERE format < ?`, formatFixedTime).Scan(&n)
	return n > 0, err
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
