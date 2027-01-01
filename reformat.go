package orm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// reformatSettle: so lange prüft jeder Start erneut. Bei einem rollenden
// Upgrade schreiben ältere Instanzen noch das alte Format und tragen sich
// beim Beenden aus dem Register aus, sind danach also nicht mehr zu sehen.
const reformatSettle = 24 * time.Hour

// reformat stellt gespeicherte Werte auf ein neues Format um, unabhängig von
// der Schema-Version der Anwendung.
type reformat struct {
	name   string // Lease und, mit der Tabelle, Fortschritts-Schlüssel
	format int    // ab diesem Stand schreibt eine Instanz das neue Format
	// older meldet, ob noch Altes nachkommen kann (nil: eine Instanz unter format).
	older   func(context.Context) (bool, error)
	applies func(*model) bool
	// convert meldet, ob danach nichts Altes mehr übrig ist.
	convert func(ctx context.Context, m *model, batch int) (bool, error)
}

func (r reformat) step(m *model) string { return r.name + ":" + m.table }

// reformatState ist der Stand einer Tabelle: umgestellt wird bei jedem Start,
// bis sie seit since ohne ältere Instanz blieb.
type reformatState struct {
	since time.Time
	runs  int64
	done  bool
}

func (d *DB) reformat(ctx context.Context, r reformat, batch int) error {
	due, before, err := d.reformatDue(ctx, r)
	if err != nil || len(due) == 0 {
		return err
	}
	// Starten mehrere Instanzen zugleich, stellt eine um; die anderen warten,
	// sonst bedienten sie Abfragen auf gemischtem Bestand.
	finished := func() (bool, error) {
		now, err := d.reformatStates(ctx, r)
		return err == nil && !slices.ContainsFunc(due, func(m *model) bool {
			return now[m.table].runs == before[m.table].runs
		}), err
	}
	ok, err := d.awaitLease(ctx, r.name, migrationLeaseTTL, finished)
	if err != nil || !ok {
		return err
	}
	ctx, release := d.holdLease(ctx, r.name, migrationLeaseTTL)
	defer release()
	if ok, err := finished(); err != nil || ok {
		return err
	}
	old, err := d.olderWriters(ctx, r)
	if err != nil {
		return err
	}
	for _, m := range due {
		clean, err := r.convert(ctx, m, batch)
		if err != nil {
			return fmt.Errorf("orm: Umstellung %s von %s: %w", r.name, m.table, constraintErr(err, ErrInvalidReference))
		}
		st := before[m.table]
		if st.done || st.since.IsZero() {
			st.since = nowUTC()
		}
		st.runs++
		st.done = clean && !old && time.Since(st.since) >= reformatSettle
		if err := d.writeReformatState(ctx, r, m, st); err != nil {
			return err
		}
	}
	return nil
}

// reformatDue liefert die Modelle, deren Tabellen (noch einmal) dran sind.
func (d *DB) reformatDue(ctx context.Context, r reformat) ([]*model, map[string]reformatState, error) {
	st, err := d.readSchemaState(ctx)
	if err != nil {
		return nil, nil, err
	}
	if st.target > d.schemaVersion {
		// Alt-Instanz während einer Migration: Änderungen an ihren Tabellen
		// trügen die Trigger als alten Stand in die neuen.
		return nil, nil, nil
	}
	states, err := d.reformatStates(ctx, r)
	if err != nil {
		return nil, nil, err
	}
	old, err := d.olderWriters(ctx, r)
	if err != nil {
		return nil, nil, err
	}
	var due []*model
	for _, m := range d.reg.ordered {
		if r.applies(m) && (old || !states[m.table].done) {
			due = append(due, m)
		}
	}
	return due, states, nil
}

func (d *DB) reformatStates(ctx context.Context, r reformat) (map[string]reformatState, error) {
	rows, err := d.q().QueryContext(ctx,
		`SELECT step, last_key, rows_done, state FROM ormpp_migration_progress WHERE version = 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := map[string]reformatState{}
	for rows.Next() {
		var step, since, state string
		var st reformatState
		if err := rows.Scan(&step, &since, &st.runs, &state); err != nil {
			return nil, err
		}
		table, ok := strings.CutPrefix(step, r.name+":")
		if !ok {
			continue
		}
		if st.since, err = time.Parse(timeFormat, since); err != nil {
			return nil, err
		}
		st.done = state == "done"
		states[table] = st
	}
	return states, rows.Err()
}

func (d *DB) writeReformatState(ctx context.Context, r reformat, m *model, st reformatState) error {
	state := "open"
	if st.done {
		state = "done"
	}
	return d.writeProgress(ctx, d.q(), 0, r.step(m), st.since.Format(timeFormat), st.runs, state)
}

func (d *DB) olderWriters(ctx context.Context, r reformat) (bool, error) {
	if r.older != nil {
		return r.older(ctx)
	}
	return d.instancesBelow(ctx, "format", r.format)
}

// instancesBelow meldet, ob das Register eine Instanz unter diesem Stand führt.
func (d *DB) instancesBelow(ctx context.Context, column string, min int) (bool, error) {
	var n int64
	err := d.q().QueryRowContext(ctx,
		fmt.Sprintf(`SELECT COUNT(*) FROM ormpp_instances WHERE %s < ? AND last_heartbeat <= ?`, column),
		min, nowUTC().Add(instanceTTL).Format(timeFormat)).Scan(&n)
	return n > 0, err
}
