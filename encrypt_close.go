package orm

import (
	"context"
	"fmt"
	"log/slog"
)

// Eine Freigabe endet, wenn kein Klartext mehr nachkommen kann. Lebt noch eine Instanz mit älterem
// Schemastand, bleibt sie stehen, bis ein späterer Lauf nachgerechnet hat.

const trailingState = "trailing"

// finishEncrypt schließt den Schritt ab.
func (d *DB) finishEncrypt(ctx context.Context, version int, ce *compiledEncrypt, last string, done int64) error {
	old, _, err := d.livingInstance(ctx, "schema_version", version)
	if err != nil {
		return err
	}
	err = d.Tx(ctx, func(tx Tx) error {
		for _, f := range ce.fields {
			var err error
			if old == "" {
				err = d.closeRelease(ctx, tx.q(), ce.m, f)
			} else {
				_, err = tx.q().ExecContext(ctx, `UPDATE ormpp_migration_progress SET state = ? WHERE version = ? AND step = ?`,
					trailingState, version, releaseStep(ce.m, f))
			}
			if err != nil {
				return err
			}
		}
		return d.writeProgress(ctx, tx.q(), version, ce.name, last, done, "done")
	})
	if err != nil || old != "" {
		return err
	}
	return d.dropPlainUniques(ctx, ce.m, ce.fields)
}

func columnMark(prefix, table, column string) string { return prefix + table + "." + column }

// closeRelease zieht die Freigaben der Spalte zurück und vermerkt, dass es keine neue gibt.
func (d *DB) closeRelease(ctx context.Context, q queryer, m *model, f *field) error {
	if _, err := q.ExecContext(ctx, `DELETE FROM ormpp_migration_progress WHERE step = ?`, releaseStep(m, f)); err != nil {
		return err
	}
	return d.writeMark(ctx, q, columnMark(closedMark, m.table, f.column))
}

// releaseClosed: schon der Vermerk an sich sperrt, auch wenn er nicht zu prüfen ist.
func (d *DB) releaseClosed(ctx context.Context, m *model, f *field) (bool, error) {
	p, err := d.readProgress(ctx, 0, columnMark(closedMark, m.table, f.column))
	return p.state != "", err
}

type trailingRelease struct {
	version int
	m       *model
	f       *field
}

// settleReleases rechnet nachgelaufenen Klartext um und ergänzt Vermerke früherer Stände.
func (d *DB) settleReleases(ctx context.Context, batch int) error {
	if err := d.closeTrailing(ctx, batch, false); err != nil {
		return err
	}
	return d.adoptClosed(ctx)
}

// closeTrailing rechnet nachgelaufenen Klartext um und schließt die Freigaben. Mit strict
// scheitert es an einer Zeile, die sich nicht umrechnen lässt.
func (d *DB) closeTrailing(ctx context.Context, batch int, strict bool) error {
	open, err := d.trailingReleases(ctx)
	if err != nil {
		return err
	}
	for _, r := range open {
		old, _, err := d.livingInstance(ctx, "schema_version", r.version)
		if err != nil {
			return err
		}
		if old != "" {
			continue
		}
		err = d.closeColumn(ctx, r, batch)
		if err != nil && strict {
			return err
		}
		if err != nil {
			slog.Warn("orm: nachgelaufener Klartext bleibt stehen", "tabelle", r.m.table, "spalte", r.f.column, "fehler", err)
		}
	}
	return nil
}

// trailingReleases sind die offen gebliebenen Freigaben zu Spalten, die diese Instanz kennt.
func (d *DB) trailingReleases(ctx context.Context) ([]trailingRelease, error) {
	rows, err := d.q().QueryContext(ctx,
		`SELECT version, step FROM ormpp_migration_progress WHERE state = ? ORDER BY version, step`, trailingState)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []trailingRelease
	for rows.Next() {
		var version int
		var step string
		if err := rows.Scan(&version, &step); err != nil {
			return nil, err
		}
		if m, f := d.releasedColumn(step); f != nil && version <= d.schemaVersion {
			out = append(out, trailingRelease{version, m, f})
		}
	}
	return out, rows.Err()
}

func (d *DB) releasedColumn(step string) (*model, *field) {
	for _, m := range d.reg.ordered {
		for _, f := range m.encryptedFields() {
			if releaseStep(m, f) == step {
				return m, f
			}
		}
	}
	return nil, nil
}

func (d *DB) closeColumn(ctx context.Context, r trailingRelease, batch int) error {
	released, err := d.released(ctx, r.version, r.m, r.f)
	if err != nil {
		return err
	}
	if !released {
		closed, err := d.releaseClosed(ctx, r.m, r.f)
		if err != nil || !closed {
			return err // eine nicht beglaubigte Zeile bleibt liegen
		}
		return d.closeRelease(ctx, d.q(), r.m, r.f)
	}
	ce := &compiledEncrypt{m: r.m, fields: []*field{r.f}, name: "encrypt:" + r.m.name + "." + r.f.name}
	if err := d.guardEncrypt(ctx, r.version, ce); err != nil {
		return err
	}
	if err := d.convertRows(ctx, ce, batch); err != nil {
		return fmt.Errorf("orm: nachgelaufener Klartext in %s.%s: %w", r.m.table, r.f.column, err)
	}
	if err := d.Tx(ctx, func(tx Tx) error { return d.closeRelease(ctx, tx.q(), r.m, r.f) }); err != nil {
		return err
	}
	return d.dropPlainUniques(ctx, r.m, []*field{r.f})
}

// convertRows rechnet die Zeilen einmal durch, ohne Fortschritt zu führen.
func (d *DB) convertRows(ctx context.Context, ce *compiledEncrypt, batch int) error {
	var after *rowKey
	var stale staleBatch
	for {
		b, err := d.readEncryptBatch(ctx, ce, after, batch)
		if err != nil || b.rows == 0 {
			return err
		}
		changed, err := d.writeEncrypted(ctx, ce, b.updates, func(_ Tx, cause error) error { return cause })
		if err != nil {
			return err
		}
		if changed != nil {
			if err := stale.wait(ctx, ce.m, *changed, d.rowAttempts); err != nil {
				return err
			}
			continue
		}
		stale, after = 0, &b.last
	}
}

// adoptClosed vermerkt Spalten, deren Umstellung ein früherer Stand ohne Vermerk beendet hat.
func (d *DB) adoptClosed(ctx context.Context) error {
	st, err := d.readSchemaState(ctx)
	if err != nil {
		return err
	}
	for version, steps := range d.migrations {
		for _, s := range steps {
			es, ok := s.(*encryptFieldsStep)
			if !ok {
				continue
			}
			ce, err := d.compileEncrypt(es)
			if err != nil {
				continue // das Model gibt es nicht mehr
			}
			if err := d.adoptStep(ctx, version, version <= st.current, ce); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *DB) adoptStep(ctx context.Context, version int, applied bool, ce *compiledEncrypt) error {
	p, err := d.readProgress(ctx, version, ce.name)
	if err != nil || !applied && p.state != "done" {
		return err
	}
	for _, f := range ce.fields {
		if err := d.adoptColumn(ctx, version, p.state == "done", ce.m, f); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) adoptColumn(ctx context.Context, version int, done bool, m *model, f *field) error {
	release, err := d.readProgress(ctx, version, releaseStep(m, f))
	if err != nil || release.state != "" {
		return err
	}
	closed, err := d.releaseClosed(ctx, m, f)
	if err != nil {
		return err
	}
	if closed { // ein Abbruch kann zwischen Vermerk und Index liegen
		return d.dropPlainUniques(ctx, m, []*field{f})
	}
	if !done {
		// Ohne Fortschritt belegt nur die Spalte selbst, dass sie umgestellt ist.
		if plain, err := d.stillPlain(ctx, m, f, 100); err != nil || plain {
			return nil
		}
	}
	if err := d.writeMark(ctx, d.q(), columnMark(closedMark, m.table, f.column)); err != nil {
		return err
	}
	return d.dropPlainUniques(ctx, m, []*field{f})
}

// dropColumnMarks: eine entfernte Spalte darf später neu angelegt und umgestellt werden.
func (d *DB) dropColumnMarks(ctx context.Context, table, column string) error {
	for _, prefix := range []string{closedMark, filledMark} {
		if err := d.dropMark(ctx, columnMark(prefix, table, column)); err != nil {
			return err
		}
	}
	return nil
}

// dropTableMarks räumt die Vermerke einer entfernten Tabelle weg.
func (d *DB) dropTableMarks(ctx context.Context, m *model) error {
	for _, f := range m.encryptedFields() {
		if err := d.dropColumnMarks(ctx, m.table, f.column); err != nil {
			return err
		}
	}
	return d.dropMark(ctx, boundMark+m.table)
}
