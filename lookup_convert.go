package orm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
)

// Umstellung des Bestands auf Suchwerte mit eigenem Indexschlüssel. Die
// Suchwerte sind abgeleitet: Sie entstehen neu aus dem verschlüsselten Wert.

const lookupStep = "lookup-key"

func (d *DB) lookupReformat() reformat {
	return reformat{
		name:    lookupStep,
		format:  formatWritesLookupKey,
		applies: func(m *model) bool { return len(m.lookups) > 0 },
		convert: d.rekeyTable,
	}
}

// convertLookups stellt um, wenn diese Instanz das neue Format schreibt, und
// merkt sich die Tabellen, in denen nichts Altes mehr zu suchen ist.
func (d *DB) convertLookups(ctx context.Context, batch int) error {
	models := d.lookupModels()
	if len(models) == 0 {
		return nil
	}
	r := d.lookupReformat()
	if d.format.Load() >= formatWritesLookupKey {
		if err := d.settleUntouched(ctx, r, models); err != nil {
			return err
		}
		if err := d.reformat(ctx, r, batch); err != nil {
			return err
		}
	}
	states, err := d.reformatStates(ctx, r)
	if err != nil {
		return err
	}
	for _, m := range models {
		if states[m.table].done {
			d.lookup.settled.Store(m, true)
		} else {
			d.lookup.settled.Delete(m)
		}
	}
	return nil
}

// reopenLookupTables: Eine ältere Instanz schreibt wieder das alte Format.
func (d *DB) reopenLookupTables(ctx context.Context) error {
	r := d.lookupReformat()
	for _, m := range d.lookupModels() {
		d.lookup.settled.Delete(m)
		if _, err := d.q().ExecContext(ctx, `DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = ?`,
			r.step(m)); err != nil {
			return err
		}
	}
	return nil
}

// settleUntouched: Wo nie ein alter Suchwert lag und keine Instanz eines
// schreiben kann, gibt es nichts abzuwarten.
func (d *DB) settleUntouched(ctx context.Context, r reformat, models []*model) error {
	states, err := d.reformatStates(ctx, r)
	if err != nil {
		return err
	}
	if old, err := d.instancesBelow(ctx, r.format); err != nil || old {
		return err
	}
	for _, m := range models {
		if _, seen := states[m.table]; seen {
			continue
		}
		cond, args := oldIndexCond(m)
		var found bool
		query := fmt.Sprintf("SELECT EXISTS (SELECT 1 FROM %q WHERE %s)", m.table, cond)
		if err := d.q().QueryRowContext(ctx, query, args...).Scan(&found); err != nil {
			return err
		}
		if found {
			continue
		}
		if err := d.writeReformatState(ctx, r, m, reformatState{since: nowUTC(), runs: 1, done: true}); err != nil {
			return err
		}
	}
	return nil
}

// oldIndexCond trifft Zeilen mit mindestens einem Suchwert im alten Format.
func oldIndexCond(m *model) (string, []any) {
	conds := make([]string, len(m.lookups))
	args := make([]any, len(m.lookups))
	for i, f := range m.lookups {
		conds[i], args[i] = fmt.Sprintf("length(%q) = ?", f.lookupColumn()), legacyIndexSize
	}
	return "(" + strings.Join(conds, " OR ") + ")", args
}

// rekeyTable rechnet die alten Suchwerte einer Tabelle neu. Was nicht geht,
// bleibt liegen und hält die Tabelle offen: daran soll der Start nicht scheitern.
func (d *DB) rekeyTable(ctx context.Context, m *model, batch int) (bool, error) {
	cond, condArgs := oldIndexCond(m)
	cols := m.keyColumns()
	for _, f := range m.lookups {
		cols = append(cols, f.column, f.lookupColumn())
	}
	left := 0
	var after *rowKey
	var stale staleBatch
	for {
		where, args := m.pageWhere(cond, condArgs, after)
		query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(cols...), m.table) + where + m.pageTail(batch)
		rows, err := queryRaw(ctx, d.q(), query, args, len(cols))
		if err != nil {
			return false, err
		}
		if len(rows) == 0 {
			break
		}
		updates, last, unreadable := d.rekeyRows(m, rows)
		changed, kept, err := d.writeRekeyed(ctx, m, updates)
		if err != nil {
			return false, err
		}
		if changed != nil {
			if err := stale.wait(ctx, m, *changed); err != nil {
				return false, err
			}
			continue // Stapel mit dem neuen Stand noch einmal lesen
		}
		stale, after = 0, &last
		left += unreadable + kept
	}
	if left > 0 {
		slog.Warn("orm: Suchwerte nicht umgestellt", "tabelle", m.table, "werte", left)
	}
	return left == 0, nil
}

// rekeyRows stellt je altem Suchwert eine Änderung zusammen, damit eine
// Dublette die übrigen Spalten ihrer Zeile nicht aufhält.
func (d *DB) rekeyRows(m *model, rows [][]any) (updates []rowUpdate, last rowKey, unreadable int) {
	for _, raws := range rows {
		key, values := m.splitKey(raws)
		last = key
		for i, f := range m.lookups {
			value, index := values[2*i], values[2*i+1]
			if old, _ := rawBytes(index); len(old) != legacyIndexSize {
				continue
			}
			next, err := d.indexFrom(m, f, key, value)
			if err != nil {
				slog.Warn("orm: Wert nicht lesbar, Suchwert bleibt alt",
					"tabelle", m.table, "schlüssel", key.pkText(), "feld", f.name)
				unreadable++
				continue
			}
			u := rowUpdate{rowKey: key}
			u.set(f.lookupColumn(), next)
			u.expect(f.column, value)
			u.expect(f.lookupColumn(), index)
			updates = append(updates, u)
		}
	}
	return updates, last, unreadable
}

// indexFrom rechnet den Suchwert aus dem gespeicherten Ciphertext.
func (d *DB) indexFrom(m *model, f *field, key rowKey, value any) (any, error) {
	cell, err := m.cellAt(key)
	if err != nil {
		return nil, err
	}
	blob, _ := rawBytes(value)
	if len(blob) == 0 || d.opts.requireBound && blob[0] == cipherUnbound {
		return nil, ErrUnboundCiphertext
	}
	plain, err := decryptValue(d.opts.keys, blob, cell, f.column)
	if err != nil {
		return nil, err
	}
	return d.lookupValue(cell, f, string(plain))
}

func isDuplicate(err error) bool {
	return errors.Is(constraintErr(err, ErrInvalidReference), ErrUniqueConflict)
}

// writeRekeyed schreibt den Stapel. Verletzt er unique, einzeln in eigenen
// Transaktionen: PostgreSQL bricht nach einem Fehler die ganze ab.
func (d *DB) writeRekeyed(ctx context.Context, m *model, updates []rowUpdate) (changed *rowKey, kept int, err error) {
	changed, kept, err = d.applyRowUpdates(ctx, m, updates, nil)
	if !isDuplicate(err) {
		return changed, kept, err
	}
	kept = 0
	for u := range slices.Chunk(updates, 1) {
		changed, skipped, err := d.applyRowUpdates(ctx, m, u, nil)
		switch {
		case isDuplicate(err):
			slog.Warn("orm: Wert trotz unique mehrfach vorhanden, Suchwert bleibt alt",
				"tabelle", m.table, "schlüssel", u[0].pkText(), "spalte", u[0].cols[0])
			kept++
		case err != nil || changed != nil:
			return changed, 0, err
		default:
			kept += skipped
		}
	}
	return nil, kept, nil
}
