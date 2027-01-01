package orm

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
)

// bindStep steht fest: Versionen, die nur lesen, löschen darunter die Marke,
// damit nach einem Rückschritt neu umgestellt wird.
const bindStep = "bind-encrypted"

// bindReformat bindet Ciphertext aus älteren Bibliotheksständen an seine Stelle.
func (d *DB) bindReformat() reformat {
	var copied map[cipherSum]bool // einmal je Lauf, vor dem ersten Binden
	return reformat{
		name:    bindStep,
		format:  formatWritesBound,
		applies: func(m *model) bool { return m.hasEncrypted },
		convert: func(ctx context.Context, m *model, batch int) (_ bool, err error) {
			if copied == nil {
				if copied, err = d.copiedCiphertexts(ctx, batch); err != nil {
					return false, err
				}
			}
			return d.bindUnbound(ctx, m, copied, batch)
		},
	}
}

func (d *DB) bindEncrypted(ctx context.Context, batch int) error {
	if d.opts.requireBound {
		return d.checkAllBound(ctx)
	}
	return d.reformat(ctx, d.bindReformat(), batch)
}

// awaitBoundReaders wartet, bis keine lebende Instanz mehr läuft, die
// gebundene Werte nicht lesen kann: ab hier schreibt diese sie. Mit
// RequireBound müssen die anderen sie auch schreiben. Nach einem Absturz
// steht eine ältere Instanz noch bis zur TTL im Register.
func (d *DB) awaitBoundReaders(ctx context.Context) error {
	if !slices.ContainsFunc(d.reg.ordered, func(m *model) bool { return m.hasEncrypted }) {
		return nil
	}
	need := formatReadsBound
	if d.opts.requireBound {
		need = formatWritesBound
	}
	deadline := time.Now().Add(instanceTTL + 5*time.Second)
	for {
		id, _, err := d.livingInstance(ctx, "format", need)
		if err != nil || id == "" {
			return err
		}
		tooOld := fmt.Errorf("orm: Instanz %s läuft mit einer ORM++-Version, die gebundene verschlüsselte Werte noch nicht kennt — zuerst alle Instanzen anheben", id)
		if time.Now().After(deadline) {
			return tooOld
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (%w)", tooOld, ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

// unboundCond trifft Zeilen mit mindestens einem ungebundenen Wert.
func unboundCond(m *model) (cond string, args []any, fields []*field) {
	var conds []string
	for _, f := range m.fields {
		if f.encrypted {
			conds = append(conds, fmt.Sprintf("substr(%q, 1, 1) = ?", f.column))
			args = append(args, []byte{cipherUnbound})
			fields = append(fields, f)
		}
	}
	return "(" + strings.Join(conds, " OR ") + ")", args, fields
}

// checkAllBound lehnt den Start ab, solange RequireBound Werte unlesbar machte.
// Umgestellt wird hier nichts mehr: ein untergeschobener Wert bekäme sonst
// beim nächsten Start seine Bindung.
func (d *DB) checkAllBound(ctx context.Context) error {
	r := d.bindReformat()
	due, states, err := d.reformatDue(ctx, r)
	if err != nil {
		return err
	}
	for _, m := range due {
		cond, args, _ := unboundCond(m)
		ids, err := queryStrings(ctx, d.q(), fmt.Sprintf(`SELECT %q FROM %q WHERE %s LIMIT 1`, m.pk.column, m.table, cond), args)
		if err != nil {
			return err
		}
		if len(ids) > 0 {
			return fmt.Errorf("%w: %s (%s) — erst ohne orm.RequireBound() starten, bis alles umgestellt ist; nicht entschlüsselbare Werte (siehe Log) neu setzen oder leeren", ErrUnboundCiphertext, m.name, ids[0])
		}
		st := states[m.table]
		st.since, st.runs, st.done = nowUTC(), st.runs+1, true
		if err := d.writeReformatState(ctx, r, m, st); err != nil {
			return err
		}
	}
	return nil
}

// bindTable verschlüsselt die ungebundenen Werte einer Tabelle neu. Nicht
// entschlüsselbare bleiben liegen: ein kaputter Wert soll den Start nicht
// verhindern.
func (d *DB) bindTable(ctx context.Context, m *model, batch int) (clean bool, err error) {
	copied, err := d.copiedCiphertexts(ctx, batch)
	if err != nil {
		return false, err
	}
	return d.bindUnbound(ctx, m, copied, batch)
}

func (d *DB) bindUnbound(ctx context.Context, m *model, copied map[cipherSum]bool, batch int) (clean bool, err error) {
	cond, condArgs, fields := unboundCond(m)
	var bound int
	broken, contested, err := d.rewriteTable(ctx, m, tableRewrite{
		cond: cond, args: condArgs, fields: fields,
		row: func(key rowKey, values []any) (rowUpdate, int, error) {
			u, broken, err := d.bindRow(m, fields, copied, key, values)
			bound += len(u.cols)
			return u, broken, err
		},
	}, batch)
	if err != nil {
		return false, err
	}
	if bound > 0 {
		slog.Info("orm: verschlüsselte Werte an ihre Zeile gebunden", "tabelle", m.table, "werte", bound)
	}
	if broken > 0 {
		slog.Warn("orm: verschlüsselte Werte bleiben ungebunden", "tabelle", m.table, "werte", broken)
	}
	return broken == 0 && contested == 0, nil
}

// tableRewrite beschreibt eine Umstellung der Zeilen, die cond trifft.
type tableRewrite struct {
	cond   string
	args   []any
	fields []*field // hinter keyColumns gelesen
	// row liefert, was an einer Zeile zu schreiben ist, und wie viele Werte liegen bleiben.
	row func(key rowKey, values []any) (rowUpdate, int, error)
	// skipRejected lässt einen von der Datenbank abgelehnten Stapel liegen.
	skipRejected bool
}

// rewriteTable schreibt stapelweise um, bis zum höchsten Schlüssel vom Beginn:
// Spätere Zeilen nimmt der nächste Start. broken zählt, was sich nicht umstellen
// lässt, contested, was sich währenddessen änderte.
func (d *DB) rewriteTable(ctx context.Context, m *model, r tableRewrite, batch int) (broken, contested int, err error) {
	cols := m.keyColumns()
	var values []string
	for _, f := range r.fields {
		cols, values = append(cols, f.column), append(values, f.column)
	}
	top, err := highestKey(ctx, d.q(), m)
	if err != nil {
		return 0, 0, err
	}
	defer func() { warnContested(m, contested) }()
	for after := (*rowKey)(nil); ; {
		limit, err := d.rowsWithinBytes(ctx, m, values, r.cond, r.args, after, batch)
		if err != nil {
			return broken, contested, err
		}
		where, args := m.pageWhereUpTo(r.cond, r.args, after, top)
		query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(cols...), m.table) + where + m.pageTail(limit)
		rows, err := queryRaw(ctx, d.q(), query, args, len(cols))
		if err != nil || len(rows) == 0 {
			return broken, contested, err
		}
		updates, last, skipped, err := m.rewriteRows(r, rows)
		if err != nil {
			return broken, contested, err
		}
		rejected, lost, err := d.writeRewrite(ctx, m, r, updates)
		if err != nil {
			return broken, contested, err
		}
		broken, contested = broken+skipped+rejected, contested+lost
		if len(rows) < limit {
			return broken, contested, nil
		}
		after = &last
	}
}

func warnContested(m *model, rows int) {
	if rows > 0 {
		slog.Warn("orm: Zeilen wurden während der Umstellung geändert, der nächste Start nimmt sie mit",
			"tabelle", m.table, "zeilen", rows)
	}
}

// writeRewrite schreibt einen Stapel. Geht er an einer inzwischen geänderten
// Zeile verloren, folgen seine Zeilen einzeln: Die umkämpfte hält nur sich auf.
func (d *DB) writeRewrite(ctx context.Context, m *model, r tableRewrite, updates []rowUpdate) (rejected, lost int, err error) {
	changed, rejected, err := d.tryRewrite(ctx, m, r, updates)
	if err != nil || changed == nil {
		return rejected, 0, err
	}
	for i := range updates {
		changed, n, err := d.tryRewrite(ctx, m, r, updates[i:i+1])
		if err != nil {
			return rejected, lost, err
		}
		if changed != nil {
			lost++
		}
		rejected += n
	}
	return rejected, lost, nil
}

func (d *DB) tryRewrite(ctx context.Context, m *model, r tableRewrite, updates []rowUpdate) (changed *rowKey, rejected int, err error) {
	changed, rejected, err = d.applyRowUpdates(ctx, m, updates, nil)
	if err != nil && r.skipRejected && isDataError(ctx, err) {
		slog.Warn("orm: Zeilen lassen sich nicht umstellen", "tabelle", m.table, "fehler", err)
		return nil, len(updates), nil
	}
	return changed, rejected, err
}

// rewriteRows bereitet einen gelesenen Stapel vor; last ist seine letzte Zeile.
func (m *model) rewriteRows(r tableRewrite, rows [][]any) (updates []rowUpdate, last rowKey, broken int, err error) {
	for _, raws := range rows {
		key, values := m.splitKey(raws)
		u, failed, err := r.row(key, values)
		if err != nil {
			return nil, rowKey{}, 0, err
		}
		if len(u.cols) > 0 {
			updates = append(updates, u)
		}
		last, broken = key, broken+failed
	}
	return updates, last, broken, nil
}

func (d *DB) bindRow(m *model, fields []*field, copied map[cipherSum]bool, key rowKey, values []any) (u rowUpdate, broken int, err error) {
	u.rowKey = key
	cell, err := m.cellAt(key)
	if err != nil || cell.pk == "" { // ohne Schlüssel gibt es keine Stelle zum Binden
		return u, 0, err
	}
	for i, f := range fields {
		blob, _ := rawBytes(values[i])
		if len(blob) == 0 || blob[0] != cipherUnbound {
			continue
		}
		if copied[sumOf(blob)] {
			warnCopied(m, f, cell)
			broken++
			continue
		}
		plain, err := decryptValue(d.opts.keys, blob, cell, f.column)
		if err != nil {
			broken++
			continue
		}
		bound, err := encryptValue(d.opts.keys, plain, cell, f.column)
		if err != nil {
			return u, 0, err
		}
		u.set(f.column, bound)
		u.expect(f.column, values[i])
	}
	return u, broken, nil
}
