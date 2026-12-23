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
	return reformat{
		name:    bindStep,
		format:  formatWritesBound,
		applies: func(m *model) bool { return m.hasEncrypted },
		convert: d.bindTable,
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
	cond, condArgs, fields := unboundCond(m)
	cols := []string{m.pk.column}
	for _, f := range fields {
		cols = append(cols, f.column)
	}
	if m.tenanted() {
		cols = append(cols, "tenant_id")
	}
	query := fmt.Sprintf(`SELECT %s FROM %q WHERE %q > ? AND %s ORDER BY %q LIMIT %d`,
		quoteAll(cols...), m.table, m.pk.column, cond, m.pk.column, batch)

	broken := 0
	for last := ""; ; {
		updates, next, skipped, err := d.readUnbound(ctx, m, fields, query, append([]any{last}, condArgs...))
		if err != nil {
			return false, err
		}
		if next == "" {
			break
		}
		changed, unsealed, err := d.applyRowUpdates(ctx, m, updates, nil)
		if err != nil {
			return false, err
		}
		if changed {
			continue // Stapel mit dem neuen Stand noch einmal lesen
		}
		broken += skipped + unsealed
		last = next
	}
	if broken > 0 {
		slog.Warn("orm: verschlüsselte Werte nicht lesbar, bleiben ungebunden", "tabelle", m.table, "werte", broken)
	}
	return broken == 0, nil
}

// readUnbound liest einen Stapel und verschlüsselt ihn gebunden; last ist der
// letzte gelesene Schlüssel ("" am Ende der Tabelle).
func (d *DB) readUnbound(ctx context.Context, m *model, fields []*field, query string, args []any) (updates []rowUpdate, last string, broken int, err error) {
	rows, err := d.q().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var tenant ID
		blobs := make([][]byte, len(fields))
		ptrs := []any{&last}
		for i := range blobs {
			ptrs = append(ptrs, &blobs[i])
		}
		if m.tenanted() {
			ptrs = append(ptrs, &tenant)
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, "", 0, err
		}
		u := rowUpdate{pk: last}
		cell := m.cell(tenant, last)
		for i, f := range fields {
			if len(blobs[i]) == 0 || blobs[i][0] != cipherUnbound {
				continue
			}
			plain, err := decryptValue(d.opts.keys, blobs[i], cell, f.column)
			if err != nil {
				broken++
				continue
			}
			bound, err := encryptValue(d.opts.keys, plain, cell, f.column)
			if err != nil {
				return nil, "", 0, err
			}
			u.set(f.column, bound)
			u.expect(f.column, blobs[i])
		}
		if len(u.cols) > 0 {
			updates = append(updates, u)
		}
	}
	return updates, last, broken, rows.Err()
}
