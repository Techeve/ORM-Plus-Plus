package orm

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
)

// EncryptFields verschlüsselt Klartext nur in Spalten, deren Umstellung
// nachweislich läuft. Die Freigabe entsteht, solange dort nichts Verschlüsseltes
// liegt, und ist selbst verschlüsselt: nur die Anwendung kann sie ausstellen.

var errPlaintextClosed = errors.New("orm: Klartext in einer Spalte, deren Nachverschlüsselung nicht mehr läuft — " +
	"Zelle leeren, starten und den Wert über die Anwendung neu setzen; " +
	"einen mit einer älteren ORM++-Version unterbrochenen Schritt mit dieser zu Ende bringen")

// encryptGuard ist, was ein Schritt an einem gespeicherten Wert annimmt.
type encryptGuard struct {
	open        map[*field]bool // Spalten mit Freigabe
	rejectEmpty bool            // RequireBound und die Tabelle ist gefüllt
}

func (g encryptGuard) admits(f *field, raw any, encrypted bool) error {
	blob, _ := rawBytes(raw)
	switch {
	case encrypted:
		return nil
	case len(blob) == 0 && g.rejectEmpty:
		return fmt.Errorf("%w: der Wert ist leer", ErrUnboundCiphertext)
	case len(blob) > 0 && !g.open[f]:
		return errPlaintextClosed
	}
	return nil
}

func releaseStep(m *model, f *field) string { return "encrypt-open:" + m.table + "." + f.column }

// releaseCell bindet eine Freigabe an ihre Zeile und Version.
func releaseCell(version int, step string) cellRef {
	return cellRef{table: "ormpp_migration_progress", pk: fmt.Sprintf("%d/%s", version, step)}
}

// openEncrypts stellt die Freigaben aller anstehenden Schritte aus, bevor der
// erste eine Spalte ändert.
func (d *DB) openEncrypts(ctx context.Context, pending []versionSteps, batch int) error {
	for _, vs := range pending {
		for _, ce := range vs.encrypts {
			if err := d.openEncrypt(ctx, vs.version, ce, batch); err != nil {
				return fmt.Errorf("orm: EncryptFields %s: %w", ce.name, err)
			}
		}
	}
	return nil
}

func (d *DB) openEncrypt(ctx context.Context, version int, ce *compiledEncrypt, batch int) error {
	p, err := d.readProgress(ctx, version, ce.name)
	if err != nil || p.state == "done" {
		return err
	}
	for _, f := range ce.fields {
		if err := d.openColumn(ctx, version, ce, f, p.state != "", batch); err != nil {
			return err
		}
	}
	return nil
}

// openColumn gibt die Spalte frei, wenn ihre Umstellung nachweislich noch nicht begonnen hat.
// started: der Schritt hat schon einen Fortschritt.
func (d *DB) openColumn(ctx context.Context, version int, ce *compiledEncrypt, f *field, started bool, batch int) error {
	closed, err := d.releaseClosed(ctx, ce.m, f)
	if err != nil || closed {
		return err
	}
	released, err := d.released(ctx, version, ce.m, f)
	if err != nil || released && started {
		return err
	}
	plain, err := d.stillPlain(ctx, ce.m, f, batch)
	switch {
	case err != nil:
		return err
	case released && !plain:
		// Eine Freigabe ohne Fortschritt neben Ciphertext stammt nicht aus diesem Lauf.
		return fmt.Errorf("%w: %s.%s trägt eine Freigabe, aber keinen Fortschritt", errPlaintextClosed, ce.m.table, f.column)
	case plain && !released:
		if err := d.release(ctx, version, ce.m, f); err != nil {
			return err
		}
	}
	return d.markStarted(ctx, version, ce)
}

// markStarted: mit dem Fortschritt neben der Freigabe lässt sich ein Abbruch von einer
// eingespielten Zeile unterscheiden.
func (d *DB) markStarted(ctx context.Context, version int, ce *compiledEncrypt) error {
	p, err := d.readProgress(ctx, version, ce.name)
	if err != nil || p.state != "" {
		return err
	}
	return d.writeProgress(ctx, d.q(), version, ce.name, "", 0, "running")
}

// released: eine beglaubigte Freigabe gilt, solange kein Vermerk die Spalte geschlossen hat.
func (d *DB) released(ctx context.Context, version int, m *model, f *field) (bool, error) {
	step := releaseStep(m, f)
	p, err := d.readProgress(ctx, version, step)
	if err != nil || !d.genuine(version, step, p.lastKey) {
		return false, err
	}
	closed, err := d.releaseClosed(ctx, m, f)
	return !closed, err
}

// release vermerkt die Spalte als offen. Sie hat damit wieder Klartext und
// vielleicht leere Werte.
func (d *DB) release(ctx context.Context, version int, m *model, f *field) error {
	step := releaseStep(m, f)
	blob, err := encryptValue(d.opts.keys, []byte(step), releaseCell(version, step), "last_key")
	if err != nil {
		return err
	}
	if err := d.reopenFill(ctx, m); err != nil {
		return err
	}
	return d.writeProgress(ctx, d.q(), version, step, base64.StdEncoding.EncodeToString(blob), 0, "open")
}

// stillPlain: die Umstellung der Spalte hat nachweislich noch nicht begonnen.
// Ein Wert, der weder zu öffnen noch sicher Klartext ist, ist ein Fehler.
func (d *DB) stillPlain(ctx context.Context, m *model, f *field, batch int) (bool, error) {
	// Ein Textfeld in einer Binärspalte wurde schon umgestellt oder nie als Klartext angelegt.
	if macKind(f) == dString {
		blobs, err := d.dial.blobColumns(d.q(), m.table)
		if err != nil || slices.Contains(blobs, f.column) {
			return false, err
		}
	}
	cols := append(m.keyColumns(), f.column)
	var after *rowKey
	cond := fmt.Sprintf("%q IS NOT NULL", f.column)
	for {
		limit, err := d.rowsWithinBytes(ctx, m, []string{f.column}, cond, nil, after, batch)
		if err != nil {
			return false, err
		}
		where, args := m.pageWhere(cond, nil, after)
		query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(cols...), m.table) + where + m.pageTail(limit)
		rows, err := queryRaw(ctx, d.q(), query, args, len(cols))
		if err != nil || len(rows) == 0 {
			return err == nil, err
		}
		for _, raws := range rows {
			key, values := m.splitKey(raws)
			encrypted, err := d.isCiphertext(m, f, key, values[0])
			if err != nil || encrypted {
				return false, err
			}
			after = &key
		}
	}
}

func (d *DB) isCiphertext(m *model, f *field, key rowKey, raw any) (bool, error) {
	cell, err := m.cellAt(key)
	if err != nil {
		return false, err
	}
	_, encrypted, err := d.openStored(f, cell, raw)
	if err != nil {
		return false, m.encryptError(f, cell, err)
	}
	return encrypted, nil
}

func (m *model) encryptError(f *field, cell cellRef, err error) error {
	return fmt.Errorf("orm: EncryptFields: Tabelle %s, Schlüssel %s, Feld %s.%s: %w",
		m.table, cell.pk, m.name, f.name, err)
}

// guardEncrypt liest, was der Schritt an gespeicherten Werten annehmen darf.
func (d *DB) guardEncrypt(ctx context.Context, version int, ce *compiledEncrypt) error {
	ce.guard = encryptGuard{open: map[*field]bool{}}
	for _, f := range ce.fields {
		released, err := d.released(ctx, version, ce.m, f)
		if err != nil {
			return err
		}
		ce.guard.open[f] = released
	}
	if !d.opts.requireBound {
		return nil
	}
	states, err := d.reformatStates(ctx, d.fillReformat())
	ce.guard.rejectEmpty = states[ce.m.table].done
	return err
}
