package orm

import (
	"context"
	"fmt"
	"log/slog"
)

// Ist eine Spalte nachweislich gefüllt oder eine Tabelle nachweislich ganz gebunden, weist jede
// Instanz dort Leeres beziehungsweise Ungebundenes zurück. Nachweis ist ein beglaubigter Vermerk.

// enforcement ist, was diese Instanz beim Lesen zurückweist.
type enforcement struct {
	filled map[string]bool // Tabelle.Spalte: ein leerer Wert fehlt nicht, er wurde entfernt (RequireBound)
	bound  map[string]bool // Tabelle: hier liegt nichts Ungebundenes mehr
}

// rejectsEmpty: ein leerer Blob ist in dieser Spalte keine fehlende Angabe mehr.
func (d *DB) rejectsEmpty(table string, f *field) bool {
	e := d.enforced.Load()
	return d.opts.requireBound && e != nil && e.filled[table+"."+f.column]
}

func (d *DB) rejectsUnbound(table string) bool {
	e := d.enforced.Load()
	return d.opts.requireBound || e != nil && e.bound[table]
}

// encryptedModels sind die Modelle mit verschlüsselten Feldern, auch die alten eines ReplaceModel.
func (d *DB) encryptedModels() []*model {
	var models []*model
	for _, m := range d.reg.ordered {
		if m.hasEncrypted {
			models = append(models, m)
		}
	}
	for _, steps := range d.migrations {
		for _, s := range steps {
			if rs, ok := s.(*replaceStep); ok {
				if cr, err := d.compileReplace(rs); err == nil && cr.oldM.hasEncrypted {
					models = append(models, cr.oldM)
				}
			}
		}
	}
	return models
}

func (d *DB) loadEnforcement(ctx context.Context) error {
	e := enforcement{filled: map[string]bool{}, bound: map[string]bool{}}
	for _, m := range d.encryptedModels() {
		for _, f := range m.encryptedFields() {
			marked, err := d.hasMark(ctx, columnMark(filledMark, m.table, f.column))
			if err != nil {
				return err
			}
			if marked {
				e.filled[m.table+"."+f.column] = true
			}
		}
		marked, err := d.hasMark(ctx, boundMark+m.table)
		if err != nil {
			return err
		}
		if marked {
			e.bound[m.table] = true
		}
	}
	d.enforced.Store(&e)
	return nil
}

// markFilled vermerkt die Spalten, deren Auffüllen beendet ist, auch von einem früheren Stand.
func (d *DB) markFilled(ctx context.Context) error {
	states, err := d.reformatStates(ctx, d.fillReformat())
	if err != nil {
		return err
	}
	for _, m := range d.encryptedModels() {
		if !states[m.table].done {
			continue
		}
		for _, f := range m.encryptedFields() {
			if err := d.markOnce(ctx, columnMark(filledMark, m.table, f.column)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *DB) markOnce(ctx context.Context, name string) error {
	marked, err := d.hasMark(ctx, name)
	if err != nil || marked {
		return err
	}
	return d.writeMark(ctx, d.q(), name)
}

// reopenBinding verwirft Vermerke, die nicht mehr gelten: eine ältere Instanz steht im Register, oder
// der Stand der Umstellung fehlt — Versionen, die nur lesen, entfernen ihn, weil sie ungebunden schreiben.
func (d *DB) reopenBinding(ctx context.Context) error {
	states, err := d.reformatStates(ctx, d.bindReformat())
	if err != nil {
		return err
	}
	old, err := d.instancesBelow(ctx, "format", formatWritesBound)
	if err != nil {
		return err
	}
	for _, m := range d.encryptedModels() {
		if _, known := states[m.table]; old || !known {
			if err := d.dropMark(ctx, boundMark+m.table); err != nil {
				return err
			}
		}
	}
	return nil
}

// markBound prüft Tabellen, deren Umstellung beendet ist, einmal ganz und vermerkt sie, wenn dort
// nichts Ungebundenes liegt und keine Instanz es mehr schreibt.
func (d *DB) markBound(ctx context.Context) error {
	states, err := d.reformatStates(ctx, d.bindReformat())
	if err != nil {
		return err
	}
	old, err := d.instancesBelow(ctx, "format", formatWritesBound)
	if err != nil || old {
		return err
	}
	for _, m := range d.encryptedModels() {
		if !states[m.table].done {
			continue
		}
		if err := d.markIfBound(ctx, m); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) markIfBound(ctx context.Context, m *model) error {
	marked, err := d.hasMark(ctx, boundMark+m.table)
	if err != nil || marked {
		return err
	}
	cols, err := d.dial.tableColumns(d.q(), m.table)
	if err != nil || len(cols) == 0 {
		return err
	}
	cond, args, _ := unboundCond(m)
	ids, err := queryStrings(ctx, d.q(), fmt.Sprintf(`SELECT %q FROM %q WHERE %s LIMIT 1`, m.pk.column, m.table, cond), args)
	if err != nil {
		return err
	}
	if len(ids) > 0 {
		slog.Warn("orm: ungebundene Werte vorhanden, sie bleiben lesbar", "tabelle", m.table, "schlüssel", ids[0])
		return nil
	}
	return d.writeMark(ctx, d.q(), boundMark+m.table)
}

// followBinding: Startet im Betrieb wieder eine Instanz, die ungebunden schreibt, gilt keine
// Tabelle mehr als umgestellt.
func (d *DB) followBinding(ctx context.Context) error {
	e := d.enforced.Load()
	if e == nil || len(e.bound) == 0 {
		return nil
	}
	id, _, err := d.livingInstance(ctx, "format", formatWritesBound)
	if err != nil || id == "" {
		return err
	}
	d.enforced.Store(&enforcement{filled: e.filled})
	for table := range e.bound {
		if err := d.dropMark(ctx, boundMark+table); err != nil {
			return err
		}
		if err := d.dropMark(ctx, bindStep+":"+table); err != nil {
			return err
		}
	}
	return nil
}
