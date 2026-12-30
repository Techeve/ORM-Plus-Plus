package orm

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
)

// ORM++ speichert auch den leeren Text verschlüsselt. Einen leeren Blob
// hinterlassen nur eine nachträglich ergänzte Pflichtspalte und Instanzen, die
// sie noch nicht kennen.

const fillStep = "fill-empty"

func (d *DB) fillReformat() reformat {
	return reformat{
		name:    fillStep,
		older:   d.olderSchema,
		applies: func(m *model) bool { return m.hasEncrypted },
		convert: d.fillTable,
	}
}

// olderSchema: Eine Instanz, die eine neue Spalte nicht kennt, steht im
// Register oder darf bis zum Abschluss der Migration jederzeit starten.
func (d *DB) olderSchema(ctx context.Context) (bool, error) {
	st, err := d.readSchemaState(ctx)
	if err != nil || st.current < d.schemaVersion {
		return true, err
	}
	return d.instancesBelow(ctx, "schema_version", d.schemaVersion)
}

// fillEmpty füllt leere Zellen. Mit RequireBound merkt es sich danach die
// Tabellen, in denen keine mehr entstehen können.
func (d *DB) fillEmpty(ctx context.Context, batch int) error {
	r := d.fillReformat()
	if err := d.reformat(ctx, r, batch); err != nil || !d.opts.requireBound {
		return err
	}
	states, err := d.reformatStates(ctx, r)
	if err != nil {
		return err
	}
	rejected := map[*field]bool{}
	for _, m := range d.reg.ordered {
		if states[m.table].done {
			for _, f := range m.encryptedFields() {
				rejected[f] = true
			}
		}
	}
	d.noEmpty.Store(&rejected)
	return nil
}

// rejectsEmpty: ein leerer Blob ist in dieser Spalte keine fehlende Angabe mehr.
func (d *DB) rejectsEmpty(f *field) bool {
	rejected := d.noEmpty.Load()
	return rejected != nil && (*rejected)[f]
}

// reopenFill lässt eine Tabelle von vorn beginnen: sie kann wieder leere Zellen haben.
func (d *DB) reopenFill(ctx context.Context, m *model) error {
	_, err := d.q().ExecContext(ctx,
		`DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = ?`, d.fillReformat().step(m))
	return err
}

func (m *model) encryptedFields() []*field {
	var fields []*field
	for _, f := range m.fields {
		if f.encrypted {
			fields = append(fields, f)
		}
	}
	return fields
}

// fillTable ersetzt leere Blobs durch den verschlüsselten Leerwert, bei
// Zeigerfeldern durch NULL. Was sich nicht füllen lässt, bleibt lesbar liegen.
func (d *DB) fillTable(ctx context.Context, m *model, batch int) (clean bool, err error) {
	fields := m.encryptedFields()
	conds := make([]string, len(fields))
	for i, f := range fields {
		conds[i] = fmt.Sprintf("length(%q) = 0", f.column)
	}
	broken, err := d.rewriteTable(ctx, m, tableRewrite{
		cond: "(" + strings.Join(conds, " OR ") + ")", fields: fields, skipRejected: true,
		row: func(key rowKey, values []any) (rowUpdate, int, error) { return d.fillRow(m, fields, key, values) },
	}, batch)
	if err != nil {
		return false, err
	}
	if broken > 0 {
		slog.Warn("orm: leere verschlüsselte Werte bleiben stehen", "tabelle", m.table, "werte", broken)
	}
	return broken == 0, nil
}

func (d *DB) fillRow(m *model, fields []*field, key rowKey, values []any) (u rowUpdate, broken int, err error) {
	u.rowKey = key
	cell, cellErr := m.cellAt(key)
	for i, f := range fields {
		if blob, ok := values[i].([]byte); !ok || len(blob) > 0 {
			continue
		}
		var filled any
		if !f.nullable {
			if cellErr != nil || cell.pk == "" { // ohne Stelle lässt sich nichts binden
				broken++
				continue
			}
			if filled, err = encryptValue(d.opts.keys, nil, cell, f.column); err != nil {
				return u, 0, err
			}
		}
		u.set(f.column, filled)
		u.expectEmpty(f.column)
	}
	return u, broken, nil
}

// expectEmpty: ein leerer Blob als Parameter käme bei manchen Treibern als NULL an.
func (u *rowUpdate) expectEmpty(column string) {
	u.conds = append(u.conds, fmt.Sprintf(" AND length(%q) = 0", column))
}
