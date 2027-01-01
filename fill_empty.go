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

// reopenFill lässt eine Tabelle von vorn beginnen: sie kann wieder leere Zellen haben, in den
// genannten Spalten oder ohne Angabe in allen.
func (d *DB) reopenFill(ctx context.Context, m *model, fields ...*field) error {
	if len(fields) == 0 {
		fields = m.encryptedFields()
	}
	for _, f := range fields {
		if err := d.dropMark(ctx, columnMark(filledMark, m.table, f.column)); err != nil {
			return err
		}
	}
	d.forgetFilled(m, fields)
	return d.dropMark(ctx, d.fillReformat().step(m))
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
	// Vermerkte Spalten waren schon gefüllt: was dort leer ist, wird nicht zu einem gültigen Wert.
	var fields []*field
	for _, f := range m.encryptedFields() {
		if e := d.enforced.Load(); e == nil || !e.filled[m.table+"."+f.column] {
			fields = append(fields, f)
		}
	}
	if len(fields) == 0 {
		return true, nil
	}
	conds := make([]string, len(fields))
	for i, f := range fields {
		conds[i] = fmt.Sprintf("length(%q) = 0", f.column)
	}
	broken, contested, err := d.rewriteTable(ctx, m, tableRewrite{
		cond: "(" + strings.Join(conds, " OR ") + ")", fields: fields, skipRejected: true,
		row: func(key rowKey, values []any) (rowUpdate, int, error) { return d.fillRow(m, fields, key, values) },
	}, batch)
	if err != nil {
		return false, err
	}
	if broken > 0 {
		slog.Warn("orm: leere verschlüsselte Werte bleiben stehen", "tabelle", m.table, "werte", broken)
	}
	return broken == 0 && contested == 0, nil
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
		u.expect(f.column, values[i])
	}
	return u, broken, nil
}
