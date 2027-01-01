package orm

import (
	"context"
	"fmt"
	"strings"
)

// Fehlende Suchwerte zu vorhandenem Geheimtext: etwa wenn ein Feld nachträglich lookup bekommt oder
// eine Instanz schreibt, die das Suchfeld nicht kennt.

const lookupFillStep = "lookup-fill"

func (d *DB) lookupFillReformat() reformat {
	return reformat{
		name:    lookupFillStep,
		older:   d.olderSchema,
		applies: func(m *model) bool { return len(m.lookups) > 0 },
		convert: d.fillLookups,
	}
}

func (d *DB) fillLookups(ctx context.Context, m *model, batch int) (bool, error) {
	conds := make([]string, len(m.lookups))
	for i, f := range m.lookups {
		conds[i] = fmt.Sprintf("%q IS NULL AND length(%q) > 0", f.lookupColumn(), f.column)
	}
	return d.writeIndexes(ctx, m, indexRewrite{
		cond: "((" + strings.Join(conds, ") OR (") + "))",
		stale: func(value, index any) bool {
			blob, _ := rawBytes(value)
			return index == nil && len(blob) > 0
		},
	}, batch)
}

// reopenLookupFill: eine neue Index-Spalte ist für den ganzen Bestand leer.
func (d *DB) reopenLookupFill(ctx context.Context, m *model) error {
	_, err := d.q().ExecContext(ctx,
		`DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = ?`, d.lookupFillReformat().step(m))
	return err
}
