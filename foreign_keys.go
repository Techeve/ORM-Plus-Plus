package orm

import (
	"context"
	"fmt"
	"iter"
	"slices"
)

// ORM++ rüstet keine Fremdschlüssel nach. Wo einer fehlt oder anders handelt als
// deklariert, setzt es die Löschregel selbst durch.

// foreignKeyRef benennt einen Fremdschlüssel über eine Spalte.
type foreignKeyRef struct{ table, column, target string }

type foreignKeyInfo struct {
	foreignKeyRef
	onDelete string // "CASCADE", "SET NULL" oder "RESTRICT"
}

func queryForeignKeys(ctx context.Context, q queryer, query string) ([]foreignKeyInfo, error) {
	rows, err := q.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []foreignKeyInfo
	for rows.Next() {
		var fk foreignKeyInfo
		if err := rows.Scan(&fk.table, &fk.column, &fk.target, &fk.onDelete); err != nil {
			return nil, err
		}
		out = append(out, fk)
	}
	return out, rows.Err()
}

func ruleFromSQL(rule string) onDelete {
	switch rule {
	case odCascade.sql():
		return odCascade
	case odSetNull.sql():
		return odSetNull
	}
	return odRestrict
}

// foreignKeyRules liest je Spalte und Ziel, was die Datenbank beim Löschen tut.
func (d *DB) foreignKeyRules(ctx context.Context) (map[foreignKeyRef]onDelete, error) {
	var found []foreignKeyInfo
	// Wiederholbar: YugabyteDB bricht unter fremder DDL auch Katalogabfragen ab.
	err := retryConflicts(ctx, func() (err error) {
		found, err = d.dial.foreignKeys(ctx, d.q())
		return err
	})
	rules := map[foreignKeyRef]onDelete{}
	for _, fk := range found {
		// Von zwei Schlüsseln auf derselben Spalte zählt der, der selbst handelt.
		if rule, ok := rules[fk.foreignKeyRef]; !ok || rule == odRestrict {
			rules[fk.foreignKeyRef] = ruleFromSQL(fk.onDelete)
		}
	}
	return rules, err
}

// keptForeignKeys nennt für einen Umbau die Spalten, deren Alt-Tabelle schon
// einen Fremdschlüssel hatte: Die übrigen können verwaiste Verweise enthalten.
// Ohne Alt-Tabelle ist die Antwort nil (alle).
func (d *DB) keptForeignKeys(ctx context.Context, q queryer, old string) (func(column string) bool, error) {
	kind, err := d.dial.tableKind(q, old)
	if err != nil || kind == 0 {
		return nil, err
	}
	found, err := d.dial.foreignKeys(ctx, q)
	kept := map[string]bool{}
	for _, fk := range found {
		if fk.table == old {
			kept[fk.column] = true
		}
	}
	return func(column string) bool { return kept[column] }, err
}

// loadForeignKeys merkt je Verweisfeld, was die Datenbank selbst durchsetzt.
func (d *DB) loadForeignKeys(ctx context.Context) error {
	rules, err := d.foreignKeyRules(ctx)
	if err != nil {
		return fmt.Errorf("orm: Fremdschlüssel lesen: %w", err)
	}
	for _, m := range d.reg.ordered {
		for _, f := range m.fields {
			if f.ref == nil {
				continue
			}
			rule, ok := rules[foreignKeyRef{m.table, f.column, f.ref.table}]
			// Partitionierte Ziele tragen keinen: ein noch gelesener fällt beim Umbau weg.
			f.hasFK, f.fkRule = ok && !d.partModel(f.ref), rule
		}
	}
	d.reg.markEngineRefs()
	return nil
}

// byEngine: Es gibt keinen Fremdschlüssel, oder er handelt beim Löschen anders als
// deklariert. Ein abweichendes RESTRICT handelt nie, sein Fehler bleibt.
func (f *field) byEngine() bool {
	return !f.hasFK || f.fkRule != f.refOn && f.fkRule != odRestrict
}

// markEngineRefs: bei welchen Modellen setzt ORM++ beim Löschen Regeln durch,
// direkt oder tiefer in der Kaskade?
func (r *registry) markEngineRefs() {
	for _, m := range r.ordered {
		m.engineRefs = false
	}
	for changed := true; changed; {
		changed = false
		for _, m := range r.ordered {
			for _, f := range m.fields {
				if f.ref != nil && !f.ref.engineRefs && (f.byEngine() || f.refOn == odCascade && m.engineRefs) {
					f.ref.engineRefs, changed = true, true
				}
			}
		}
	}
}

// enforcesRefs: Beim Löschen aus m setzt ORM++ Regeln selbst durch.
func (d *DB) enforcesRefs(m *model) bool {
	return m.engineRefs || d.geoEngine(m) && len(m.referencedBy) > 0
}

// refsTo liefert jedes Verweisfeld, das auf m zeigt, samt seinem Model.
func refsTo(m *model) iter.Seq2[*model, *field] {
	return func(yield func(*model, *field) bool) {
		// referencedBy führt ein Model je Verweisfeld einmal.
		for _, by := range slices.Compact(slices.Clone(m.referencedBy)) {
			for _, f := range by.fields {
				if f.ref == m && !yield(by, f) {
					return
				}
			}
		}
	}
}
