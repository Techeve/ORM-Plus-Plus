package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// Eindeutigkeit, die die Engine selbst prüft: wo der Index der Datenbank nur je
// Region gilt, und solange Suchwerte in zwei Formaten vorliegen.

// uniqueRules sind die Eindeutigkeitsregeln eines Models, je als Feldliste.
// Mehrfach deklarierte zählen einmal.
func (m *model) uniqueRules() [][]*field {
	var rules [][]*field
	known := func(rule []*field) bool {
		return slices.ContainsFunc(rules, func(have []*field) bool {
			return len(have) == len(rule) && !slices.ContainsFunc(rule, func(f *field) bool { return !slices.Contains(have, f) })
		})
	}
	for _, f := range m.fields {
		if f.unique {
			rules = append(rules, []*field{f})
		}
	}
	for _, names := range m.opts.uniques {
		rule := make([]*field, len(names))
		for i, n := range names {
			rule[i] = m.fieldByName(n)
		}
		if !known(rule) {
			rules = append(rules, rule)
		}
	}
	return rules
}

func overLookup(rule []*field) bool {
	return slices.ContainsFunc(rule, func(f *field) bool { return f.lookup })
}

func ruleError(m *model, rule []*field) error {
	names := make([]string, len(rule))
	for i, f := range rule {
		names[i] = f.name
	}
	return fmt.Errorf("%w: %s(%s)", ErrUniqueConflict, m.name, strings.Join(names, ", "))
}

// checkUniques prüft Unique-Constraints engine-seitig: im Heimat-Kontext in
// der Heimatregion, sonst über alle Regionen.
// Nötig auf Geo-Modellen: der physische Unique-Index partitionierter
// Tabellen enthält den Partitionsschlüssel und gilt damit nur pro Geo.
// Läuft topologie-, nicht backend-abhängig. Auf SQLite lehnt der gemeinsame
// Index Dubletten zusätzlich über alle Regionen ab.
// Während der Umstellung der Suchwerte gilt dasselbe für Regeln über Suchfelder:
// Der Index vergleicht alte nicht mit neuen.
func (r *repo[T]) checkUniques(ctx context.Context, e *T, tenant ID) error {
	return r.checkValueUniques(ctx, reflect.ValueOf(e).Elem(), tenant)
}

// checkValueUniques ist checkUniques für einen Wert, dessen Typ nur das Model kennt.
func (r *repo[T]) checkValueUniques(ctx context.Context, rv reflect.Value, tenant ID) error {
	d := r.h.db()
	regions, both := d.geoEngine(r.m), d.searchesBoth(r.m)
	if !regions && !both {
		return nil
	}
	self := rv.FieldByIndex(r.m.pk.index).Interface().(ID).String()
	cell := r.m.cell(tenant, self)

check:
	for _, rule := range r.m.uniqueRules() {
		if !regions && !overLookup(rule) {
			continue
		}
		values := make([][]any, len(rule))
		for i, f := range rule {
			var err error
			if values[i], err = d.fieldValues(r.m, cell, f, rv.FieldByIndex(f.index)); err != nil {
				return err
			}
			if len(values[i]) == 0 {
				continue check // NULL kollidiert per SQL-Semantik nie
			}
		}
		if both && r.batch != nil && !r.batch.add(rule, values) {
			return ruleError(r.m, rule)
		}
		if err := d.ruleTaken(ctx, r.h, r.m, rule, values, tenant, self); err != nil {
			return err
		}
	}
	return nil
}

// fieldValues sind die Werte, unter denen der Feldwert v gespeichert sein kann.
func (d *DB) fieldValues(m *model, cell cellRef, f *field, v reflect.Value) ([]any, error) {
	if f.lookup {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return nil, nil
			}
			v = v.Elem()
		}
		return d.searchValues(m, cell, f, v.String())
	}
	stored, err := encodeField(d, f, cell, v)
	if err != nil || stored == nil {
		return nil, err
	}
	return []any{stored}, nil
}

// ruleTaken meldet ErrUniqueConflict, wenn eine andere Zeile als self die Werte
// trägt. Trägt self sie auch schon, ist die Dublette nicht neu: Die übrigen
// Felder der Zeile bleiben änderbar.
func (d *DB) ruleTaken(ctx context.Context, h Handle, m *model, rule []*field, values [][]any, tenant ID, self string) error {
	taken, err := d.holdsRule(ctx, h, m, rule, values, tenant, "<>", self)
	if err != nil || !taken {
		return err
	}
	if already, err := d.holdsRule(ctx, h, m, rule, values, tenant, "=", self); err != nil || already {
		return err
	}
	return ruleError(m, rule)
}

// holdsRule: Es gibt eine Zeile mit diesen Werten, deren Primärschlüssel cmp self ist.
func (d *DB) holdsRule(ctx context.Context, h Handle, m *model, rule []*field, values [][]any, tenant ID, cmp, self string) (bool, error) {
	var conds []string
	var args []any
	for i, f := range rule {
		// Suchfelder vergleichen über die Index-Spalte — der Ciphertext ist nie gleich.
		col := f.column
		if f.lookup {
			col = f.lookupColumn()
		}
		conds = append(conds, matchSQL(col, "=", values[i]))
		args = append(args, values[i]...)
	}
	if m.tenanted() {
		conds = append(conds, `"tenant_id" = ?`)
		args = append(args, tenant.String())
	}
	conds = append(conds, fmt.Sprintf("%q %s ?", m.pk.column, cmp))
	args = append(args, self)

	query, args := d.scopeToHome(ctx, m, fmt.Sprintf(
		"SELECT 1 FROM %q WHERE %s", m.table, strings.Join(conds, " AND ")), args)
	var one int
	err := readQ(h).QueryRowContext(ctx, query, args...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// batchValues erkennt gleiche Werte in Zeilen, die erst gemeinsam geschrieben werden.
type batchValues map[string]bool

// add meldet false, wenn die Werte schon vorkamen. Der erste Wert je Feld ist
// immer derselbe, auch wenn die Instanz inzwischen das Format wechselt.
func (b batchValues) add(rule []*field, values [][]any) bool {
	var key strings.Builder
	for i, f := range rule {
		fmt.Fprintf(&key, "%s=%v;", f.name, values[i][0])
	}
	if b[key.String()] {
		return false
	}
	b[key.String()] = true
	return true
}

// lookupRules sind die Regeln über Suchfelder, deren Felder alle zugewiesen werden.
func (m *model) lookupRules(assigned []*field) [][]*field {
	return slices.DeleteFunc(m.uniqueRules(), func(rule []*field) bool {
		return !overLookup(rule) || slices.ContainsFunc(rule, func(f *field) bool { return !slices.Contains(assigned, f) })
	})
}

// checkSetUniques prüft eine Massenänderung während der Umstellung: Sie darf
// einen Wert weder an zwei Zeilen geben noch an eine neben der, die ihn hat.
func (q *queryBuilder[T]) checkSetUniques(rules [][]*field, fields []*field, sets []Assignment, parts []setPart,
	where string, args []any) error {
	d, m := q.r.h.db(), q.r.m
	hits, err := queryStrings(q.ctx, q.r.h.q(), fmt.Sprintf("SELECT %q FROM %q", m.pk.column, m.table)+where+" LIMIT 2", args)
	if err != nil || len(hits) == 0 {
		return err
	}
	tenant, _ := tenantFrom(q.ctx)
	cell := m.cell(tenant, hits[0])

check:
	for _, rule := range rules {
		values := make([][]any, len(rule))
		for i, f := range rule {
			at := slices.Index(fields, f)
			if values[i], err = q.assignedValues(f, cell, sets[at].value, parts[at]); err != nil {
				return err
			}
			if len(values[i]) == 0 {
				continue check
			}
		}
		if len(hits) > 1 {
			return ruleError(m, rule)
		}
		if err := d.ruleTaken(q.ctx, q.r.h, m, rule, values, tenant, hits[0]); err != nil {
			return err
		}
	}
	return nil
}

// assignedValues sind die Vergleichswerte einer Zuweisung.
func (q *queryBuilder[T]) assignedValues(f *field, cell cellRef, value any, part setPart) ([]any, error) {
	if f.lookup {
		v, err := q.assignedValue(f, value)
		if err != nil || !v.IsValid() {
			return nil, err
		}
		return q.r.h.db().fieldValues(q.r.m, cell, f, v)
	}
	if part.values[0] == nil {
		return nil, nil
	}
	return part.values[:1], nil
}
