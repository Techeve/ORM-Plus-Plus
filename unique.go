package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"
)

// Eindeutigkeit, die die Engine selbst prüft: wo der Index der Datenbank nur je
// Region gilt, solange Suchwerte in zwei Formaten vorliegen und bei Suchwerten aus
// ungültigen Bytes.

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
// kept ist gesetzt, wenn die Zeile schon bestehen kann.
func (r *repo[T]) checkUniques(ctx context.Context, e *T, tenant ID, kept *rewrite) error {
	return r.checkValueUniques(ctx, reflect.ValueOf(e).Elem(), tenant, kept)
}

// checkValueUniques ist checkUniques für einen Wert, dessen Typ nur das Model kennt.
func (r *repo[T]) checkValueUniques(ctx context.Context, rv reflect.Value, tenant ID, kept *rewrite) error {
	d := r.h.db()
	if !d.geoEngine(r.m) && !d.searchesBoth(r.m) && !brokenLookup(rv, r.m.lookups) {
		return nil
	}
	self := rv.FieldByIndex(r.m.pk.index).Interface().(ID).String()
	checks, err := r.uniqueChecks(ctx, rv, tenant, self, kept)
	if err != nil {
		return err
	}
	// Viele Zeilen auf einmal sperren nicht: die Sperren der Datenbank sind begrenzt.
	if r.batch == nil && d.locksUniques(ctx, r.m) {
		if err := d.lockUniques(ctx, r.h, r.m, tenant, checks); err != nil {
			return err
		}
	}
	for _, c := range checks {
		if d.searchesBoth(r.m) && r.batch != nil && !r.batch.add(c.rule, c.values) {
			return ruleError(r.m, c.rule)
		}
		if err := d.ruleTaken(ctx, r.h, r.m, c.rule, c.values, tenant, self); err != nil {
			return err
		}
	}
	return nil
}

// rewrite beschreibt das Schreiben auf eine Zeile, die schon bestehen kann: blank sind die Felder
// eines Upserts, die nur eine neue Zeile mit ihrer Vorgabe bekommt.
type rewrite struct{ blank []*field }

// keeps: eine vorhandene Zeile behält ihren Wert.
func (w *rewrite) keeps(m *model, f *field) bool {
	return w != nil && !f.pk && (!slices.Contains(m.updateFields, f) || f.autoCreate && slices.Contains(w.blank, f))
}

// blanks: eine vorhandene Zeile bekommt den leeren Wert statt der Vorgabe.
func (w *rewrite) blanks(f *field) bool { return w != nil && slices.Contains(w.blank, f) }

// uniqueCheck ist eine Regel mit den Werten, die die Zeile nach dem Schreiben hat.
type uniqueCheck struct {
	rule   []*field
	values [][]any
	plain  []string // je Feld der Wert unabhängig vom Format des Suchindex, für die Sperre
}

func (r *repo[T]) uniqueChecks(ctx context.Context, rv reflect.Value, tenant ID, self string, kept *rewrite) ([]uniqueCheck, error) {
	d := r.h.db()
	_, home := d.homeGeo(ctx, r.m)
	var checks []uniqueCheck
	for _, rule := range r.m.uniqueRules() {
		both := d.searchesBoth(r.m) && overLookup(rule) || brokenLookup(rv, rule)
		if !d.geoEngine(r.m) && !both {
			continue
		}
		var stored map[*field]any
		if slices.ContainsFunc(rule, func(f *field) bool { return kept.keeps(r.m, f) || kept.blanks(f) }) {
			if home && !both {
				continue // der Index der Heimatregion prüft, was wirklich geschrieben wird
			}
			var err error
			if stored, err = d.storedRow(ctx, r.h, r.m, rule, tenant, self); err != nil {
				return nil, err
			}
		}
		check, ok, err := r.uniqueCheck(rv, rule, r.m.cell(tenant, self), kept, stored)
		if err != nil {
			return nil, err
		}
		if ok {
			checks = append(checks, check)
		}
	}
	return checks, nil
}

// uniqueCheck: ok ist false, wenn ein Wert NULL ist — er kollidiert nie. stored ist nil, wenn die
// Zeile neu ist.
func (r *repo[T]) uniqueCheck(rv reflect.Value, rule []*field, cell cellRef, kept *rewrite,
	stored map[*field]any) (uniqueCheck, bool, error) {
	d := r.h.db()
	c := uniqueCheck{rule: rule, values: make([][]any, len(rule)), plain: make([]string, len(rule))}
	for i, f := range rule {
		var err error
		switch {
		case stored != nil && kept.keeps(r.m, f):
			c.values[i], c.plain[i], err = d.storedValues(r.m, cell, f, stored[f])
		case stored != nil && kept.blanks(f):
			c.values[i], c.plain[i], err = d.newValues(r.m, cell, f, reflect.Zero(f.goType))
		default:
			c.values[i], c.plain[i], err = d.newValues(r.m, cell, f, rv.FieldByIndex(f.index))
		}
		if err != nil || len(c.values[i]) == 0 {
			return c, false, err
		}
	}
	return c, true, nil
}

// newValues sind die Vergleichswerte eines Feldwerts samt seiner Form für die Sperre.
func (d *DB) newValues(m *model, cell cellRef, f *field, v reflect.Value) ([]any, string, error) {
	values, err := d.fieldValues(m, cell, f, v)
	if err != nil || len(values) == 0 {
		return nil, "", err
	}
	if !f.lookup {
		return values, lockText(values[0]), nil
	}
	return values, lookupNorm(v), nil
}

// storedValues sind die Vergleichswerte eines gespeicherten Felds.
func (d *DB) storedValues(m *model, cell cellRef, f *field, raw any) ([]any, string, error) {
	switch {
	case raw == nil:
		return nil, "", nil
	case !f.lookup:
		return []any{raw}, lockText(raw), nil
	}
	blob, _ := rawBytes(raw)
	plain, err := decryptValue(d.opts.keys, blob, cell, f.column)
	if err != nil {
		return nil, "", fmt.Errorf("orm: %s.%s: %w", m.name, f.name, err)
	}
	values, err := d.searchValues(m, cell, f, string(plain))
	return values, normalizeLookup(string(plain)), err
}

func lockText(v any) string {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return fmt.Sprint(v)
}

// storedRow liest die Felder der Zeile self, nil wenn es sie nicht gibt.
func (d *DB) storedRow(ctx context.Context, h Handle, m *model, fields []*field, tenant ID, self string) (map[*field]any, error) {
	cols := make([]string, len(fields))
	for i, f := range fields {
		cols[i] = f.column
	}
	query := fmt.Sprintf("SELECT %s FROM %q WHERE %q = ?", quoteAll(cols...), m.table, m.pk.column)
	args := []any{self}
	if m.tenanted() {
		query += ` AND "tenant_id" = ?`
		args = append(args, tenant.String())
	}
	query, args = d.scopeToHome(ctx, m, query, args)
	rows, err := queryRaw(ctx, h.q(), query, args, len(cols))
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	stored := map[*field]any{}
	for i, f := range fields {
		stored[f] = rows[0][i]
	}
	return stored, nil
}

// locksUniques: wo die Engine über Regionen oder Formate hinweg prüft, hält eine Sperre Prüfen und
// Schreiben zusammen. Ohne Advisory-Sperren bleibt es beim Wettlauf.
func (d *DB) locksUniques(ctx context.Context, m *model) bool {
	if !d.dial.serializesAppends() || len(m.uniqueRules()) == 0 {
		return false
	}
	_, home := d.homeGeo(ctx, m)
	return d.geoEngine(m) && !home || d.searchesBoth(m)
}

// lockUniques sperrt die Werte bis zum Ende der Transaktion, in fester Reihenfolge.
func (d *DB) lockUniques(ctx context.Context, h Handle, m *model, tenant ID, checks []uniqueCheck) error {
	keys := make([]string, len(checks))
	for i, c := range checks {
		var key strings.Builder
		key.WriteString(tenant.String())
		for j, f := range c.rule {
			fmt.Fprintf(&key, "|%s=%q", f.name, c.plain[j])
		}
		keys[i] = key.String()
	}
	slices.Sort(keys)
	for _, key := range keys {
		if err := d.dial.lockGeoSeq(ctx, h.q(), "unique:"+m.table, key); err != nil {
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

// brokenLookup: Ein Suchwert aus ungültigen Bytes kann im Bestand in der früheren Form
// liegen (lookupForms), die der Index nicht mit der neuen vergleicht.
func brokenLookup(rv reflect.Value, fields []*field) bool {
	return slices.ContainsFunc(fields, func(f *field) bool {
		return f.lookup && !utf8.ValidString(lookupNorm(rv.FieldByIndex(f.index)))
	})
}

// brokenAssignment ist brokenLookup für die Zuweisungen von UpdateSet.
func brokenAssignment(fields []*field, sets []Assignment) bool {
	for i, f := range fields {
		if f.lookup && !utf8.ValidString(lookupNorm(reflect.ValueOf(sets[i].value))) {
			return true
		}
	}
	return false
}

// lookupRules sind die Regeln über Suchfelder, von denen ein Feld zugewiesen wird.
func (m *model) lookupRules(assigned []*field) [][]*field {
	return slices.DeleteFunc(m.uniqueRules(), func(rule []*field) bool {
		return !overLookup(rule) || !slices.ContainsFunc(rule, func(f *field) bool { return slices.Contains(assigned, f) })
	})
}

// setChange ist eine Massenänderung, deren Regeln vor dem Schreiben geprüft werden.
type setChange struct {
	fields []*field
	sets   []Assignment
	parts  []setPart
	where  string
	args   []any
}

// checkSetUniques prüft eine Massenänderung, wo der Index das nicht kann: Sie darf
// einen Wert weder an zwei Zeilen geben noch an eine neben der, die ihn hat.
func (q *queryBuilder[T]) checkSetUniques(rules [][]*field, c setChange) error {
	for _, rule := range rules {
		check := q.checkAssignedRule
		if slices.ContainsFunc(rule, func(f *field) bool { return !slices.Contains(c.fields, f) }) {
			check = q.checkPartialRule
		}
		if err := check(rule, c); err != nil {
			return err
		}
	}
	return nil
}

// checkAssignedRule: alle Felder der Regel sind zugewiesen, jeder Treffer bekäme dieselben Werte.
func (q *queryBuilder[T]) checkAssignedRule(rule []*field, c setChange) error {
	d, m := q.r.h.db(), q.r.m
	hits, err := queryStrings(q.ctx, q.r.h.q(), fmt.Sprintf("SELECT %q FROM %q", m.pk.column, m.table)+c.where+" LIMIT 2", c.args)
	if err != nil || len(hits) == 0 {
		return err
	}
	tenant, _ := tenantFrom(q.ctx)
	check, ok, err := q.setCheck(rule, c, m.cell(tenant, hits[0]), nil)
	if err != nil || !ok {
		return err
	}
	if len(hits) > 1 {
		return ruleError(m, rule)
	}
	if d.locksUniques(q.ctx, m) {
		if err := d.lockUniques(q.ctx, q.r.h, m, tenant, []uniqueCheck{check}); err != nil {
			return err
		}
	}
	return d.ruleTaken(q.ctx, q.r.h, m, rule, check.values, tenant, hits[0])
}

// checkPartialRule liest je Treffer die Felder der Regel, die nicht zugewiesen werden.
func (q *queryBuilder[T]) checkPartialRule(rule []*field, c setChange) error {
	d, m := q.r.h.db(), q.r.m
	cols := []string{m.pk.column}
	var missing []*field
	for _, f := range rule {
		if !slices.Contains(c.fields, f) {
			missing = append(missing, f)
			cols = append(cols, f.column)
		}
	}
	query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(cols...), m.table) + c.where + d.dial.forUpdate()
	rows, err := queryRaw(q.ctx, q.r.h.q(), query, c.args, len(cols))
	if err != nil {
		return err
	}
	tenant, _ := tenantFrom(q.ctx)
	seen := batchValues{}
	for _, row := range rows {
		self := lockText(row[0])
		stored := map[*field]any{}
		for i, f := range missing {
			stored[f] = row[i+1]
		}
		check, ok, err := q.setCheck(rule, c, m.cell(tenant, self), stored)
		switch {
		case err != nil:
			return err
		case !ok:
			continue
		case !seen.add(rule, check.values):
			return ruleError(m, rule)
		}
		if err := d.ruleTaken(q.ctx, q.r.h, m, rule, check.values, tenant, self); err != nil {
			return err
		}
	}
	return nil
}

// setCheck sind die Werte, die eine Zeile nach der Zuweisung unter der Regel trägt.
func (q *queryBuilder[T]) setCheck(rule []*field, c setChange, cell cellRef, stored map[*field]any) (uniqueCheck, bool, error) {
	d, m := q.r.h.db(), q.r.m
	check := uniqueCheck{rule: rule, values: make([][]any, len(rule)), plain: make([]string, len(rule))}
	for i, f := range rule {
		var err error
		if at := slices.Index(c.fields, f); at >= 0 {
			check.values[i], check.plain[i], err = q.assignedValues(f, cell, c.sets[at].value, c.parts[at])
		} else {
			check.values[i], check.plain[i], err = d.storedValues(m, cell, f, stored[f])
		}
		if err != nil || len(check.values[i]) == 0 {
			return check, false, err
		}
	}
	return check, true, nil
}

// assignedValues sind die Vergleichswerte einer Zuweisung.
func (q *queryBuilder[T]) assignedValues(f *field, cell cellRef, value any, part setPart) ([]any, string, error) {
	if f.lookup {
		v, err := q.assignedValue(f, value)
		if err != nil || !v.IsValid() {
			return nil, "", err
		}
		return q.r.h.db().newValues(q.r.m, cell, f, v)
	}
	if part.values[0] == nil {
		return nil, "", nil
	}
	return part.values[:1], lockText(part.values[0]), nil
}
