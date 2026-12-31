package orm

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// Eine Regel über Suchfelder vergleicht normalisiert, der bisherige Stand exakt oder gar nicht.
// Werte, die dabei gleich würden, sucht Migrate, bevor es etwas ändert.

// maxListedDuplicates begrenzt die Schlüssel in der Fehlermeldung.
const maxListedDuplicates = 20

func (d *DB) checkLookupDuplicates(ctx context.Context, batch int) error {
	have, err := d.dial.indexes(d.q())
	if err != nil {
		return err
	}
	want, err := d.wantedIndexes()
	if err != nil {
		return err
	}
	for _, m := range d.lookupModels() {
		for _, rule := range m.uniqueRules() {
			if !overLookup(rule) || ruleEnforced(m, rule, want, have) {
				continue
			}
			if err := d.findDuplicates(ctx, m, rule, batch); err != nil {
				return err
			}
		}
	}
	return nil
}

// ruleEnforced: der Index über die Regel liegt schon, Dubletten kann es also nicht geben.
func ruleEnforced(m *model, rule []*field, want []indexSpec, have map[string]indexState) bool {
	cols := make([]string, len(rule))
	for i, f := range rule {
		cols[i] = f.column
		if f.lookup {
			cols[i] = f.lookupColumn()
		}
	}
	slices.Sort(cols)
	return slices.ContainsFunc(want, func(s indexSpec) bool {
		if !s.unique || s.table != m.table {
			return false
		}
		own := slices.DeleteFunc(slices.Clone(s.cols), func(c string) bool { return c == "tenant_id" || c == "geo" })
		slices.Sort(own)
		s = s.besides(have)
		return slices.Equal(own, cols) && have[s.name].enforces(s)
	})
}

// duplicateScan sucht Zeilen, die nach der Umstellung unter einer Regel gleich wären.
type duplicateScan struct {
	m      *model
	fields []*field // die vorhandenen Felder der Regel
	byGeo  bool     // der Index gilt je Region
	seen   map[string]string
	found  []string
}

func (d *DB) findDuplicates(ctx context.Context, m *model, rule []*field, batch int) error {
	existing, err := d.dial.tableColumns(d.q(), m.table)
	if err != nil || len(existing) == 0 {
		return err
	}
	scan := duplicateScan{m: m, seen: map[string]string{}}
	for _, f := range rule {
		switch {
		case slices.Contains(existing, f.column):
			scan.fields = append(scan.fields, f)
		case f.lookup || f.nullable:
			return nil // eine neue, noch leere Spalte: nichts davon kollidiert
		}
	}
	if scan.byGeo, err = d.physicallyPartitioned(m); err != nil {
		return err
	}
	if err := d.scanDuplicates(ctx, &scan, batch); err != nil || len(scan.found) == 0 {
		return err
	}
	return fmt.Errorf("%w: Tabelle %s, gleiche Werte nach dem Normalisieren in den Schlüsseln %s; "+
		"vor dem Start bereinigen, geändert ist nichts", ruleError(m, rule), m.table, strings.Join(scan.found, ", "))
}

func (d *DB) scanDuplicates(ctx context.Context, scan *duplicateScan, batch int) error {
	m := scan.m
	cols := m.keyColumns()
	for _, f := range scan.fields {
		cols = append(cols, f.column)
	}
	var after *rowKey
	for len(scan.found) < maxListedDuplicates {
		where, args := m.pageWhere("", nil, after)
		query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(cols...), m.table) + where + m.pageTail(batch)
		rows, err := queryRaw(ctx, d.q(), query, args, len(cols))
		if err != nil || len(rows) == 0 {
			return err
		}
		for _, raws := range rows {
			key, values := m.splitKey(raws)
			scan.add(d, key, values)
			after = &key
		}
	}
	return nil
}

func (s *duplicateScan) add(d *DB, key rowKey, values []any) {
	group, ok := s.group(d, key, values)
	if !ok {
		return
	}
	first, twice := s.seen[group]
	if !twice {
		s.seen[group] = key.pkText()
		return
	}
	s.found = append(s.found, first+" und "+key.pkText())
}

// group fasst zusammen, was der Index an einer Zeile vergleicht; ok ist false,
// wenn sie nie kollidiert oder ihr Wert nicht lesbar ist.
func (s *duplicateScan) group(d *DB, key rowKey, values []any) (string, bool) {
	cell, err := s.m.cellAt(key)
	if err != nil {
		return "", false
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%q;", cell.tenant)
	if s.byGeo {
		fmt.Fprintf(&b, "%q;", fmt.Sprint(key.geo))
	}
	for i, f := range s.fields {
		if values[i] == nil {
			return "", false
		}
		value := fmt.Sprint(values[i])
		if f.lookup {
			plain, _, err := d.openStored(f, cell, values[i])
			if value = normalizeLookup(string(plain)); err != nil || value == "" {
				return "", false
			}
		}
		fmt.Fprintf(&b, "%q;", value)
	}
	return b.String(), true
}
