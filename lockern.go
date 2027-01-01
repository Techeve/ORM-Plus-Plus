package orm

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Vorhandene Spalten werden nur gelockert: Ältere Instanzen und Zeilen brauchen, was bisher galt.

// columnRule ist, was eine vorhandene Spalte verbietet.
type columnRule struct {
	notNull bool
	enums   []enumRule // mehrere nur nach einem abgebrochenen Lockern
}

type enumRule struct {
	name   string // Constraint-Name, auf SQLite die Klausel selbst
	values []string
}

// columnLeeway ist, was eine Spalte mindestens zulassen soll; values nil heißt jeden Wert.
type columnLeeway struct {
	null   bool
	values []string
}

// loosening ist die Änderung an einer Spalte.
type loosening struct {
	column      string
	dropNotNull bool
	obsolete    []string // Regeln, die weichen
	values      []string // Wertemenge der neuen Regel, nil = keine
}

func declaredLeeway(m *model) map[string]columnLeeway {
	out := map[string]columnLeeway{}
	for _, f := range m.fields {
		if !f.pk {
			out[f.column] = columnLeeway{null: f.nullable, values: f.enum}
		}
	}
	return out
}

// carriedLeeway ist, was eine vorhandene Tabelle zulässt.
func carriedLeeway(rules map[string]columnRule) map[string]columnLeeway {
	out := map[string]columnLeeway{}
	for column, rule := range rules {
		var values []string
		for _, e := range rule.enums {
			values = append(values, e.values...)
		}
		out[column] = columnLeeway{null: !rule.notNull, values: values}
	}
	return out
}

func loosenings(want map[string]columnLeeway, have map[string]columnRule) []loosening {
	var out []loosening
	for _, column := range slices.Sorted(maps.Keys(want)) {
		name := column
		if _, ok := have[name]; !ok {
			name = clipName(column, pgMaxName)
		}
		rule, ok := have[name]
		if !ok {
			continue
		}
		l := loosening{column: name, dropNotNull: want[column].null && rule.notNull}
		l.obsolete, l.values = widenEnum(want[column].values, rule.enums)
		if l.dropNotNull || len(l.obsolete) > 0 {
			out = append(out, l)
		}
	}
	return out
}

// widenEnum nennt die Regeln, die weichen, und die Wertemenge, die an ihre Stelle tritt.
func widenEnum(want []string, have []enumRule) (obsolete, values []string) {
	if len(have) == 0 {
		return nil, nil // nie verschärfen
	}
	var union []string
	for _, e := range have {
		obsolete = append(obsolete, e.name)
		union = append(union, e.values...)
	}
	if want == nil {
		return obsolete, nil
	}
	union = append(union, want...)
	slices.Sort(union)
	union = slices.Compact(union)
	covers := func(e enumRule) bool {
		return !slices.ContainsFunc(union, func(v string) bool { return !slices.Contains(e.values, v) })
	}
	if keep := slices.IndexFunc(have, covers); keep >= 0 {
		return slices.Delete(obsolete, keep, keep+1), nil
	}
	return obsolete, union
}

// enumCheck ist die CHECK-Regel zu einer Wertemenge.
func enumCheck(column string, values []string) string {
	quoted := make([]string, len(values))
	for i, v := range values {
		quoted[i] = sqlLit(v)
	}
	return fmt.Sprintf("CHECK (%q IN (%s))", column, strings.Join(quoted, ", "))
}

// relaxColumns lockert vorhandene Spalten auf das, was die Deklaration zulässt.
// Eine ältere Instanz ändert nichts.
func (d *DB) relaxColumns(ctx context.Context) error {
	if older, err := d.olderInstance(ctx); err != nil || older {
		return err
	}
	due, err := d.tooStrict()
	if err != nil || len(due) == 0 {
		return err
	}
	// Dieselbe Lease wie der Partitionsumbau: Beide ändern Tabellen.
	ok, err := d.awaitLease(ctx, geoLease, geoLeaseTTL, func() (bool, error) {
		due, err := d.tooStrict()
		return len(due) == 0, err
	})
	if err != nil || !ok {
		return err
	}
	ctx, release := d.holdLease(ctx, geoLease, geoLeaseTTL)
	defer release()
	// Während des Wartens kann eine neuere Ausgabe migriert haben.
	if older, err := d.olderInstance(ctx); err != nil || older {
		return err
	}
	for _, m := range due {
		if err := d.dial.relax(ctx, d, m.table, declaredLeeway(m)); err != nil {
			return fmt.Errorf("orm: %s lockern: %w", m.table, err)
		}
	}
	return nil
}

// tooStrict sind die Modelle, deren Tabelle weniger zulässt als deklariert.
func (d *DB) tooStrict() ([]*model, error) {
	var out []*model
	for _, m := range d.reg.ordered {
		if m.kind != kindCRUD {
			continue // Read-Models tragen weder NOT NULL noch CHECK
		}
		rules, err := d.dial.columnRules(d.q(), m.table)
		if err != nil {
			return nil, fmt.Errorf("orm: Regeln von %s lesen: %w", m.table, err)
		}
		if len(loosenings(declaredLeeway(m), rules)) > 0 {
			out = append(out, m)
		}
	}
	return out, nil
}
