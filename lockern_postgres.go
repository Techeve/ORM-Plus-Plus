package orm

import (
	"database/sql"
	"fmt"
	"regexp"
	"strings"
)

// So gibt pg_get_constraintdef die CHECK-Regel eines enum zurück.
var (
	pgEnumDef  = regexp.MustCompile(`(?s)^CHECK \(\((?:"(?:[^"]|"")*"|\w+) = (?:ANY \(ARRAY\[(.*)\]\)|('(?:[^']|'')*'::text))\)\)$`)
	pgTextList = regexp.MustCompile(`(?s)^'(?:[^']|'')*'::text(?:, '(?:[^']|'')*'::text)*$`)
	sqlString  = regexp.MustCompile(`'(?:[^']|'')*'`)
)

// sqlValues liest die Zeichenketten aus einer Liste von SQL-Literalen.
func sqlValues(list string) []string {
	var out []string
	for _, lit := range sqlString.FindAllString(list, -1) {
		out = append(out, strings.ReplaceAll(lit[1:len(lit)-1], "''", "'"))
	}
	return out
}

func (pgDialect) columnRules(q queryer, table string) (map[string]columnRule, error) {
	type row struct {
		column, name, def string
		notNull           bool
	}
	found, err := readCatalog(bgCtx(), q, func(rows *sql.Rows) (r row, err error) {
		err = rows.Scan(&r.column, &r.notNull, &r.name, &r.def)
		return r, err
	}, `
		SELECT a.attname, a.attnotnull, COALESCE(c.conname, ''), COALESCE(pg_catalog.pg_get_constraintdef(c.oid), '')
		FROM pg_class t
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_constraint c ON c.conrelid = t.oid AND c.contype = 'c' AND c.conkey = ARRAY[a.attnum]
		WHERE t.relname = ? AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		ORDER BY a.attnum, c.conname`, table)
	rules := map[string]columnRule{}
	for _, r := range found {
		rule := rules[r.column]
		rule.notNull = r.notNull
		// Andere CHECK-Regeln stammen nicht von ORM++ und bleiben.
		if m := pgEnumDef.FindStringSubmatch(r.def); m != nil && (m[2] != "" || pgTextList.MatchString(m[1])) {
			rule.enums = append(rule.enums, enumRule{r.name, sqlValues(m[1] + m[2])})
		}
		rules[r.column] = rule
	}
	return rules, err
}

// loosenSQL: PostgreSQL lockert in einer Anweisung, also ganz oder gar nicht. YugabyteDB einzeln,
// die neue Regel vor dem Ablösen der alten: Jeder Zwischenstand lässt mindestens das Bisherige zu.
func (d *DB) loosenSQL(table string, changes []loosening) []string {
	var actions []string
	for _, c := range changes {
		if c.dropNotNull {
			actions = append(actions, "ALTER COLUMN "+quoteIdent(c.column)+" DROP NOT NULL")
		}
		if c.values != nil {
			actions = append(actions, "ADD "+enumCheck(c.column, c.values))
		}
		for _, name := range c.obsolete {
			actions = append(actions, "DROP CONSTRAINT IF EXISTS "+quoteIdent(name))
		}
	}
	head := "ALTER TABLE " + quoteIdent(table) + " "
	if d.transactionalDDL() && len(actions) > 0 {
		return []string{head + strings.Join(actions, ", ")}
	}
	for i := range actions {
		actions[i] = head + actions[i]
	}
	return actions
}

// relax ändert per ALTER TABLE; Partitionen erben die Änderung.
func (p pgDialect) relax(ctx ctxType, d *DB, table string, want map[string]columnLeeway) error {
	return d.onConn(ctx, func(q queryer) error {
		have, err := p.columnRules(q, table)
		if err != nil {
			return err
		}
		for _, stmt := range d.loosenSQL(table, loosenings(want, have)) {
			if err := d.execDDL(ctx, q, stmt); err != nil {
				return fmt.Errorf("%w (%s)", err, stmt)
			}
		}
		return nil
	})
}

// carryRules: Ein Neubau folgt der Deklaration, darf aber nichts verbieten, was die alte Tabelle zulässt.
func (d *DB) carryRules(q queryer, old, built string, run ddlRun) error {
	before, err := d.dial.columnRules(q, old)
	if err != nil {
		return err
	}
	after, err := d.dial.columnRules(q, built)
	if err != nil {
		return err
	}
	for _, stmt := range d.loosenSQL(built, loosenings(carriedLeeway(before), after)) {
		if err := run(stmt); err != nil {
			return err
		}
	}
	return nil
}
