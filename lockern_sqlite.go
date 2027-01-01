package orm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// SQLite kann Regeln nicht per ALTER lösen: Die Tabelle wird nach dem Verfahren aus
// https://sqlite.org/lang_altertable.html neu gebaut.

var (
	sqliteToken = regexp.MustCompile(`'(?:[^']|'')*'|"(?:[^"]|"")*"|[(),]|[^\s'"(),]+`)
	sqliteEnum  = regexp.MustCompile(`(?s)^CHECK \("(?:[^"]|"")*" IN \(('(?:[^']|'')*'(?:, '(?:[^']|'')*')*)\)\)$`)
)

// sqliteClause ist ein "NOT NULL" oder "CHECK (…)" einer Spalte; from..to samt Leerraum davor.
type sqliteClause struct {
	column, text string
	from, to     int
}

func sqliteClauses(ddl string) []sqliteClause {
	spans := sqliteToken.FindAllStringIndex(ddl, -1)
	token := func(i int) string {
		if i >= len(spans) {
			return ""
		}
		return ddl[spans[i][0]:spans[i][1]]
	}
	var out []sqliteClause
	depth, column := 0, ""
	for i := 0; i < len(spans); i++ {
		tok, end := token(i), i
		switch {
		case tok == "(":
			depth++
		case tok == ")":
			depth--
		case depth != 1:
		case tok == "NOT" && token(i+1) == "NULL":
			end = i + 1
		case tok == "CHECK":
			end = closingToken(i+1, token)
		}
		// Ein Eintrag beginnt nach der ersten Klammer und nach jedem Komma mit seinem Namen.
		if depth == 1 && (tok == "(" || tok == ",") {
			column = unquoteColumn(token(i + 1))
		}
		if end > i && column != "" {
			out = append(out, sqliteClause{column, ddl[spans[i][0]:spans[end][1]], spans[i-1][1], spans[end][1]})
		}
		i = end
	}
	return out
}

// closingToken ist die Stelle der Klammer, die die bei open schließt.
func closingToken(open int, token func(int) string) int {
	depth := 0
	for i := open; token(i) != ""; i++ {
		switch token(i) {
		case "(":
			depth++
		case ")":
			if depth--; depth == 0 {
				return i
			}
		}
	}
	return open
}

// unquoteColumn: ORM++ setzt Spaltennamen in Anführungszeichen, alles andere ist keine Feldspalte.
func unquoteColumn(token string) string {
	if !strings.HasPrefix(token, `"`) {
		return ""
	}
	return strings.ReplaceAll(token[1:len(token)-1], `""`, `"`)
}

func sqliteRules(ddl string) map[string]columnRule {
	rules := map[string]columnRule{}
	for _, c := range sqliteClauses(ddl) {
		rule := rules[c.column]
		if c.text == "NOT NULL" {
			rule.notNull = true
		} else if m := sqliteEnum.FindStringSubmatch(c.text); m != nil {
			rule.enums = append(rule.enums, enumRule{c.text, sqlValues(m[1])})
		}
		rules[c.column] = rule
	}
	return rules
}

// relaxedDDL ist das CREATE TABLE unter dem Namen name, ohne die Regeln, die weichen.
func relaxedDDL(ddl, name string, changes []loosening) string {
	for _, c := range slices.Backward(sqliteClauses(ddl)) {
		i := slices.IndexFunc(changes, func(l loosening) bool { return l.column == c.column })
		if i < 0 {
			continue
		}
		switch l := changes[i]; {
		case c.text == "NOT NULL" && l.dropNotNull:
			ddl = ddl[:c.from] + ddl[c.to:]
		case slices.Contains(l.obsolete, c.text):
			check := ""
			if l.values != nil {
				check = " " + enumCheck(l.column, l.values)
			}
			ddl = ddl[:c.from] + check + ddl[c.to:]
		}
	}
	old := sqliteToken.FindAllStringIndex(ddl, 3)[2] // CREATE TABLE <name>
	return ddl[:old[0]] + quoteIdent(name) + ddl[old[1]:]
}

// sqliteTableSQL liefert das gespeicherte CREATE TABLE ("" = keine Tabelle).
func sqliteTableSQL(q queryer, table string) (ddl string, err error) {
	err = q.QueryRowContext(bgCtx(), `SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&ddl)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return ddl, err
}

func (sqliteDialect) columnRules(q queryer, table string) (map[string]columnRule, error) {
	ddl, err := sqliteTableSQL(q, table)
	return sqliteRules(ddl), err
}

func (s sqliteDialect) relax(ctx ctxType, d *DB, table string, want map[string]columnLeeway) error {
	return d.withoutForeignKeys(ctx, func(tx *sql.Tx) error {
		return d.rebuildRelaxed(ctx, dialq{q: tx, dial: s}, table, want)
	})
}

// withoutForeignKeys führt fn in einer Transaktion ohne Fremdschlüssel aus: Sonst griffe beim
// Ersetzen einer Tabelle ondelete. Umschalten lässt sich das nur außerhalb einer Transaktion.
func (d *DB) withoutForeignKeys(ctx context.Context, fn func(tx *sql.Tx) error) error {
	conn, err := d.sql.Conn(ctx)
	if err != nil {
		return err
	}
	defer restoreAndClose(context.WithoutCancel(ctx), conn)
	// legacy_alter_table: Das Umbenennen lässt Views und Trigger anderer Tabellen in Ruhe.
	for _, pragma := range []string{`PRAGMA foreign_keys=OFF`, `PRAGMA legacy_alter_table=ON`} {
		if _, err := conn.ExecContext(ctx, pragma); err != nil {
			return err
		}
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// restoreAndClose: Eine Verbindung mit verstellten Schaltern darf nicht zurück in den Pool.
func restoreAndClose(ctx context.Context, conn *sql.Conn) {
	for _, pragma := range []string{`PRAGMA foreign_keys=ON`, `PRAGMA legacy_alter_table=OFF`} {
		if _, err := conn.ExecContext(ctx, pragma); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}
	_ = conn.Close()
}

// rebuildRelaxed liest den Stand in der Transaktion neu: Eine andere Instanz kann schneller gewesen sein.
func (d *DB) rebuildRelaxed(ctx context.Context, q queryer, table string, want map[string]columnLeeway) error {
	ddl, err := sqliteTableSQL(q, table)
	if err != nil {
		return err
	}
	changes := loosenings(want, sqliteRules(ddl))
	if len(changes) == 0 {
		return nil
	}
	// DROP TABLE nimmt Indizes und Trigger mit.
	objects, err := queryStrings(ctx, q, `SELECT sql FROM sqlite_master
		WHERE tbl_name = ? AND type IN ('index', 'trigger') AND sql IS NOT NULL`, []any{table})
	if err != nil {
		return err
	}
	broken, err := brokenReferences(ctx, q)
	if err != nil {
		return err
	}
	if err := d.swapRelaxed(ctx, q, ddl, table, changes, objects); err != nil {
		return err
	}
	now, err := brokenReferences(ctx, q)
	if err == nil && now > broken {
		err = fmt.Errorf("orm: nach dem Neubau fehlen %d Verweisziele — nicht getauscht", now-broken)
	}
	return err
}

func (d *DB) swapRelaxed(ctx context.Context, q queryer, ddl, table string, changes []loosening, objects []string) error {
	built := asideName(table, asideNew)
	err := d.execEach(ctx, q, []string{
		fmt.Sprintf(`DROP TABLE IF EXISTS %q`, built),
		relaxedDDL(ddl, built, changes),
		fmt.Sprintf(`INSERT INTO %q SELECT * FROM %q`, built, table),
	})
	if err == nil && d.afterCopyBatch != nil {
		err = d.afterCopyBatch()
	}
	if err != nil {
		return err
	}
	return d.execEach(ctx, q, append([]string{
		fmt.Sprintf(`DROP TABLE %q`, table),
		fmt.Sprintf(`ALTER TABLE %q RENAME TO %q`, built, table),
	}, objects...))
}

func brokenReferences(ctx context.Context, q queryer) (n int, err error) {
	err = q.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_foreign_key_check`).Scan(&n)
	return n, err
}
