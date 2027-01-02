package orm

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode"
)

// lockerFall ist eine Tabelle mit einer Spalte, die gelockert werden soll.
type lockerFall struct {
	spalte, erster, zweiter, neu, vorgabe     string
	pflicht, wirdNull, mitEnum, nachtraeglich bool
}

func (f lockerFall) werte() []string {
	if !f.mitEnum {
		return nil
	}
	return []string{f.erster, f.zweiter}
}

// gueltig: Spaltennamen entstehen aus Go-Bezeichnern, Werte stammen aus Tags.
func (f lockerFall) gueltig() bool {
	for _, s := range []string{f.erster, f.zweiter, f.neu, f.vorgabe} {
		if !utf8Gueltig(s) || strings.ContainsRune(s, 0) {
			return false
		}
	}
	zeichen := func(r rune) bool { return r != '_' && !unicode.IsLetter(r) && !unicode.IsDigit(r) }
	return f.spalte != "" && utf8Gueltig(f.spalte) && strings.IndexFunc(f.spalte, zeichen) < 0 &&
		f.spalte == strings.ToLower(f.spalte) && !unicode.IsDigit([]rune(f.spalte)[0]) &&
		!slices.Contains([]string{"id", "nachbar", "geo", "tenant_id"}, f.spalte)
}

func textFeld(column string, pflicht bool, enum []string) *field {
	t := reflect.TypeFor[string]()
	if !pflicht {
		t = reflect.PointerTo(t)
	}
	return &field{column: column, goType: t, nullable: !pflicht, enum: enum, dk: dString}
}

// tabelle liefert die DDL, wie Migrate sie schreibt: die Spalte gleich im CREATE
// oder später ergänzt, daneben eine Spalte, die so bleibt.
func (f lockerFall) tabelle() []string {
	d := &DB{dial: sqliteDialect{}, reg: newRegistry()}
	id := &field{column: "id", goType: idType, pk: true, dk: dID}
	spalte := textFeld(f.spalte, f.pflicht, f.werte())
	spalte.hasDefault, spalte.defaultVal = f.vorgabe != "", f.vorgabe
	m := &model{table: "t", kind: kindCRUD, pk: id, fields: []*field{id, textFeld("nachbar", true, []string{"x", "y"})}}
	if !f.nachtraeglich {
		m.fields = append(m.fields, spalte)
		return createTableSQL(d, m)[:1]
	}
	return append(createTableSQL(d, m)[:1], `ALTER TABLE "t" ADD COLUMN `+columnDDL(d.dial, spalte, false))
}

func (f lockerFall) regel(spalte string, pflicht bool, werte []string) columnRule {
	rule := columnRule{notNull: pflicht}
	if werte != nil {
		rule.enums = []enumRule{{enumCheck(spalte, werte), werte}}
	}
	return rule
}

func gleicheRegeln(a, b map[string]columnRule) bool {
	leer := func(r columnRule) bool { return !r.notNull && len(r.enums) == 0 }
	for spalte := range b {
		if _, ok := a[spalte]; !ok && !leer(b[spalte]) {
			return false
		}
	}
	for spalte, r := range a {
		if !reflect.DeepEqual(r, b[spalte]) {
			return false
		}
	}
	return true
}

func fuehreAus(t *testing.T, db *sql.DB, stmts ...string) {
	t.Helper()
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%v\n%s", err, stmt)
		}
	}
}

// gespeicherteRegeln liest die Regeln aus dem Text, den SQLite zur Tabelle führt.
func gespeicherteRegeln(t *testing.T, db *sql.DB, table string) (string, map[string]columnRule) {
	t.Helper()
	ddl, err := sqliteTableSQL(dialq{q: db, dial: sqliteDialect{}}, table)
	mussOk(t, err)
	return ddl, sqliteRules(ddl)
}

// pruefeAnnahme: Die gelockerte Tabelle nimmt genau das Erlaubte an.
func (f lockerFall) pruefeAnnahme(t *testing.T, db *sql.DB, werte []string) {
	t.Helper()
	zeile := 0
	trage := func(wert, nachbar any) error {
		zeile++
		_, err := db.ExecContext(context.Background(), fmt.Sprintf(
			`INSERT INTO "t_neu" ("id", "nachbar", %s, tenant_id) VALUES (?, ?, ?, 'm')`, quoteIdent(f.spalte)),
			zeile, nachbar, wert)
		return err
	}
	for _, wert := range werte {
		if err := trage(wert, "x"); err != nil {
			t.Fatalf("%+v: %q abgelehnt: %v", f, wert, err)
		}
	}
	nullErlaubt := !f.pflicht || f.wirdNull
	if err := trage(nil, "x"); (err == nil) != nullErlaubt {
		t.Fatalf("%+v: NULL: %v, erlaubt %v", f, err, nullErlaubt)
	}
	fremd := strings.Join(werte, "") + "?"
	if err := trage(fremd, "x"); (err == nil) != !f.mitEnum {
		t.Fatalf("%+v: fremder Wert: %v", f, err)
	}
	if trage(werte[0], nil) == nil || trage(werte[0], "z") == nil {
		t.Fatalf("%+v: die Nachbarspalte wurde mitgelockert", f)
	}
}

func (f lockerFall) pruefe(t *testing.T, db *sql.DB) {
	t.Helper()
	defer fuehreAus(t, db, `DROP TABLE IF EXISTS "t"`, `DROP TABLE IF EXISTS "t_neu"`)
	fuehreAus(t, db, f.tabelle()...)
	ddl, rules := gespeicherteRegeln(t, db, "t")
	nachbar := f.regel("nachbar", true, []string{"x", "y"})
	want := map[string]columnRule{f.spalte: f.regel(f.spalte, f.pflicht, f.werte()), "nachbar": nachbar}
	if !gleicheRegeln(rules, want) {
		t.Fatalf("%+v: gelesen %+v, erwartet %+v\n%s", f, rules, want, ddl)
	}

	soll := map[string]columnLeeway{f.spalte: {null: f.wirdNull, values: []string{f.erster, f.neu}}}
	fuehreAus(t, db, relaxedDDL(ddl, "t_neu", loosenings(soll, rules)))
	neuDDL, neu := gespeicherteRegeln(t, db, "t_neu")
	alle := []string{f.erster, f.zweiter, f.neu}
	slices.Sort(alle)
	alle = slices.Compact(alle)
	if neu[f.spalte].notNull != (f.pflicht && !f.wirdNull) || !reflect.DeepEqual(neu["nachbar"], nachbar) {
		t.Fatalf("%+v: gelockert %+v\n%s", f, neu, neuDDL)
	}
	if len(loosenings(soll, neu)) != 0 {
		t.Fatalf("%+v: ein zweites Lockern ändert wieder etwas\n%s", f, neuDDL)
	}
	f.pruefeAnnahme(t, db, alle)
}

// Werte aus den Tags überstehen auch die Schreibweise im Katalog von PostgreSQL.
func pruefeLiterale(t *testing.T, werte []string) {
	t.Helper()
	if got := sqlValues(sqlLits(werte)); !slices.Equal(got, werte) {
		t.Fatalf("sqlValues: %q, erwartet %q", got, werte)
	}
}

func FuzzSQLiteSchemaLockern(f *testing.F) {
	for _, s := range []lockerFall{
		{spalte: "status", erster: "an", zweiter: "aus", neu: "weg", pflicht: true, wirdNull: true, mitEnum: true},
		{spalte: "check", erster: "a'b", zweiter: "', '", neu: ")", vorgabe: "a'b", pflicht: true, mitEnum: true},
		{spalte: "not", erster: "NOT NULL", zweiter: "CHECK (", neu: `"x" IN (`, vorgabe: "NOT NULL", wirdNull: true, mitEnum: true},
		{spalte: "ä_1", erster: "", zweiter: "''", neu: "\n,\n(", mitEnum: true, nachtraeglich: true},
		{spalte: "default", erster: "x", zweiter: "x", neu: "x", vorgabe: `') NOT NULL, "nachbar" (`, pflicht: true, wirdNull: true, mitEnum: true},
		{spalte: "menge", erster: "1", zweiter: "2", neu: "3", pflicht: true, wirdNull: true},
		{spalte: "menge", erster: "1", zweiter: "2", neu: "3", pflicht: true, wirdNull: true, nachtraeglich: true},
		{spalte: "in", erster: "\\", zweiter: `\'`, neu: "🙂;--", pflicht: true, mitEnum: true, nachtraeglich: true},
	} {
		f.Add(s.spalte, s.erster, s.zweiter, s.neu, s.vorgabe, s.pflicht, s.wirdNull, s.mitEnum, s.nachtraeglich)
	}
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		f.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	f.Cleanup(func() { _ = db.Close() })
	f.Fuzz(func(t *testing.T, spalte, erster, zweiter, neu, vorgabe string, pflicht, wirdNull, mitEnum, nachtraeglich bool) {
		fall := lockerFall{spalte, erster, zweiter, neu, vorgabe, pflicht, wirdNull, mitEnum, nachtraeglich}
		if !fall.gueltig() {
			return
		}
		pruefeLiterale(t, []string{erster, zweiter, neu})
		fall.pruefe(t, db)
	})
}
