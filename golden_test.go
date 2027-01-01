package orm

// Golden-Tests vergleichen erzeugtes SQL und langlebige Formate mit den Dateien
// unter testdata/golden, ohne Datenbank und ohne Netz. Nach einer gewollten
// Änderung: go test -run Golden -update, dann den Diff der Vorlagen lesen.

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var updateGolden = flag.Bool("update", false, "Golden-Vorlagen unter testdata/golden neu schreiben")

func checkGolden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", "golden", filepath.FromSlash(name))
	if *updateGolden {
		writeGolden(t, path, got)
		return
	}
	want := readGolden(t, name)
	if !bytes.Equal(want, got) {
		t.Errorf("%s weicht ab (go test -run Golden -update):\n%s", path, firstDifference(string(want), string(got)))
	}
}

func writeGolden(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatal(err)
	}
}

func readGolden(t *testing.T, name string) []byte {
	t.Helper()
	content, err := os.ReadFile(filepath.Join("testdata", "golden", filepath.FromSlash(name)))
	if err != nil {
		t.Fatalf("Vorlage fehlt (go test -run Golden -update): %v", err)
	}
	return content
}

func firstDifference(want, got string) string {
	w, g := strings.Split(want, "\n"), strings.Split(got, "\n")
	i := 0
	for i < len(w) && i < len(g) && w[i] == g[i] {
		i++
	}
	line := func(lines []string) string {
		if i < len(lines) {
			return lines[i]
		}
		return "(Ende)"
	}
	return fmt.Sprintf("Zeile %d\n  erwartet: %s\n  erzeugt:  %s", i+1, line(w), line(g))
}

// --- Fälle ---

type goldenDialect struct {
	name string
	dial dialect
}

var goldenDialects = []goldenDialect{
	{"sqlite", sqliteDialect{}},
	{"postgres", pgDialect{n: "postgres", advisory: true, conns: 10}},
	{"yugabyte", pgDialect{n: "yugabyte", advisory: true, conns: 10}},
}

var (
	pgOnly     = []string{"postgres", "yugabyte"}
	sqliteOnly = []string{"sqlite"}
)

type goldenCase struct {
	name    string
	only    []string // leer: alle Dialekte
	regions bool     // Topologie mit zwei Regionen
	dials   []goldenDialect
	run     func(g *goldenRun)
}

// ybWithoutAdvisory ist YugabyteDB ohne Advisory-Sperren (ältere Stände). Die
// Vorlagen liegen beim Dialekt yugabyte.
var ybWithoutAdvisory = []goldenDialect{{"yugabyte", pgDialect{n: "yugabyte", conns: 10}}}

// runGolden schreibt je Fall und Dialekt eine Datei <dialekt>/<fall>.sql.
func runGolden(t *testing.T, cases []goldenCase) {
	t.Helper()
	for _, c := range cases {
		dials := c.dials
		if dials == nil {
			dials = goldenDialects
		}
		for _, dial := range dials {
			if len(c.only) > 0 && !slices.Contains(c.only, dial.name) {
				continue
			}
			t.Run(c.name+"/"+dial.name, func(t *testing.T) {
				g := newGoldenRun(t, dial.dial, c.regions)
				c.run(g)
				checkGolden(t, dial.name+"/"+c.name+".sql", g.rec.render())
			})
		}
	}
}

// --- Ausgabe ---

var (
	goldenUUID = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}`)
	goldenTime = regexp.MustCompile(`\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z`)
)

// steady ersetzt, was bei jedem Lauf anders ist. Feste Test-IDs beginnen mit
// 00000000, feste Zeiten liegen im Jahr 2001, die leere Zeit im Jahr 1.
func steady(s string) string {
	s = goldenUUID.ReplaceAllStringFunc(s, func(id string) string {
		if strings.HasPrefix(id, "00000000-") {
			return id
		}
		return "<id>"
	})
	return goldenTime.ReplaceAllStringFunc(s, func(at string) string {
		if strings.HasPrefix(at, "2001-") || strings.HasPrefix(at, "0001-") {
			return at
		}
		return "<time>"
	})
}

func goldenValues(args []any) string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = goldenValue(a)
	}
	return strings.Join(out, ", ")
}

func goldenValue(v any) string {
	if valuer, ok := v.(driver.Valuer); ok {
		v, _ = valuer.Value()
	}
	switch x := v.(type) {
	case nil:
		return "NULL"
	case string:
		// Vermerke stehen als Base64-Ciphertext in einer Textspalte.
		if b, err := base64.StdEncoding.DecodeString(x); err == nil && goldenCiphertext(b) {
			return "base64 " + goldenBytes(b)
		}
		return strconv.Quote(x)
	case []byte:
		return goldenBytes(x)
	case time.Time:
		if x.Year() == 2001 || x.IsZero() {
			return x.Format(time.RFC3339Nano)
		}
		return "<time>"
	}
	return goldenComposite(reflect.ValueOf(v))
}

func goldenComposite(v reflect.Value) string {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return "NULL"
		}
		return goldenValue(v.Elem().Interface())
	case reflect.Slice:
		out := make([]string, v.Len())
		for i := range out {
			out[i] = goldenValue(v.Index(i).Interface())
		}
		return "[" + strings.Join(out, ", ") + "]"
	}
	return fmt.Sprint(v.Interface())
}

// goldenCiphertext erkennt Ciphertext unter dem Testschlüssel.
func goldenCiphertext(b []byte) bool {
	return looksEncrypted(b) && bytes.Contains(b[:min(len(b), 9)], []byte("static"))
}

// goldenBytes: Ciphertext ist bei jedem Lauf anders, seine Länge nicht.
func goldenBytes(b []byte) string {
	switch {
	case b == nil:
		return "NULL"
	case goldenCiphertext(b):
		return fmt.Sprintf("<cipher v%d, %d Bytes>", b[0], len(b))
	}
	return fmt.Sprintf("x'%x'", b)
}

// --- Lauf ---

// goldenRun ist ein geöffneter DB-Handle, dessen Anweisungen nur aufgezeichnet
// werden.
type goldenRun struct {
	t   *testing.T
	d   *DB
	rec *goldenSQL
	ctx context.Context
}

// emit nimmt Anweisungen auf, die ein Erzeuger ohne Ausführen liefert.
func (g *goldenRun) emit(statements ...string) {
	for _, s := range statements {
		g.rec.add(g.d.dial.rebind(s), nil)
	}
}

func (g *goldenRun) emitArgs(statement string, args []any) {
	g.rec.add(g.d.dial.rebind(statement), args)
}

// note trennt Abschnitte in der Vorlage.
func (g *goldenRun) note(text string) { g.rec.line("-- " + text) }

func (g *goldenRun) must(err error) {
	g.t.Helper()
	if err != nil {
		g.t.Fatalf("%v\nbis dahin:\n%s", err, g.rec.render())
	}
}

func (g *goldenRun) model(v any) *model {
	g.t.Helper()
	m := g.d.reg.models[reflect.TypeOf(v)]
	if m == nil {
		g.t.Fatalf("%T ist nicht registriert", v)
	}
	return m
}

func (g *goldenRun) mustBe(err, want error) {
	g.t.Helper()
	if !errors.Is(err, want) {
		g.t.Fatalf("%v statt %v", err, want)
	}
}

// row ist eine Ergebniszeile des aufzeichnenden Treibers.
func row(values ...driver.Value) []driver.Value { return values }
