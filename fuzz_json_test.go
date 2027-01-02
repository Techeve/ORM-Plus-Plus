package orm

import (
	"bytes"
	"encoding/json"
	"math"
	"math/big"
	"strconv"
	"strings"
	"testing"
)

// jsonBefund ist, was die Prüfungen an gültigem JSON erkennen sollen.
type jsonBefund struct {
	tiefe               int
	nul, doppelt, gross bool
	zahlen              []string
}

// jsonEbene ist ein offenes Objekt oder eine offene Liste.
type jsonEbene struct {
	schluessel    map[string]bool // nil in Listen
	wartetAufWert bool
}

// befundNachToken ermittelt den Befund unabhängig von den Prüfungen, über die
// Token der Standardbibliothek.
func befundNachToken(t *testing.T, data []byte) (b jsonBefund) {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var offen []*jsonEbene
	for range 2 * len(data) {
		tok, err := dec.Token()
		if err != nil {
			break
		}
		if d, ok := tok.(json.Delim); ok && (d == '}' || d == ']') {
			offen = offen[:len(offen)-1]
			continue
		}
		b.nimm(tok, offen)
		switch tok {
		case json.Delim('{'):
			offen = append(offen, &jsonEbene{schluessel: map[string]bool{}})
		case json.Delim('['):
			offen = append(offen, &jsonEbene{})
		}
		b.tiefe = max(b.tiefe, len(offen))
	}
	return b
}

func (b *jsonBefund) nimm(tok json.Token, offen []*jsonEbene) {
	text, istText := tok.(string)
	b.nul = b.nul || istText && strings.ContainsRune(text, 0)
	if n, ok := tok.(json.Number); ok {
		b.zahlen = append(b.zahlen, n.String())
		b.gross = b.gross || bigNumber(n.String())
	}
	if len(offen) == 0 || offen[len(offen)-1].schluessel == nil {
		return
	}
	ebene := offen[len(offen)-1]
	if !ebene.wartetAufWert {
		b.doppelt = b.doppelt || ebene.schluessel[text]
		ebene.schluessel[text] = true
	}
	ebene.wartetAufWert = !ebene.wartetAufWert
}

// passtAusgeschrieben rechnet nach, wie lang die Zahl ohne Exponenten ist.
func passtAusgeschrieben(n string) bool {
	if _, err := strconv.ParseFloat(n, 64); err != nil {
		return false
	}
	r, ok := new(big.Rat).SetString(n)
	if !ok {
		return false
	}
	ganz := new(big.Int).Quo(new(big.Int).Abs(r.Num()), r.Denom())
	nachkomma, endlich := r.FloatPrec()
	return endlich && len(ganz.String())+nachkomma <= maxJSONDigits
}

func FuzzJSONPruefungen(f *testing.F) {
	for _, s := range []string{
		``, `null`, `{}`, `[1,2.5,-0]`, `{"a":1,"b":{"a":1}}`, `{"a":1,"a":2}`, `{"a":1,"\u0061":2}`, `[{"a":{}},{"a":[]}]`,
		`"\u0000"`, `{"\u0000":1}`, `"\\u0000"`, `"\\\u0000"`, `"1e999"`, `{"1e999":"]}"}`, `"\"[{"`,
		`1e308`, `1e309`, `-1E+100000`, `1e-400`, `1e-399`, `0e-100000`, `1.5e-398`, `1000e-3`, `0.001e3`,
		`1e99999999999999999999`, `1` + strings.Repeat("0", 399), `1` + strings.Repeat("0", 400),
		`0.` + strings.Repeat("0", 398) + `1`, `0.` + strings.Repeat("0", 399) + `1`, geschachtelt(40),
		`{"a":`, `-`, `"`, `"\`, `[1,]`, `\u0000`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, js string) {
		// Auch ungültiger Text darf keine Prüfung aus dem Tritt bringen.
		data := []byte(js)
		gross, tiefe, nul := hasBigNumber(js), jsonDepth(data), escapedNUL(data)
		if !json.Valid(data) {
			return
		}
		want := befundNachToken(t, data)
		if gross != want.gross || tiefe != want.tiefe || nul != want.nul {
			t.Fatalf("%q: gross=%v tiefe=%d nul=%v, erwartet %+v", js, gross, tiefe, nul, want)
		}
		if err := checkMembers("x", data); (err != nil) != want.doppelt {
			t.Fatalf("%q: doppelter Schlüssel: %v, erwartet %v", js, err, want.doppelt)
		}
		for _, n := range want.zahlen {
			if !bigNumber(n) && !passtAusgeschrieben(n) {
				t.Fatalf("%q angenommen, ist ausgeschrieben länger als %d Stellen", n, maxJSONDigits)
			}
		}
	})
}

// Was der Kodierer aus Zahlen der Anwendung macht, liegt immer in der Grenze.
func FuzzZahlenDesKodierers(f *testing.F) {
	for _, x := range []float64{0, 1, -1.5, math.MaxFloat64, -math.MaxFloat64, math.SmallestNonzeroFloat64,
		math.MaxFloat32, math.SmallestNonzeroFloat32, 1e21, 1e-7, 2.2250738585072014e-308} {
		f.Add(math.Float64bits(x), int64(x))
	}
	f.Add(uint64(1), int64(math.MinInt64))
	f.Fuzz(func(t *testing.T, bits uint64, n int64) {
		werte := []any{n, uint64(n), math.Float64frombits(bits), math.Float32frombits(uint32(bits))}
		for _, wert := range werte {
			data, err := json.Marshal(wert)
			if err != nil { // NaN und Unendlich
				continue
			}
			if hasBigNumber(string(data)) {
				t.Fatalf("%T %s abgelehnt", wert, data)
			}
		}
	})
}
