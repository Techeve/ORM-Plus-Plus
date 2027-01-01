package orm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"
)

// Eine Liste ungewöhnlicher Werte für jeden Feldtyp, über die alle Wege laufen:
// Ein Wert kommt unverändert zurück oder wird mit klarem Fehler abgelehnt.

type Farbton string

type Sonderform struct {
	Gross int64
	Max   uint64
	Text  string
	Tief  any
}

type Sonderblatt struct {
	ID          ID `orm:"pk"`
	Text        string
	OptText     *string
	Kurz        string `orm:"index"`
	Farbe       Farbton
	Bool        bool
	OptBool     *bool
	Int         int
	Int8        int8
	Int16       int16
	Int32       int32
	Int64       int64
	OptInt      *int64
	Uint        uint
	Uint8       uint8
	Uint16      uint16
	Uint32      uint32
	Uint64      uint64
	Float32     float32
	Float64     float64
	OptFloat    *float64
	Bytes       []byte
	OptBytes    *[]byte
	Zeit        time.Time
	OptZeit     *time.Time
	Ziel        ID
	OptZiel     *ID
	Liste       []string          `orm:"json"`
	Karte       map[string]string `orm:"json"`
	Form        Sonderform        `orm:"json"`
	Frei        any               `orm:"json"`
	Roh         json.RawMessage   `orm:"json"`
	Geheim      string            `orm:"encrypted"`
	OptGeheim   *string           `orm:"encrypted"`
	GeheimBytes []byte            `orm:"encrypted"`
	Suche       string            `orm:"encrypted,lookup"`
}

var (
	jsonFelder    = []string{"Liste", "Karte", "Form", "Frei", "Roh"}
	geheimeFelder = []string{"Geheim", "OptGeheim", "GeheimBytes"} // ohne Suchindex nicht abfragbar
)

// sonderText ist ein Text der Liste; binaer nehmen nur verschlüsselte Spalten an.
type sonderText struct {
	name, text string
	binaer     bool
}

func sonderTexte() []sonderText {
	return []sonderText{
		{name: "leer", text: ""},
		{name: "nur Leerraum", text: " \t "},
		{name: "Randleerraum", text: " a "},
		{name: "Umlaute", text: "ÄÖÜäöüß"},
		{name: "groß", text: "Ärger"},
		{name: "klein", text: "ärger"},
		{name: "zusammengesetzt", text: "e\u0301"},
		{name: "vorgefertigt", text: "é"},
		{name: "Emoji", text: "👩‍👩‍👧 🇩🇪 𝔊"},
		{name: "Anführungszeichen", text: "O'Brien \"Bob\" `x` ;--"},
		{name: "Rückstriche", text: `C:\neu\u0000 %_ \`},
		{name: "Steuerzeichen", text: "a\x01\t\r\n\x7fb"},
		{name: "Randzeichen", text: "\ufeff\u2028\u2029\ufffd\U0010ffff"},
		{name: "Wort null", text: "null"},
		{name: "lang", text: strings.Repeat("ä€", 1<<14)},
		{name: "NUL-Byte", text: "a\x00b", binaer: true},
		{name: "ungültiges UTF-8", text: "a\xffb", binaer: true},
		{name: "halbes Ersatzzeichen", text: "\xed\xa0\x80", binaer: true},
		{name: "abgeschnittenes Zeichen", text: "ab\xc3", binaer: true},
	}
}

// sonderfall setzt ein Feld von Sonderblatt auf einen Wert der Liste.
type sonderfall struct {
	name, feld string
	wert       any
	nein       bool // wird mit ErrInvalidValue abgelehnt
	fehler     bool // wird abgelehnt, ehe ein Wert entsteht, mit dem Fehler des Kodierers
}

func (f sonderfall) abgelehnt() bool { return f.nein || f.fehler }

func ja(name, feld string, wert any) sonderfall {
	return sonderfall{name: name, feld: feld, wert: wert}
}

func nein(name, feld string, wert any) sonderfall {
	return sonderfall{name: name, feld: feld, wert: wert, nein: true}
}

func sonderfaelle() []sonderfall {
	return slices.Concat(textFaelle(), laengenFaelle(), zahlFaelle(), gleitFaelle(), byteFaelle(),
		zeitFaelle(), idFaelle(), jsonFaelle())
}

func textFaelle() (out []sonderfall) {
	for _, s := range sonderTexte() {
		text := s.text
		for feld, wert := range map[string]any{"Text": text, "OptText": &text, "Farbe": Farbton(text)} {
			out = append(out, sonderfall{name: s.name, feld: feld, wert: wert, nein: s.binaer})
		}
		for feld, wert := range map[string]any{"Geheim": text, "OptGeheim": &text, "Suche": text} {
			out = append(out, ja(s.name, feld, wert))
		}
		if s.binaer {
			out = append(out, nein(s.name, "Liste", []string{text}), nein(s.name, "Karte", map[string]string{text: "x"}),
				nein(s.name, "Frei", text))
		} else {
			out = append(out, ja(s.name, "Liste", []string{text}), ja(s.name, "Karte", map[string]string{text: text}),
				ja(s.name, "Frei", text))
		}
	}
	return out
}

// laengenFaelle: Indexierter Text ist auf 1500 Byte begrenzt.
func laengenFaelle() []sonderfall {
	return []sonderfall{
		ja("an der Grenze", "Kurz", strings.Repeat("x", maxIndexedBytes)),
		ja("an der Grenze in Umlauten", "Kurz", strings.Repeat("ä", maxIndexedBytes/2)),
		nein("über der Grenze", "Kurz", strings.Repeat("x", maxIndexedBytes+1)),
		nein("über der Grenze in Umlauten", "Kurz", strings.Repeat("ä", maxIndexedBytes/2+1)),
	}
}

func zahlFaelle() []sonderfall {
	klein, null := int64(math.MinInt64), int64(0)
	wahr, falsch := true, false
	return []sonderfall{
		ja("wahr", "Bool", true), ja("falsch", "OptBool", &falsch), ja("wahr", "OptBool", &wahr),
		ja("NULL", "OptBool", (*bool)(nil)), ja("NULL", "OptText", (*string)(nil)),
		ja("kleinste", "Int", math.MinInt), ja("größte", "Int", math.MaxInt),
		ja("kleinste", "Int8", int8(math.MinInt8)), ja("größte", "Int8", int8(math.MaxInt8)),
		ja("kleinste", "Int16", int16(math.MinInt16)), ja("größte", "Int16", int16(math.MaxInt16)),
		ja("kleinste", "Int32", int32(math.MinInt32)), ja("größte", "Int32", int32(math.MaxInt32)),
		ja("kleinste", "Int64", int64(math.MinInt64)), ja("größte", "Int64", int64(math.MaxInt64)),
		ja("kleinste", "OptInt", &klein), ja("null", "OptInt", &null), ja("NULL", "OptInt", (*int64)(nil)),
		ja("größte speicherbare", "Uint", uint(math.MaxInt64)),
		nein("über MaxInt64", "Uint", uint(math.MaxInt64)+1),
		ja("größte", "Uint8", uint8(math.MaxUint8)), ja("größte", "Uint16", uint16(math.MaxUint16)),
		ja("größte", "Uint32", uint32(math.MaxUint32)),
		ja("größte speicherbare", "Uint64", uint64(math.MaxInt64)),
		nein("über MaxInt64", "Uint64", uint64(math.MaxInt64)+1),
		nein("MaxUint64", "Uint64", uint64(math.MaxUint64)),
	}
}

func gleitFaelle() []sonderfall {
	nan, null := math.NaN(), 0.0
	out := []sonderfall{
		ja("NULL", "OptFloat", (*float64)(nil)), ja("null", "OptFloat", &null), nein("NaN", "OptFloat", &nan),
	}
	for name, x := range map[string]float32{
		"größte": math.MaxFloat32, "kleinste": -math.MaxFloat32, "winzige": math.SmallestNonzeroFloat32,
	} {
		out = append(out, ja(name, "Float32", x))
	}
	for name, x := range map[string]float64{
		"größte": math.MaxFloat64, "kleinste": -math.MaxFloat64, "winzige": math.SmallestNonzeroFloat64,
		"ein Zehntel": 0.1, "ein Drittel": 1.0 / 3, "jenseits 2^53": 1<<53 + 2, "minus null": math.Copysign(0, -1),
	} {
		out = append(out, ja(name, "Float64", x))
	}
	for name, x := range map[string]float64{"NaN": nan, "+Inf": math.Inf(1), "-Inf": math.Inf(-1)} {
		out = append(out, nein(name, "Float64", x), nein(name, "Float32", float32(x)))
	}
	return out
}

func byteFaelle() []sonderfall {
	alle := make([]byte, 256)
	for i := range alle {
		alle[i] = byte(i)
	}
	leer, nichts := []byte{}, []byte(nil)
	out := []sonderfall{ja("NULL", "OptBytes", (*[]byte)(nil)), ja("Zeiger auf nil", "OptBytes", &nichts)}
	for name, b := range map[string][]byte{
		"nil": nichts, "leer": leer, "ein NUL": {0}, "alle Werte": alle, "lang": bytes.Repeat(alle, 1<<10),
	} {
		wert := slices.Clone(b)
		out = append(out, ja(name, "Bytes", b), ja(name, "GeheimBytes", b))
		if b != nil {
			out = append(out, ja(name, "OptBytes", &wert))
		}
	}
	return out
}

func zeitFaelle() []sonderfall {
	utc := func(jahr int, monat time.Month, tag int) time.Time {
		return time.Date(jahr, monat, tag, 0, 0, 0, 0, time.UTC)
	}
	zone := func(jahr int, monat time.Month, tag, stunde, sekunden int) time.Time {
		return time.Date(jahr, monat, tag, stunde, 30, 0, 123456789, time.FixedZone("z", sekunden))
	}
	var out []sonderfall
	for name, at := range map[string]time.Time{
		"Nullzeit": {}, "Jahr 0": utc(0, 1, 1), "Jahr 9999": time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC),
		"eine Nanosekunde": utc(2026, 1, 1).Add(1), "Zone +05:45": zone(2026, 3, 29, 2, 5*3600+45*60),
		"Zone mit Sekunden": zone(1890, 6, 1, 12, 53*60+28), "9999 östlich": zone(9999, 12, 31, 23, 14*3600),
		"vor 1970": utc(1969, 12, 31),
	} {
		wert := at
		out = append(out, ja(name, "Zeit", at), ja(name, "OptZeit", &wert))
	}
	for name, at := range map[string]time.Time{
		"Jahr 10000": utc(10000, 1, 1), "Jahr -1": utc(-1, 12, 31),
		"9999 westlich": zone(9999, 12, 31, 23, -5*3600), "Jahr 0 östlich": zone(0, 1, 1, 0, 3600),
	} {
		wert := at
		out = append(out, nein(name, "Zeit", at), nein(name, "OptZeit", &wert))
	}
	return append(out, ja("NULL", "OptZeit", (*time.Time)(nil)))
}

func idFaelle() []sonderfall {
	neu, hoechste := NewID(), ID(bytes.Repeat([]byte{0xff}, 16))
	return []sonderfall{
		ja("Null-ID", "Ziel", ID{}), ja("neue", "Ziel", neu), ja("höchste", "Ziel", hoechste),
		ja("neue", "OptZiel", &neu), ja("höchste", "OptZiel", &hoechste), ja("NULL", "OptZiel", (*ID)(nil)),
		ja("Null-ID", "OptZiel", &ID{}),
	}
}

func jsonFaelle() []sonderfall {
	tief := json.RawMessage(geschachtelt(maxJSONDepth))
	zuTief := json.RawMessage(geschachtelt(maxJSONDepth + 1))
	var baum any = "Blatt"
	for range maxJSONDepth - 2 {
		baum = []any{baum}
	}
	unkodierbar := func(name, feld string, wert any) sonderfall {
		return sonderfall{name: name, feld: feld, wert: wert, fehler: true}
	}
	raw := func(s string) json.RawMessage { return json.RawMessage(s) }
	return []sonderfall{
		ja("nil", "Liste", []string(nil)), ja("leer", "Liste", []string{}),
		ja("nil", "Karte", map[string]string(nil)), ja("leer", "Karte", map[string]string{}),
		ja("leer", "Form", Sonderform{}),
		ja("Grenzen", "Form", Sonderform{Gross: math.MinInt64, Max: math.MaxUint64, Text: "€\"\\", Tief: baum}),
		ja("nil", "Frei", nil), ja("falsch", "Frei", false), ja("null", "Frei", 0.0),
		ja("sehr groß", "Frei", 1e308), ja("winzig", "Frei", math.SmallestNonzeroFloat64),
		ja("leere Liste", "Frei", []any{}), ja("leeres Objekt", "Frei", map[string]any{}),
		ja("Zeichen im Schlüssel", "Frei", map[string]any{`a"b'c\`: "x", "": nil, "🙂.$": 1.5}),
		ja("nil", "Roh", json.RawMessage(nil)), ja("null", "Roh", raw("null")), ja("Leerraum", "Roh", raw("[ 1 , 2 ]")),
		ja("HTML-Zeichen", "Roh", raw(`"<ü&>"`)), ja("Ersatzzeichen", "Roh", raw(`"\ufffd"`)), ja("Tiefe 1000", "Roh", tief),
		nein("Tiefe 1001", "Roh", zuTief), nein("NUL", "Roh", raw(`"\u0000"`)),
		nein("doppelter Schlüssel", "Roh", raw(`{"a":1,"a":2}`)), nein("Zahl 1e400", "Frei", json.Number("1e400")),
		unkodierbar("NaN", "Frei", math.NaN()), unkodierbar("Inf", "Form", Sonderform{Tief: math.Inf(1)}),
		unkodierbar("abgeschnitten", "Roh", raw(`{`)), unkodierbar("leer", "Roh", raw("")),
	}
}

// --- Vergleich ---

// gleichWert: got ist der geschriebene Wert. Gleich gelten nur die Nullzeit im
// Pflichtfeld in jeder Zone, ein Zeiger auf nil-Bytes, die Nullzeit oder die Null-ID
// wie NULL und JSON nach Inhalt.
func gleichWert(feld string, want, got any) bool {
	if slices.Contains(jsonFelder, feld) {
		return jsonGleich(want, got)
	}
	switch w := want.(type) {
	case time.Time:
		return w.Equal(got.(time.Time))
	case *time.Time:
		g := got.(*time.Time)
		if w == nil || w.IsZero() {
			return g == nil
		}
		return g != nil && w.Equal(*g)
	case *ID:
		g := got.(*ID)
		if w == nil || w.IsZero() {
			return g == nil
		}
		return g != nil && *w == *g
	case []byte:
		return bytes.Equal(w, got.([]byte))
	case *[]byte:
		g := got.(*[]byte)
		if w == nil || *w == nil {
			return g == nil
		}
		return g != nil && bytes.Equal(*w, *g)
	}
	return reflect.DeepEqual(want, got)
}

// jsonGleich vergleicht den Inhalt; Zahlen zählen nach Wert, nicht nach Schreibweise.
func jsonGleich(want, got any) bool {
	a, errA := jsonInhalt(want)
	b, errB := jsonInhalt(got)
	return errA == nil && errB == nil && reflect.DeepEqual(a, b)
}

func jsonInhalt(v any) (any, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return exakteZahlen(out), nil
}

func exakteZahlen(v any) any {
	switch x := v.(type) {
	case json.Number:
		if r, ok := new(big.Rat).SetString(x.String()); ok {
			return r.RatString()
		}
	case []any:
		for i := range x {
			x[i] = exakteZahlen(x[i])
		}
	case map[string]any:
		for k := range x {
			x[k] = exakteZahlen(x[k])
		}
	}
	return v
}

func feldWert(b *Sonderblatt, feld string) any {
	return reflect.ValueOf(b).Elem().FieldByName(feld).Interface()
}

func blattMit(f sonderfall) *Sonderblatt {
	b := &Sonderblatt{}
	ziel := reflect.ValueOf(b).Elem().FieldByName(f.feld)
	if f.wert != nil {
		ziel.Set(reflect.ValueOf(f.wert))
	}
	return b
}

// kurz begrenzt Werte in Meldungen.
func kurz(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return reflect.TypeOf(v).String()
	}
	return string(data[:min(len(data), 60)])
}

// --- Schreiben und Lesen ---

func sonderDB(t testing.TB) (*DB, ID, context.Context) {
	t.Helper()
	db, err := Open(newTestStore(t)(), Encryption(StaticKey(testKey(5))))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Sonderblatt](db, CRUD())
	Register[Rohblatt](db, CRUD())
	Register[Sonderakte](db, EventSourced(), Events(E[Vermerkt]("akte.vermerkt")))
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	info, err := db.Tenants().Create(context.Background(), TenantInfo{Name: "t"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return db, info.ID, WithTenant(context.Background(), info.ID)
}

// schreibweg schreibt den Wert eines Falls; vorhanden meldet, dass die Zeile
// schon vorher leer dastand.
type schreibweg struct {
	name      string
	vorhanden bool
	schreibe  func(repo Repository[Sonderblatt], ctx context.Context, f sonderfall, b *Sonderblatt) error
}

func schreibwege() []schreibweg {
	return []schreibweg{
		{"Insert", false, func(r Repository[Sonderblatt], ctx context.Context, _ sonderfall, b *Sonderblatt) error {
			return r.Insert(ctx, b)
		}},
		{"InsertMany", false, func(r Repository[Sonderblatt], ctx context.Context, _ sonderfall, b *Sonderblatt) error {
			return r.InsertMany(ctx, []*Sonderblatt{b})
		}},
		{"Update", true, func(r Repository[Sonderblatt], ctx context.Context, _ sonderfall, b *Sonderblatt) error {
			return r.Update(ctx, b)
		}},
		{"Upsert", true, func(r Repository[Sonderblatt], ctx context.Context, _ sonderfall, b *Sonderblatt) error {
			return r.Upsert(ctx, b)
		}},
		{"UpdateSet", true, func(r Repository[Sonderblatt], ctx context.Context, f sonderfall, b *Sonderblatt) error {
			_, err := r.Query(ctx).Where(Eq("ID", b.ID)).UpdateSet(Set(f.feld, f.wert))
			return err
		}},
	}
}

func TestSonderwerteSchreibenUndLesen(t *testing.T) {
	t.Parallel()
	for _, weg := range schreibwege() {
		t.Run(weg.name, func(t *testing.T) {
			t.Parallel()
			db, _, ctx := sonderDB(t)
			for _, f := range sonderfaelle() {
				if weg.name == "UpdateSet" && slices.Contains(jsonFelder, f.feld) && setzeAnders(f.wert) {
					continue
				}
				pruefeSchreibweg(t, Repo[Sonderblatt](db), ctx, weg, f)
			}
		})
	}
}

// setzeAnders: UpdateSet liest in json-Feldern nil als NULL und Zeichenketten als
// JSON-Text.
func setzeAnders(wert any) bool {
	_, text := wert.(string)
	return wert == nil || text
}

func pruefeSchreibweg(t *testing.T, repo Repository[Sonderblatt], ctx context.Context, weg schreibweg, f sonderfall) {
	t.Helper()
	b := blattMit(f)
	if weg.vorhanden {
		leer := &Sonderblatt{}
		mussOk(t, repo.Insert(ctx, leer))
		b.ID = leer.ID
	}
	err := weg.schreibe(repo, ctx, f, b)
	switch {
	case f.nein && !errors.Is(err, ErrInvalidValue):
		t.Errorf("%s %s: %v, erwartet ErrInvalidValue", f.feld, f.name, err)
	case f.fehler && err == nil:
		t.Errorf("%s %s: angenommen", f.feld, f.name)
	case !f.abgelehnt() && err != nil:
		t.Errorf("%s %s: %v", f.feld, f.name, err)
		return
	}
	want := f.wert
	if f.abgelehnt() {
		want = feldWert(&Sonderblatt{}, f.feld)
	}
	got, err := repo.Get(ctx, b.ID)
	switch {
	case f.abgelehnt() && !weg.vorhanden:
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("%s %s: Zeile trotz Ablehnung (%v)", f.feld, f.name, err)
		}
	case err != nil:
		t.Errorf("%s %s: Get: %v", f.feld, f.name, err)
	case !gleichWert(f.feld, want, feldWert(got, f.feld)):
		t.Errorf("%s %s: gelesen %s, erwartet %s", f.feld, f.name, kurz(feldWert(got, f.feld)), kurz(want))
	}
}

// --- Abfragen ---

// legeSonderfaelleAb schreibt alle annehmbaren Fälle in einem Zug, je Fall eine Zeile.
func legeSonderfaelleAb(t *testing.T, db *DB, ctx context.Context) (faelle []sonderfall, zeilen []*Sonderblatt) {
	t.Helper()
	for _, f := range sonderfaelle() {
		if !f.abgelehnt() {
			faelle, zeilen = append(faelle, f), append(zeilen, blattMit(f))
		}
	}
	mussOk(t, Repo[Sonderblatt](db).InsertMany(ctx, zeilen))
	return faelle, zeilen
}

func abfragbar(feld string) bool {
	return !slices.Contains(jsonFelder, feld) && !slices.Contains(geheimeFelder, feld)
}

// findbar: Ein Wert aus lauter Leerraum steht in keinem Suchindex.
func findbar(f sonderfall) bool {
	text, _ := f.wert.(string)
	return f.feld != "Suche" || !blankSearch(text)
}

// passt: Die Zeile erfüllt Eq(feld, wert), Suchwerte ohne Groß- und
// Kleinschreibung und Randleerraum.
func passt(feld string, want, got any) bool {
	switch w := want.(type) {
	case float32, float64:
		return w == got // 0 und -0 sind in Abfragen gleich
	case []byte:
		return bytes.Equal(w, got.([]byte))
	case string:
		if feld == "Suche" {
			return normalizeLookup(w) == normalizeLookup(got.(string))
		}
	}
	return gleichWert(feld, want, got)
}

func TestSonderwerteAbfragen(t *testing.T) {
	t.Parallel()
	db, _, ctx := sonderDB(t)
	faelle, zeilen := legeSonderfaelleAb(t, db, ctx)
	for i, f := range faelle {
		if abfragbar(f.feld) {
			pruefeGleichheit(t, db, ctx, f, zeilen[i].ID)
		}
	}
}

func pruefeGleichheit(t *testing.T, db *DB, ctx context.Context, f sonderfall, id ID) {
	t.Helper()
	zaehle := func(c Cond) int64 {
		n, err := Query[Sonderblatt](db, ctx).Where(And(Eq("ID", id), c)).Count()
		if err != nil {
			t.Errorf("%s %s: %v", f.feld, f.name, err)
		}
		return n
	}
	treffer := int64(0)
	if findbar(f) {
		treffer = 1
	}
	eq, ne, in := zaehle(Eq(f.feld, f.wert)), zaehle(Ne(f.feld, f.wert)), zaehle(In(f.feld, f.wert))
	if eq != treffer || in != treffer || ne != 1-treffer {
		t.Errorf("%s %s: Eq %d, In %d, Ne %d, erwartet %d, %d, %d", f.feld, f.name, eq, in, ne, treffer, treffer, 1-treffer)
	}
	// Nullwerte stehen in fast jeder Zeile, dort lohnt die Gegenrichtung nicht.
	if v := reflect.ValueOf(f.wert); !v.IsValid() || v.IsZero() {
		return
	}
	alle, err := Query[Sonderblatt](db, ctx).Where(Eq(f.feld, f.wert)).All()
	mussOk(t, err)
	for _, b := range alle {
		if !passt(f.feld, f.wert, feldWert(b, f.feld)) {
			t.Errorf("%s %s: Eq trifft auch %s", f.feld, f.name, kurz(feldWert(b, f.feld)))
		}
	}
}

// Was beim Schreiben abgelehnt wird, lehnt auch die Abfrage ab; die Längengrenze
// gilt nur beim Schreiben.
func TestNichtSpeicherbareAbfragewerteWerdenAbgelehnt(t *testing.T) {
	t.Parallel()
	db, _, ctx := sonderDB(t)
	for _, f := range sonderfaelle() {
		if !f.nein || !abfragbar(f.feld) || f.feld == "Kurz" {
			continue
		}
		if _, err := Query[Sonderblatt](db, ctx).Where(Eq(f.feld, f.wert)).Count(); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s %s: %v, erwartet ErrInvalidValue", f.feld, f.name, err)
		}
	}
}

// --- Export und Import ---

func utf8Gueltig(s string) bool { return strings.ToValidUTF8(s, "") == s }

func exportUndImport(t *testing.T, db *DB, tenant ID) {
	t.Helper()
	strom := export(t, db, tenant)
	mussOk(t, db.Tenants().Archive(context.Background(), tenant))
	mussOk(t, db.Tenants().Import(context.Background(), tenant, bytes.NewReader(strom)))
	mussOk(t, db.Tenants().Activate(context.Background(), tenant))
}

func TestSonderwerteUeberstehenExportUndImport(t *testing.T) {
	t.Parallel()
	db, tenant, ctx := sonderDB(t)
	var faelle []sonderfall
	var zeilen []*Sonderblatt
	for _, f := range sonderfaelle() {
		if !f.abgelehnt() {
			faelle, zeilen = append(faelle, f), append(zeilen, blattMit(f))
		}
	}
	mussOk(t, Repo[Sonderblatt](db).InsertMany(ctx, zeilen))
	exportUndImport(t, db, tenant)
	if n, err := Query[Sonderblatt](db, ctx).Count(); err != nil || n != int64(len(zeilen)) {
		t.Fatalf("Zeilen nach dem Import: %d (%v), erwartet %d", n, err, len(zeilen))
	}
	for i, f := range faelle {
		got := mussLesen[Sonderblatt](t, db, ctx, zeilen[i].ID)
		if !gleichWert(f.feld, f.wert, feldWert(got, f.feld)) {
			t.Errorf("%s %s: gelesen %s, erwartet %s", f.feld, f.name, kurz(feldWert(got, f.feld)), kurz(f.wert))
		}
	}
}

// --- Ereignisse ---

type Sonderakte struct {
	Aggregate

	Inhalt string
	Am     time.Time
	Wert   float64
	Extra  []string `orm:"json"`
}

type Vermerkt struct {
	Inhalt string
	Am     time.Time
	Wert   float64
	Extra  []string
}

func (a *Sonderakte) Apply(e Event) error {
	v := e.Payload.(Vermerkt)
	a.Inhalt, a.Am, a.Wert, a.Extra = v.Inhalt, v.Am, v.Wert, v.Extra
	return nil
}

// ereignisFall ist ein Fall der Liste im Payload eines Ereignisses.
type ereignisFall struct {
	sonderfall

	payload Vermerkt
}

func ereignisFaelle() (out []ereignisFall) {
	felder := map[string]string{"Text": "Inhalt", "Zeit": "Am", "Float64": "Wert", "Liste": "Extra"}
	for _, f := range sonderfaelle() {
		feld, ok := felder[f.feld]
		if !ok {
			continue
		}
		e := ereignisFall{sonderfall: f}
		e.feld = feld
		// In einer Spalte steht die Zeit in UTC, im Payload mit ihrer Zone.
		e.nein = e.nein || zoneMitSekunden(f.wert)
		reflect.ValueOf(&e.payload).Elem().FieldByName(feld).Set(reflect.ValueOf(f.wert))
		// Jahre und Gleitwerte, die JSON nicht schreibt, scheitern schon beim Kodieren.
		if _, err := json.Marshal(e.payload); err != nil {
			e.nein, e.fehler = false, true
		}
		out = append(out, e)
	}
	return out
}

// zoneMitSekunden: eine Zone, deren Abstand zu UTC keine ganzen Minuten sind.
func zoneMitSekunden(wert any) bool {
	at, ok := wert.(time.Time)
	if !ok {
		return false
	}
	_, sekunden := at.Zone()
	return sekunden%60 != 0
}

func standWert(a *Sonderakte, feld string) any {
	return reflect.ValueOf(a).Elem().FieldByName(feld).Interface()
}

// gleicherStand vergleicht ein Feld des Aggregats mit dem Fall.
func gleicherStand(e ereignisFall, a *Sonderakte) bool {
	got := standWert(a, e.feld)
	if e.feld == "Extra" {
		return jsonGleich(e.wert, got)
	}
	return gleichWert(e.feld, e.wert, got)
}

func pruefeAkte(t *testing.T, db *DB, ctx context.Context, e ereignisFall, id ID, zeile *Sonderakte) {
	t.Helper()
	a, err := Load[Sonderakte](ctx, db, id)
	if err != nil || a.Version() != 1 || !gleicherStand(e, a) {
		t.Errorf("%s %s: Load: %v", e.feld, e.name, err)
		return
	}
	for ce, err := range a.History(ctx) {
		var v Vermerkt
		mussOk(t, err)
		mussOk(t, json.Unmarshal(ce.Data, &v))
		if !gleicherStand(e, &Sonderakte{Inhalt: v.Inhalt, Am: v.Am, Wert: v.Wert, Extra: v.Extra}) {
			t.Errorf("%s %s: gespeichertes Ereignis weicht ab", e.feld, e.name)
		}
	}
	if zeile == nil || !gleicherStand(e, zeile) {
		t.Errorf("%s %s: Read-Model weicht ab", e.feld, e.name)
	}
}

func TestSonderwerteInEreignissen(t *testing.T) {
	t.Parallel()
	db, tenant, ctx := sonderDB(t)
	angenommen := map[ID]ereignisFall{}
	for _, e := range ereignisFaelle() {
		a := New[Sonderakte](db)
		_, err := a.Append(ctx, e.payload)
		switch {
		case e.nein && !errors.Is(err, ErrInvalidValue):
			t.Errorf("%s %s: %v, erwartet ErrInvalidValue", e.feld, e.name, err)
		case e.fehler && err == nil:
			t.Errorf("%s %s: angenommen", e.feld, e.name)
		case !e.abgelehnt() && err != nil:
			t.Errorf("%s %s: %v", e.feld, e.name, err)
		case !e.abgelehnt():
			angenommen[a.ID()] = e
		}
	}
	pruefeAkten := func() {
		alle, err := Query[Sonderakte](db, ctx).All()
		if err != nil || len(alle) != len(angenommen) {
			t.Fatalf("Aggregate: %d (%v), erwartet %d", len(alle), err, len(angenommen))
		}
		zeilen := map[ID]*Sonderakte{}
		for _, a := range alle {
			zeilen[a.ID()] = a
		}
		for id, e := range angenommen {
			pruefeAkte(t, db, ctx, e, id, zeilen[id])
		}
	}
	pruefeAkten()
	exportUndImport(t, db, tenant)
	pruefeAkten()
}

// --- Namen ---

// Ein Tenant-Name mit ungewöhnlichen Zeichen bleibt, wie er ist, oder wird abgelehnt.
func TestSonderwerteImTenantNamen(t *testing.T) {
	t.Parallel()
	db, _, _ := sonderDB(t)
	bg := context.Background()
	for _, s := range sonderTexte() {
		info, err := db.Tenants().Create(bg, TenantInfo{Name: s.text})
		if err != nil {
			if !s.binaer {
				t.Errorf("%s: %v", s.name, err)
			}
			continue
		}
		got, err := db.Tenants().Get(bg, info.ID)
		if err != nil || got.Name != s.text {
			t.Errorf("%s: gelesen %s (%v)", s.name, kurz(got.Name), err)
		}
	}
}

// --- Einzelfälle ---

func TestJsonFelderLehnenUngueltigesUTF8Ab(t *testing.T) {
	t.Parallel()
	db, _, ctx := sonderDB(t)
	for name, b := range map[string]*Sonderblatt{
		"Liste":           {Liste: []string{"a\xffb"}},
		"Kartenwert":      {Karte: map[string]string{"k": "a\xffb"}},
		"zwei Schlüssel":  {Karte: map[string]string{"k\xff": "v", "k\xfe": "w"}},
		"freies Feld":     {Frei: "a\xffb"},
		"Text im Gebilde": {Form: Sonderform{Text: "a\xffb"}},
	} {
		if err := Repo[Sonderblatt](db).Insert(ctx, b); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s: %v, erwartet ErrInvalidValue", name, err)
		}
	}
	if _, err := New[Sonderakte](db).Append(ctx, Vermerkt{Inhalt: "a\xffb"}); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("Payload: %v, erwartet ErrInvalidValue", err)
	}
}

func TestVerschluesselterTextUeberstehtExport(t *testing.T) {
	t.Parallel()
	db, tenant, ctx := sonderDB(t)
	b := &Sonderblatt{Geheim: "a\xffb", Suche: "x\xfey"}
	mussOk(t, Repo[Sonderblatt](db).Insert(ctx, b))
	exportUndImport(t, db, tenant)
	if got := mussLesen[Sonderblatt](t, db, ctx, b.ID); got.Geheim != b.Geheim || got.Suche != b.Suche {
		t.Errorf("gelesen %q und %q, erwartet %q und %q", got.Geheim, got.Suche, b.Geheim, b.Suche)
	}
}

// Rohblatt hält, was Sonderblatt nicht hat: Texte, die ein Auszug unter "hidden" führt, und
// solche, die als Klartext schon in der Datenbank stehen können.
type Rohblatt struct {
	ID     ID `orm:"pk"`
	Alt    string
	OptAlt *string
	Weg    string   `orm:"encrypted" json:"-"`
	OptWeg *Farbton `orm:"encrypted" json:"-"`
	Dunkel *[]byte  `orm:"encrypted"`
}

func TestTextOhneGueltigesUTF8UeberstehtExport(t *testing.T) {
	t.Parallel()
	db, tenant, ctx := sonderDB(t)
	weg := Farbton("o\xfew")
	b := &Rohblatt{Weg: "w\xff", OptWeg: &weg}
	mussOk(t, Repo[Rohblatt](db).Insert(ctx, b))
	// Nur SQLite nimmt solchen Text in einer gewöhnlichen Spalte: Bestand älterer Versionen.
	if db.dial.keepsAnyText() {
		setzeSpalte(t, db, "rohblatt", "alt", b.ID, "a\xffb")
		setzeSpalte(t, db, "rohblatt", "opt_alt", b.ID, "c\xfed")
	}
	want := mussLesen[Rohblatt](t, db, ctx, b.ID)
	exportUndImport(t, db, tenant)
	if got := mussLesen[Rohblatt](t, db, ctx, b.ID); !reflect.DeepEqual(got, want) {
		t.Errorf("gelesen %#v, erwartet %#v", got, want)
	}
}

// Auszüge ohne "bytes" bleiben lesbar, fremde Namen darin werden übergangen.
func TestBytesImAuszugGeltenNurFuerTextfelder(t *testing.T) {
	t.Parallel()
	db, _, _ := sonderDB(t)
	texte := map[string][]byte{"OptAlt": []byte("a\xffb"), "Gibtsnicht": {1}, "ID": {0xff}}
	for name, bytes := range map[string]map[string][]byte{"ohne": nil, "mit": texte} {
		rv, err := decodeImportRow(db.reg.byName["Rohblatt"], importRecord{Data: json.RawMessage(`{"Alt":"x"}`), Bytes: bytes})
		mussOk(t, err)
		got := rv.Interface().(Rohblatt)
		if got.Alt != "x" || !got.ID.IsZero() || (got.OptAlt != nil) != (bytes != nil) {
			t.Errorf("%s: %#v", name, got)
		}
	}
}

func TestSuchwertTrenntVerschiedeneBytes(t *testing.T) {
	t.Parallel()
	db, _, ctx := sonderDB(t)
	mussOk(t, Repo[Sonderblatt](db).Insert(ctx, &Sonderblatt{Suche: "x\xffy"}))
	if n, err := Query[Sonderblatt](db, ctx).Where(Eq("Suche", "x\xfey")).Count(); err != nil || n != 0 {
		t.Errorf("Treffer %d (%v), erwartet keinen", n, err)
	}
}

// Für gültigen Text bleibt der Suchwert, wie ihn ältere Versionen gerechnet haben; aus
// ungültigem entsteht ihre Form, wenn man ihn noch einmal kleinschreibt.
func TestSuchwertNormalisierungBleibtZumBestandPassend(t *testing.T) {
	t.Parallel()
	bisher := func(s string) string { return strings.ToLower(strings.TrimSpace(s)) }
	texte := []string{" ÄRGER \t", "İSTANBUL", "ǅ ǈ", "ΣΊΣΥΦΟΣ", "\u00a0Nbsp\u2028", "\ufffdA"}
	for r := range unicode.MaxRune + 1 {
		texte = append(texte, " A"+string(r)+"Z ")
	}
	for _, text := range texte {
		if got := normalizeLookup(text); got != bisher(text) {
			t.Fatalf("%q: %q, bisher %q", text, got, bisher(text))
		}
	}
	for text, want := range map[string]string{
		"X\xffY": "x\xffy", " Ä\xc3 ": "ä\xc3", "\xed\xa0\x80A": "\xed\xa0\x80a", "A\xff\xfe": "a\xff\xfe",
	} {
		got := normalizeLookup(text)
		if got != want || strings.ToLower(got) != bisher(text) {
			t.Errorf("%q: %q, erwartet %q", text, got, want)
		}
	}
}

// alteForm setzt die Suchwerte der Zeile so, wie ältere Versionen sie für "x\xffy" gerechnet haben.
func alteForm(t *testing.T, db *DB, id ID, wert func(spalte string) ([]byte, error)) {
	t.Helper()
	for _, spalte := range []string{"mail", "alias"} {
		alt, err := wert(spalte)
		mussOk(t, err)
		setzeSpalte(t, db, "abo", spalte+"_lookup", id, alt)
	}
}

func TestSuchwertAlterFormBleibtAuffindbar(t *testing.T) {
	t.Parallel()
	db := aboStart(t, newTestStore(t), StaticKey(testKey(1)))
	alt := &Abo{Owner: "alt", Mail: "x\xffy", Alias: "x\xffy"}
	mussEinfuegen(t, db, einzeln, alt)
	alteForm(t, db, alt.ID, func(spalte string) ([]byte, error) {
		return db.keyedIndex(db.reg.byName["Abo"].cell(SingleTenant, alt.ID.String()), spalte, "x\ufffdy")
	})

	erwarteTreffer(t, db, Eq("Mail", "X\xffY"), "alt")
	erwarteTreffer(t, db, In("Alias", "x\xffy"), "alt")
	erwarteTreffer(t, db, Ne("Mail", "x\xffy"))
	repo := Repo[Abo](db)
	erwarteDublette(t, repo.Insert(einzeln, &Abo{Owner: "neu", Mail: "x\xffy"}))
	zweit := &Abo{Owner: "zweit", Mail: "a@b"}
	mussEinfuegen(t, db, einzeln, zweit)
	_, err := repo.Query(einzeln).Where(Eq("ID", zweit.ID)).UpdateSet(Set("Mail", "x\xffy"))
	erwarteDublette(t, err)
	zweit.Mail = "x\xffy"
	erwarteDublette(t, repo.Update(einzeln, zweit))
	// Die eigene Zeile bleibt änderbar und bekommt dabei den neuen Suchwert.
	alt.Owner = "geändert"
	mussOk(t, repo.Update(einzeln, alt))
	erwarteTreffer(t, db, Eq("Mail", "x\xffy"), "geändert")
	erwarteTreffer(t, db, Eq("Mail", "x\xfey"))
}

// Neben einer älteren Instanz liegen auch Suchwerte ohne eigenen Indexschlüssel vor.
func TestSuchwertAlterFormOhneIndexschluessel(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := aboStart(t, store, StaticKey(testKey(1)))
	alteInstanz(t, db)
	mussOk(t, db.Close())
	db = aboStart(t, store, StaticKey(testKey(1)))
	alt := &Abo{Owner: "alt", Mail: "x\xffy", Alias: "x\xffy"}
	mussEinfuegen(t, db, einzeln, alt)
	alteForm(t, db, alt.ID, func(string) ([]byte, error) { return altwert(testKey(1), "x\ufffdy"), nil })

	erwarteTreffer(t, db, Eq("Mail", "x\xffy"), "alt")
	erwarteDublette(t, Repo[Abo](db).Insert(einzeln, &Abo{Owner: "neu", Mail: "x\xffy"}))
}

func TestZeigerWerteSindAbfragbar(t *testing.T) {
	t.Parallel()
	db, _, ctx := sonderDB(t)
	var nichts []byte
	geschrieben := &Sonderblatt{OptZeit: &time.Time{}, OptZiel: &ID{}, OptBytes: &nichts}
	mussOk(t, Repo[Sonderblatt](db).Insert(ctx, geschrieben))
	for feld, wert := range map[string]any{"OptZeit": &time.Time{}, "OptZiel": &ID{}, "OptBytes": &nichts} {
		for name, fall := range map[string]struct {
			c    Cond
			want int64
		}{"Eq": {Eq(feld, wert), 1}, "Ne": {Ne(feld, wert), 0}, "In": {In(feld, wert), 1}} {
			if n, err := Query[Sonderblatt](db, ctx).Where(fall.c).Count(); err != nil || n != fall.want {
				t.Errorf("%s %s: %d Treffer (%v), erwartet %d", name, feld, n, err, fall.want)
			}
		}
	}
}

// Nur Gleichheit fragt nach NULL: Ein Vergleich rechnet mit dem Wert selbst, und Felder
// mit NOT NULL speichern ihn als Wert.
func TestLeerwerteInBedingungen(t *testing.T) {
	t.Parallel()
	db, _, ctx := sonderDB(t)
	jetzt, ziel := time.Now(), NewID()
	var ohne ID
	var nichts []byte
	mussOk(t, Repo[Sonderblatt](db).Insert(ctx, &Sonderblatt{}))
	mussOk(t, Repo[Sonderblatt](db).Insert(ctx,
		&Sonderblatt{Zeit: jetzt, OptZeit: &jetzt, Ziel: ziel, OptZiel: &ziel, Bytes: []byte{1}}))
	for name, fall := range map[string]struct {
		c    Cond
		want int64
	}{
		"Eq Zeit":           {Eq("OptZeit", time.Time{}), 1},
		"Ne ID":             {Ne("OptZiel", ohne), 1},
		"Eq Bytes":          {Eq("OptBytes", nichts), 2},
		"In mit Wert":       {In("OptZeit", time.Time{}, jetzt), 2},
		"Gt leere Zeit":     {Gt("OptZeit", time.Time{}), 1},
		"Gte leere ID":      {Gte("OptZiel", ohne), 1},
		"Lte leere Zeit":    {Lte("OptZeit", time.Time{}), 0},
		"Eq Zeit NOT NULL":  {Eq("Zeit", time.Time{}), 1},
		"Eq ID NOT NULL":    {Eq("Ziel", ohne), 1},
		"Eq Bytes NOT NULL": {Eq("Bytes", nichts), 1},
		"In ID NOT NULL":    {In("Ziel", ohne, ziel), 2},
		"Ne Bytes NOT NULL": {Ne("Bytes", nichts), 1},
	} {
		if n, err := Query[Sonderblatt](db, ctx).Where(fall.c).Count(); err != nil || n != fall.want {
			t.Errorf("%s: %d Treffer (%v), erwartet %d", name, n, err, fall.want)
		}
	}
}

func TestLeereBytesImZeigerUeberstehenExport(t *testing.T) {
	t.Parallel()
	db, tenant, ctx := sonderDB(t)
	b := &Sonderblatt{OptBytes: &[]byte{}}
	mussOk(t, Repo[Sonderblatt](db).Insert(ctx, b))
	geheim := &Rohblatt{Dunkel: &[]byte{}}
	mussOk(t, Repo[Rohblatt](db).Insert(ctx, geheim))
	pruefe := func(wann string) {
		offen := mussLesen[Sonderblatt](t, db, ctx, b.ID).OptBytes
		dunkel := mussLesen[Rohblatt](t, db, ctx, geheim.ID).Dunkel
		for name, got := range map[string]*[]byte{"offen": offen, "verschlüsselt": dunkel} {
			if got == nil || *got == nil || len(*got) != 0 {
				t.Errorf("%s %s: gelesen %#v, erwartet leere Bytes", wann, name, got)
			}
		}
	}
	pruefe("vor dem Export")
	exportUndImport(t, db, tenant)
	pruefe("nach dem Import")
}

// JSON schreibt Zonen nur auf Minuten genau, der Zeitpunkt verschöbe sich.
func TestZeitMitSekundenZoneInJsonWirdAbgelehnt(t *testing.T) {
	t.Parallel()
	db, _, ctx := sonderDB(t)
	at := time.Date(1890, 6, 1, 12, 0, 0, 0, time.FixedZone("z", 53*60+28))
	for name, b := range map[string]*Sonderblatt{
		"freies Feld":     {Frei: at},
		"Zeiger":          {Frei: &at},
		"tief im Gebilde": {Form: Sonderform{Tief: []any{map[string]any{"am": at}}}},
	} {
		if err := Repo[Sonderblatt](db).Insert(ctx, b); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s: %v, erwartet ErrInvalidValue", name, err)
		}
	}
	if _, err := New[Sonderakte](db).Append(ctx, Vermerkt{Am: at}); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("Payload: %v, erwartet ErrInvalidValue", err)
	}
	if _, err := New[Sonderakte](db).Append(ctx, Vermerkt{Am: at.UTC()}); err != nil {
		t.Errorf("Payload in UTC: %v", err)
	}
}

// UpdateSet liest JSON-Text und Werte anderen Typs in den Typ des Felds, beides
// ersetzte dabei ungültige Bytes.
func TestUpdateSetLehntUngueltigesUTF8Ab(t *testing.T) {
	t.Parallel()
	db, _, ctx := sonderDB(t)
	b := &Sonderblatt{Liste: []string{"bleibt"}}
	mussOk(t, Repo[Sonderblatt](db).Insert(ctx, b))
	for name, wert := range map[string]any{
		"Text":          "[\"a\xffb\"]",
		"Bytes":         []byte("[\"a\xffb\"]"),
		"anderer Typ":   []any{"a\xffb"},
		"Feldtyp":       []string{"a\xffb"},
		"Zeiger darauf": &[]string{"a\xffb"},
	} {
		_, err := Query[Sonderblatt](db, ctx).Where(Eq("ID", b.ID)).UpdateSet(Set("Liste", wert))
		if !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s: %v, erwartet ErrInvalidValue", name, err)
		}
	}
	if got := mussLesen[Sonderblatt](t, db, ctx, b.ID); !reflect.DeepEqual(got.Liste, b.Liste) {
		t.Errorf("gelesen %q", got.Liste)
	}
}

type selbstGeschrieben struct {
	Am    time.Time
	innen string
}

func (s selbstGeschrieben) MarshalJSON() ([]byte, error) { return []byte(`"\ufffd"`), nil }

type nurAlsZeiger struct{ Text string }

func (*nurAlsZeiger) MarshalJSON() ([]byte, error) { return []byte(`"\ufffd"`), nil }

type alsText struct{ text string }

func (a alsText) MarshalText() ([]byte, error) { return []byte(a.text), nil }

type verdeckt struct{ Innen string }

// Geprüft wird nur, was encoding/json selbst aus dem Wert schreibt.
func TestJsonVerlustWirdNurImGeschriebenenGesucht(t *testing.T) {
	t.Parallel()
	const schlecht = "a\xffb"
	at := time.Date(1890, 6, 1, 12, 0, 0, 0, time.FixedZone("z", 53*60+28))
	for name, fall := range map[string]struct {
		wert    any
		verlust bool
	}{
		"echtes Ersatzzeichen": {"a\ufffdb", false},
		"nicht exportiert":     {struct{ a, B string }{a: schlecht}, false},
		"ausgenommen": {struct {
			A string `json:"-"`
		}{schlecht}, false},
		"Feld namens Strich": {struct {
			A string `json:"-,"` //nolint:staticcheck // das Feld heißt wirklich "-"
		}{schlecht}, true},
		"eingebettet":            {struct{ verdeckt }{verdeckt{schlecht}}, true},
		"eingebetteter Zeiger":   {struct{ *verdeckt }{&verdeckt{schlecht}}, true},
		"eigene Form":            {selbstGeschrieben{Am: at, innen: schlecht}, false},
		"Zeiger auf eigene Form": {&selbstGeschrieben{Am: at}, false},
		"Methode am Zeiger":      {&nurAlsZeiger{schlecht}, false},
		"Methode nicht genutzt":  {nurAlsZeiger{schlecht}, true},
		"Methode am Element":     {[]nurAlsZeiger{{schlecht}}, false},
		"Textform":               {alsText{schlecht}, false},
		"Bytes":                  {[]byte(schlecht), false},
		"Feld von Feldern":       {[2]string{"a", schlecht}, true},
		"Schlüssel mit Textform": {map[alsText]int{{"a"}: 1}, false},
		"Textschlüssel":          {map[Farbton]int{schlecht: 1}, true},
		"Zeit":                   {at, true},
		"Zeit hinter Zeiger":     {&at, true},
		"leerer Zeiger":          {(*time.Time)(nil), false},
		"nichts":                 {nil, false},
	} {
		if got := alteredByJSON(reflect.ValueOf(fall.wert)); (got != "") != fall.verlust {
			t.Errorf("%s: %q, erwartet Verlust %v", name, got, fall.verlust)
		}
	}
}

// SQLite speichert in Zahlenspalten kein Vorzeichen an der Null, deshalb schreibt kein
// Backend eines.
func TestMinusNullWirdOhneVorzeichenGespeichert(t *testing.T) {
	t.Parallel()
	db, _, ctx := sonderDB(t)
	repo := Repo[Sonderblatt](db)
	null := math.Copysign(0, -1)
	b := &Sonderblatt{Float32: float32(null), Float64: null, OptFloat: &null}
	mussOk(t, repo.Insert(ctx, b))
	pruefe := func(weg string) {
		got := mussLesen[Sonderblatt](t, db, ctx, b.ID)
		for name, x := range map[string]float64{"Float32": float64(got.Float32), "Float64": got.Float64, "OptFloat": *got.OptFloat} {
			if x != 0 || math.Signbit(x) {
				t.Errorf("%s %s: gelesen %v, erwartet 0", weg, name, x)
			}
		}
	}
	pruefe("Insert")
	_, err := repo.Query(ctx).Where(Eq("ID", b.ID)).UpdateSet(Set("Float64", null))
	mussOk(t, err)
	pruefe("UpdateSet")
}
