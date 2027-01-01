package orm

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Blind-Index für encrypted,lookup-Felder: neben der Ciphertext-Spalte
// pflegt die Engine eine deterministische Index-Spalte (HMAC-SHA-256 über
// den normalisierten Klartext). Gleichheits-Queries und unique laufen über
// diese Spalte — der Klartext bleibt der DB verborgen, gleiche Werte
// erzeugen aber gleiche Indizes (das ist der bewusste Trade-off eines
// Blind-Index: Gleichheits-Muster sind sichtbar, Werte nicht).
//
// Gerechnet wird mit einem eigenen Indexschlüssel (lookup_key.go), sodass ein
// Wechsel des Hauptschlüssels nichts ändert, und über Tabelle, Spalte und
// Tenant, sodass gleiche Werte an verschiedenen Stellen verschieden aussehen.
//
// Ältere Versionen leiteten den Schlüssel aus dem Hauptschlüssel ab. Bis der
// Bestand umgestellt ist (lookup_convert.go), wird in beiden Formaten gesucht.

const lookupSuffix = "_lookup"

// lookupInfo ist die HKDF-Ableitungs-Kennung des alten Index-Schlüssels.
const lookupInfo = "ormpp-lookup-index-v1"

// Ein Suchwert mit eigenem Indexschlüssel trägt eine Kennung vor dem HMAC; der
// alte ist nur der HMAC, also ein Byte kürzer.
const (
	keyedIndexVersion = 0x02
	legacyIndexSize   = sha256.Size
	keyedIndexSize    = 1 + sha256.Size
)

func (f *field) lookupColumn() string { return f.column + lookupSuffix }

// normalizeLookup ist die dokumentierte Vorgabe für string-lookup-Felder:
// Gleichheit gilt case-insensitiv und ohne Randleerraum. Ungültige Bytes bleiben,
// wie sie sind: strings.ToLower machte aus jedem dasselbe Zeichen.
func normalizeLookup(s string) string {
	s = strings.TrimSpace(s)
	if utf8.ValidString(s) {
		return strings.ToLower(s)
	}
	var b strings.Builder
	for len(s) > 0 {
		r, size := utf8.DecodeRuneInString(s)
		if r == utf8.RuneError && size == 1 {
			b.WriteByte(s[0])
		} else {
			b.WriteRune(unicode.ToLower(r))
		}
		s = s[size:]
	}
	return b.String()
}

// lookupForms sind die Formen, in denen ein normalisierter Wert indiziert sein kann:
// Bestand älterer Versionen hat U+FFFD an der Stelle jedes ungültigen Bytes.
func lookupForms(norm string) []string {
	if utf8.ValidString(norm) {
		return []string{norm}
	}
	return []string{norm, strings.ToLower(norm)}
}

// deriveKey: HKDF-SHA-256 (RFC 5869, ein Block) mit leerem Salt —
// Extract: PRK = HMAC(0^32, key), Expand: OKM = HMAC(PRK, info || 0x01).
func deriveKey(key []byte, info string) []byte {
	extract := hmac.New(sha256.New, make([]byte, sha256.Size))
	extract.Write(key)
	expand := hmac.New(sha256.New, extract.Sum(nil))
	expand.Write([]byte(info))
	expand.Write([]byte{0x01})
	return expand.Sum(nil)
}

// keyedIndex ist der Suchwert im neuen Format.
func (d *DB) keyedIndex(cell cellRef, column, norm string) ([]byte, error) {
	key := d.lookup.key.Load()
	if key == nil {
		return nil, fmt.Errorf("orm: Indexschlüssel nicht geladen — zuerst Migrate aufrufen")
	}
	mac := hmac.New(sha256.New, *key)
	var in []byte
	for _, part := range []string{cell.table, column, cell.tenant, norm} {
		in = binary.BigEndian.AppendUint32(in, uint32(len(part)))
		in = append(in, part...)
	}
	mac.Write(in)
	return mac.Sum([]byte{keyedIndexVersion}), nil
}

// legacyKey leitet den alten Index-Schlüssel aus dem aktuellen Hauptschlüssel
// ab und merkt ihn: Nach einem Wechsel im Betrieb bleibt Bestand auffindbar.
func (d *DB) legacyKey() ([]byte, error) {
	_, master, err := d.opts.keys.CurrentKey()
	if err != nil {
		return nil, err
	}
	if key, ok := d.lookup.legacy.Load(string(master)); ok {
		return key.([]byte), nil
	}
	key, _ := d.lookup.legacy.LoadOrStore(string(master), deriveKey(master, lookupInfo))
	return key.([]byte), nil
}

func legacyIndex(key []byte, norm string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(norm))
	return mac.Sum(nil)
}

// lookupValue ist der Suchwert, den diese Instanz für cell schreibt. Leere
// (normalisierte) Werte liefern nil — die Index-Spalte wird NULL und kollidiert
// per SQL-Semantik nie (wie ein leeres unique-Feld).
func (d *DB) lookupValue(cell cellRef, f *field, plain string) (any, error) {
	norm := normalizeLookup(plain)
	if norm == "" {
		return nil, nil
	}
	if d.format.Load() >= formatWritesLookupKey {
		return d.keyedIndex(cell, f.column, norm)
	}
	key, err := d.legacyKey()
	if err != nil {
		return nil, err
	}
	return legacyIndex(key, norm), nil
}

// searchesBoth: Solange der Bestand nicht umgestellt ist oder eine ältere
// Instanz lebt, kann ein Wert in beiden Formaten vorliegen.
func (d *DB) searchesBoth(m *model) bool {
	if len(m.lookups) == 0 {
		return false
	}
	_, settled := d.lookup.settled.Load(m)
	return !settled || d.format.Load() < formatWritesLookupKey
}

// searchValues sind die Werte, unter denen plain in der Index-Spalte liegen
// kann: zuerst immer der neue. Leer bei leerem Wert.
func (d *DB) searchValues(m *model, cell cellRef, f *field, plain string) ([]any, error) {
	norm := normalizeLookup(plain)
	if norm == "" {
		return nil, nil
	}
	forms := lookupForms(norm)
	var values []any
	for _, form := range forms {
		keyed, err := d.keyedIndex(cell, f.column, form)
		if err != nil {
			return nil, err
		}
		values = append(values, keyed)
	}
	if !d.searchesBoth(m) {
		return values, nil
	}
	if _, err := d.legacyKey(); err != nil {
		return nil, err
	}
	d.lookup.legacy.Range(func(_, key any) bool {
		for _, form := range forms {
			values = append(values, legacyIndex(key.([]byte), form))
		}
		return true
	})
	return values, nil
}

// encodeLookup erzeugt den Index-Spaltenwert aus dem Struct-Feldwert
// (Pointer-nil → NULL, sonst Hash des Klartexts).
func encodeLookup(d *DB, cell cellRef, f *field, v reflect.Value) (any, error) {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil, nil
		}
		v = v.Elem()
	}
	return d.lookupValue(cell, f, v.String())
}

// lookupText liest einen Suchwert; nil und nil-Zeiger gelten als leer, wie beim Speichern.
func lookupText(v any) (string, bool) {
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return "", true
		}
		v = rv.Elem().Interface()
	}
	if v == nil {
		return "", true
	}
	s, ok := v.(string)
	return s, ok
}

// lookupQueryValues liefert die Suchwerte zu einem Query-Parameter.
func lookupQueryValues(d *DB, m *model, cell cellRef, f *field, v any) ([]any, error) {
	s, ok := lookupText(v)
	if !ok {
		return nil, fmt.Errorf("orm: %s.%s: lookup-Vergleich braucht einen string, nicht %T", m.name, f.name, v)
	}
	return d.searchValues(m, cell, f, s)
}

// matchSQL ist "Spalte = Wert" bzw. "<>", bei mehreren Werten "IN" bzw. "NOT IN".
func matchSQL(col, cmp string, values []any) string {
	if len(values) == 1 {
		return fmt.Sprintf("%q %s ?", col, cmp)
	}
	in := "IN"
	if cmp == "<>" {
		in = "NOT IN"
	}
	return fmt.Sprintf("%q %s (%s)", col, in, strings.TrimSuffix(strings.Repeat("?, ", len(values)), ", "))
}

// lookupProbe sind die in einer Abfrage gesuchten Werte eines Suchfelds.
type lookupProbe struct {
	f    *field
	want map[string]bool // gesuchte Index-Werte
}

// lookupProbes sammelt die gesuchten Felder und Werte aller Bedingungen, gleich wie sie verknüpft sind.
func lookupProbes(d *DB, m *model, cell cellRef, conds []Cond) ([]*lookupProbe, error) {
	var probes []*lookupProbe
	var walk func(c Cond) error
	walk = func(c Cond) error {
		for _, child := range c.children {
			if err := walk(child); err != nil {
				return err
			}
		}
		f := m.fieldByName(c.field)
		if f == nil || !f.lookup {
			return nil
		}
		at := slices.IndexFunc(probes, func(p *lookupProbe) bool { return p.f == f })
		if at < 0 {
			at, probes = len(probes), append(probes, &lookupProbe{f: f, want: map[string]bool{}})
		}
		values := c.values
		switch c.op {
		case "cmp":
			values = []any{c.value}
		case "null", "notnull":
			values = nil
		}
		return probes[at].add(d, m, cell, values)
	}
	for _, c := range conds {
		if err := walk(c); err != nil {
			return nil, err
		}
	}
	return probes, nil
}

func (p *lookupProbe) add(d *DB, m *model, cell cellRef, values []any) error {
	for _, v := range values {
		text, _ := lookupText(v)
		indexes, err := d.searchValues(m, cell, p.f, text)
		if err != nil {
			return err
		}
		for _, index := range indexes {
			p.want[string(index.([]byte))] = true
		}
	}
	return nil
}

// consistent: Ein Suchwert muss zum Wert seiner Zeile gehören; NULL heißt, dass sie noch keinen hat.
func (p *lookupProbe) consistent(d *DB, m *model, cell cellRef, norm string, index any) (bool, error) {
	raw, _ := rawBytes(index)
	switch {
	case raw == nil:
		return true, nil
	case norm == "":
		return false, nil
	case len(raw) == keyedIndexSize && raw[0] == keyedIndexVersion:
		for _, form := range lookupForms(norm) {
			if want, err := d.keyedIndex(cell, p.f.column, form); err != nil || bytes.Equal(raw, want) {
				return err == nil, err
			}
		}
		return false, nil
	case len(raw) == legacyIndexSize:
		return p.consistentLegacy(d, m, norm, raw)
	}
	return false, nil
}

// consistentLegacy: Alte Suchwerte nennen ihren Schlüssel nicht. Während der Umstellung kann er
// unbekannt sein, dann lassen sich nur die gesuchten zuordnen.
func (p *lookupProbe) consistentLegacy(d *DB, m *model, norm string, raw []byte) (bool, error) {
	if _, err := d.legacyKey(); err != nil {
		return false, err
	}
	known := false
	d.lookup.legacy.Range(func(_, key any) bool {
		known = slices.ContainsFunc(lookupForms(norm), func(form string) bool {
			return bytes.Equal(raw, legacyIndex(key.([]byte), form))
		})
		return !known
	})
	_, sought := p.want[string(raw)]
	return known || !sought && d.searchesBoth(m), nil
}

// lookupNorm ist der normalisierte Wert eines gelesenen Suchfelds; nil gilt als leer.
func lookupNorm(rv reflect.Value) string {
	v := reflect.Indirect(rv)
	if !v.IsValid() {
		return ""
	}
	return normalizeLookup(v.String())
}

// seeksEmpty: Kann c eine Zeile treffen, weil ihr der Suchwert von name fehlt?
func seeksEmpty(c Cond, name string, negated bool) bool {
	if c.op == "not" {
		negated = !negated
	}
	if slices.ContainsFunc(c.children, func(child Cond) bool { return seeksEmpty(child, name, negated) }) {
		return true
	}
	if c.field != name {
		return false
	}
	switch c.op {
	case "null":
		return !negated
	case "notnull":
		return negated
	case "in":
		return !negated && slices.ContainsFunc(c.values, emptySearch)
	}
	return emptySearch(c.value) && (c.cmp == "=") != negated
}

// emptySearch: nil und "" suchen das leere Feld.
func emptySearch(v any) bool {
	text, ok := lookupText(v)
	return ok && text == ""
}

// blankSearch: ein Suchwert, der nicht leer ist, dem aber nach dem Normalisieren nichts bleibt.
func blankSearch(text string) bool { return text != "" && normalizeLookup(text) == "" }

// lookupMismatch: Der Suchindex ist nicht an seine Zeile gebunden, der Wert schon.
func lookupMismatch(m *model, id string) error {
	return fmt.Errorf("orm: %s (%s): Suchindex passt nicht zum verschlüsselten Wert — Zeile wurde außerhalb von ORM++ verändert", m.name, id)
}
