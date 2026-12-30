package orm

import (
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// Blind-Index für encrypted,lookup-Felder: neben der Ciphertext-Spalte
// pflegt die Engine eine deterministische Index-Spalte (HMAC-SHA-256 über
// den normalisierten Klartext). Gleichheits-Queries und unique laufen über
// diese Spalte — der Klartext bleibt der DB verborgen, gleiche Werte
// erzeugen aber gleiche Indizes (das ist der bewusste Trade-off eines
// Blind-Index: Gleichheits-Muster sind sichtbar, Werte nicht).
//
// Der Index-Schlüssel wird per HKDF-SHA-256 mit fester Ableitungs-Kennung
// aus dem AKTUELLEN Hauptschlüssel abgeleitet. Bei Schlüsselrotation gilt
// die Lazy-Strategie der Ciphertexte: Bestandszeilen behalten ihren alten
// Index, bis sie neu geschrieben werden — bis dahin findet eine
// Gleichheits-Query (die mit dem aktuellen Schlüssel hasht) sie nicht.
// tenants.Import berechnet Indizes grundsätzlich neu (abgeleitete Daten).

const lookupSuffix = "_lookup"

// lookupInfo ist die feste HKDF-Ableitungs-Kennung des Index-Schlüssels.
const lookupInfo = "ormpp-lookup-index-v1"

func (f *field) lookupColumn() string { return f.column + lookupSuffix }

// normalizeLookup ist die dokumentierte Vorgabe für string-lookup-Felder:
// Gleichheit gilt case-insensitiv und ohne Randleerraum.
func normalizeLookup(s string) string { return strings.ToLower(strings.TrimSpace(s)) }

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

// lookupIndexKey leitet den Index-Schlüssel aus dem aktuellen
// Hauptschlüssel ab, mit lookupInfo als Ableitungs-Kennung.
func lookupIndexKey(p KeyProvider) ([]byte, error) {
	if p == nil {
		return nil, fmt.Errorf("orm: lookup-Feld ohne Encryption-Provider")
	}
	_, key, err := p.CurrentKey()
	if err != nil {
		return nil, err
	}
	return deriveKey(key, lookupInfo), nil
}

// lookupHash berechnet den Index-Wert eines Klartexts. Leere (normalisierte)
// Werte liefern nil — die Index-Spalte wird NULL und kollidiert per
// SQL-Semantik nie (wie ein leeres unique-Feld).
func lookupHash(p KeyProvider, plain string) (any, error) {
	norm := normalizeLookup(plain)
	if norm == "" {
		return nil, nil
	}
	key, err := lookupIndexKey(p)
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(norm))
	return mac.Sum(nil), nil
}

// encodeLookup erzeugt den Index-Spaltenwert aus dem Struct-Feldwert
// (Pointer-nil → NULL, sonst Hash des Klartexts).
func encodeLookup(d *DB, f *field, v reflect.Value) (any, error) {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil, nil
		}
		v = v.Elem()
	}
	return lookupHash(d.opts.keys, v.String())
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

// lookupQueryValue hasht einen Query-Parameter für die Index-Spalte.
func lookupQueryValue(d *DB, m *model, f *field, v any) (any, error) {
	s, ok := lookupText(v)
	if !ok {
		return nil, fmt.Errorf("orm: %s.%s: lookup-Vergleich braucht einen string, nicht %T", m.name, f.name, v)
	}
	return lookupHash(d.opts.keys, s)
}

// lookupProbe sind die in einer Abfrage gesuchten Werte eines Suchfelds.
type lookupProbe struct {
	f    *field
	want map[string]string // Index-Wert → normalisierter Suchwert
}

// lookupProbes sammelt die gesuchten Werte aller Bedingungen, gleich wie sie verknüpft sind.
func lookupProbes(d *DB, m *model, conds []Cond) ([]*lookupProbe, error) {
	var probes []*lookupProbe
	var walk func(c Cond) error
	walk = func(c Cond) error {
		for _, child := range c.children {
			if err := walk(child); err != nil {
				return err
			}
		}
		f := m.fieldByName(c.field)
		if f == nil || !f.lookup || c.op != "cmp" && c.op != "in" {
			return nil
		}
		at := slices.IndexFunc(probes, func(p *lookupProbe) bool { return p.f == f })
		if at < 0 {
			at, probes = len(probes), append(probes, &lookupProbe{f: f, want: map[string]string{}})
		}
		values := c.values
		if c.op == "cmp" {
			values = []any{c.value}
		}
		return probes[at].add(d, values)
	}
	for _, c := range conds {
		if err := walk(c); err != nil {
			return nil, err
		}
	}
	return probes, nil
}

func (p *lookupProbe) add(d *DB, values []any) error {
	for _, v := range values {
		text, _ := lookupText(v)
		index, err := lookupHash(d.opts.keys, text)
		if err != nil {
			return err
		}
		if raw, ok := index.([]byte); ok {
			p.want[string(raw)] = normalizeLookup(text)
		}
	}
	return nil
}

// sought meldet, ob index für einen der gesuchten Werte steht.
func (p *lookupProbe) sought(index any) bool {
	raw, _ := rawBytes(index)
	_, ok := p.want[string(raw)]
	return ok
}

// fits: Trägt die Zeile den Index eines gesuchten Werts, muss ihr Klartext dieser
// Wert sein. Alte Indizes nach einem Schlüsselwechsel stehen für keinen.
func (p *lookupProbe) fits(rv reflect.Value, index any) bool {
	if !p.sought(index) {
		return true
	}
	raw, _ := rawBytes(index)
	have := reflect.Indirect(rv.FieldByIndex(p.f.index))
	return have.IsValid() && normalizeLookup(have.String()) == p.want[string(raw)]
}

// lookupMismatch: Der Suchindex ist nicht an seine Zeile gebunden, der Wert schon.
func lookupMismatch(m *model, id string) error {
	return fmt.Errorf("orm: %s (%s): Suchindex passt nicht zum verschlüsselten Wert — Zeile wurde außerhalb von ORM++ verändert", m.name, id)
}
