package orm

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Normalform eines Werts für den Verifizierungshash. Sie ist für den kodierten
// Treiberwert und den gelesenen Rohwert aller Backends gleich; nur NaN zählt,
// wo die Datenbank es speichert. Die Fehler nennen bewusst keine Werte.
const (
	formEmpty byte = iota // NULL; bei []byte und JSON auch leer
	formBytes             // Text, ID, Zeit, []byte, Ciphertext
	formInt               // Bool, Int, Uint
	formFloat
	formJSON
	formNaN
)

// maxExponent hält die Rechnung mit Exponenten von JSON-Zahlen überlauffrei.
const maxExponent = 1 << 40

var (
	errValueType = errors.New("der Wert passt nicht zum Feldtyp")
	errKind      = errors.New("der Feldtyp wird von Verified nicht unterstützt")
)

// appendStored ergänzt appendForm um das, was nur an der Speicherform eines
// Werts zu erkennen ist.
func appendStored(out []byte, col *macCol, raw any, keepsNaN bool) ([]byte, error) {
	if _, binary := raw.([]byte); binary && col.textOnly {
		return nil, errValueType // SQL vergleicht Binärwerte anders als Text
	}
	if x, ok := raw.(float64); ok && col.kind == dFloat && keepsNaN && math.IsNaN(x) {
		return append(out, formNaN), nil
	}
	return appendForm(out, col.kind, raw)
}

func appendForm(out []byte, kind decKind, raw any) ([]byte, error) {
	if raw == nil {
		return append(out, formEmpty), nil
	}
	switch kind {
	case dString, dID, dTime, dBytes:
		return appendBytesForm(out, kind, raw)
	case dBool, dInt, dUint:
		n, ok := rawInt(raw)
		if !ok {
			return nil, errValueType
		}
		return binary.BigEndian.AppendUint64(append(out, formInt), uint64(n)), nil
	case dFloat:
		return appendFloatForm(out, raw)
	case dJSON:
		return appendJSONForm(out, raw)
	default:
		return nil, errKind
	}
}

// zeroForm ist die Normalform von zeroDefault.
func zeroForm(kind decKind) []byte {
	switch kind {
	case dBool, dInt, dUint:
		return append([]byte{formInt}, make([]byte, 8)...)
	case dFloat:
		return append([]byte{formFloat}, make([]byte, 8)...)
	case dString, dID, dTime:
		return append([]byte{formBytes}, zeroStored(kind)...)
	}
	return []byte{formEmpty}
}

func appendBytesForm(out []byte, kind decKind, raw any) ([]byte, error) {
	b, ok := rawBytes(raw)
	if !ok {
		return nil, errValueType
	}
	if len(b) == 0 && kind == dBytes {
		return append(out, formEmpty), nil // nil und leer speichern die Treiber verschieden
	}
	out = append(out, formBytes)
	if kind == dTime {
		// Feste Breite: die Umstellung alter Zeiten ändert den Hash nicht.
		if t, ok := writtenTime(string(b)); ok {
			return t.AppendFormat(out, timeFormat), nil
		}
	}
	return append(out, b...), nil
}

// writtenTime erkennt, was ORM++ schreibt: timeFormat oder, aus älteren Ständen,
// ohne Nullen am Ende. Alles andere bleibt roh, denn SQL vergleicht den Text.
func writtenTime(s string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339Nano, s)
	written := err == nil && strings.HasSuffix(s, "Z") &&
		(s == t.Format(timeFormat) || s == t.Format(time.RFC3339Nano))
	return t, written
}

func appendFloatForm(out []byte, raw any) ([]byte, error) {
	var x float64
	switch v := raw.(type) {
	case float64:
		x = v
	case int64:
		x = float64(v)
	default:
		return nil, errValueType
	}
	if math.IsNaN(x) {
		return append(out, formEmpty), nil // wie NULL, siehe appendStored
	}
	if x == 0 {
		x = 0 // -0 wie 0
	}
	return binary.BigEndian.AppendUint64(append(out, formFloat), math.Float64bits(x)), nil
}

// appendJSONForm normalisiert, weil PostgreSQL JSONB umordnet und Zahlen
// ausschreibt.
func appendJSONForm(out []byte, raw any) ([]byte, error) {
	b, ok := rawBytes(raw)
	if !ok {
		return nil, errValueType
	}
	if len(b) == 0 {
		return append(out, formEmpty), nil
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, errValueType
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errValueType
	}
	// Doppelte Schlüssel führt encoding/json beim Lesen in Structs zusammen:
	// ein vorangestelltes Paar änderte den Wert, ohne die Normalform zu ändern.
	if textMembers(b) != decodedMembers(v) {
		return nil, errValueType
	}
	if v == nil {
		return append(out, formEmpty), nil
	}
	return appendJSONValue(append(out, formJSON), v)
}

// textMembers zählt die Schlüssel-Wert-Paare im Text: in gültigem JSON steht
// ':' außerhalb von Strings nur dort.
func textMembers(b []byte) (n int) {
	inString := false
	for i := 0; i < len(b); i++ {
		switch {
		case inString && b[i] == '\\':
			i++
		case b[i] == '"':
			inString = !inString
		case !inString && b[i] == ':':
			n++
		}
	}
	return n
}

// decodedMembers zählt die Paare, die nach dem Dekodieren übrig sind.
func decodedMembers(v any) (n int) {
	switch x := v.(type) {
	case []any:
		for _, e := range x {
			n += decodedMembers(e)
		}
	case map[string]any:
		n = len(x)
		for _, e := range x {
			n += decodedMembers(e)
		}
	}
	return n
}

func appendJSONValue(out []byte, v any) ([]byte, error) {
	switch x := v.(type) {
	case nil:
		return append(out, 'n'), nil
	case bool:
		if x {
			return append(out, 't'), nil
		}
		return append(out, 'f'), nil
	case string:
		return appendLP(append(out, 's'), x), nil
	case json.Number:
		n, err := canonicalNumber(string(x))
		if err != nil {
			return nil, err
		}
		return appendLP(append(out, 'd'), n), nil
	case []any:
		return appendJSONArray(out, x)
	case map[string]any:
		return appendJSONObject(out, x)
	}
	return nil, errValueType
}

func appendJSONArray(out []byte, values []any) ([]byte, error) {
	out = binary.BigEndian.AppendUint32(append(out, 'a'), uint32(len(values)))
	var err error
	for _, v := range values {
		if out, err = appendJSONValue(out, v); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func appendJSONObject(out []byte, object map[string]any) ([]byte, error) {
	out = binary.BigEndian.AppendUint32(append(out, 'o'), uint32(len(object)))
	var err error
	for _, k := range slices.Sorted(maps.Keys(object)) {
		if out, err = appendJSONValue(appendLP(out, k), object[k]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// canonicalNumber schreibt eine JSON-Zahl als Vorzeichen, Ziffern ohne
// Rand-Nullen und Exponent — ohne sie auszuschreiben.
func canonicalNumber(s string) (string, error) {
	sign := ""
	if rest, ok := strings.CutPrefix(s, "-"); ok {
		sign, s = "-", rest
	}
	mantissa, expText := s, "0"
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		mantissa, expText = s[:i], s[i+1:]
	}
	exp, err := strconv.ParseInt(expText, 10, 64)
	if err != nil || exp > maxExponent || exp < -maxExponent {
		return "", errValueType
	}
	whole, frac, _ := strings.Cut(mantissa, ".")
	digits := strings.TrimLeft(whole+frac, "0")
	trimmed := strings.TrimRight(digits, "0")
	if trimmed == "" {
		return "0", nil
	}
	exp += int64(len(digits)-len(trimmed)) - int64(len(frac))
	return sign + trimmed + "e" + strconv.FormatInt(exp, 10), nil
}
