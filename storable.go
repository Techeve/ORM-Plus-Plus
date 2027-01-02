package orm

import (
	"bytes"
	"encoding"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	invalidText = "der Text ist kein gültiges UTF-8"
	zoneSeconds = "eine Zeitzone mit Sekunden lässt sich in JSON nicht darstellen, die Zeit vorher nach UTC wandeln"
)

// textProblem nennt, warum eine Textspalte s nicht auf jedem Backend aufnimmt.
func textProblem(s string) string {
	switch {
	case strings.IndexByte(s, 0) >= 0:
		return "Text mit NUL-Byte lässt sich nicht speichern"
	case !utf8.ValidString(s):
		return invalidText
	}
	return ""
}

// checkJSON prüft neues JSON der Anwendung, ehe es in ein json-Feld oder den
// Ereignis-Log geht. v ist der Go-Wert, aus dem es entstand.
func checkJSON(name string, data []byte, v reflect.Value) error {
	if err := checkEncodable(name, data); err != nil {
		return err
	}
	if err := checkUnaltered(name, data, v); err != nil || !mayRepeatMembers(v.Type()) {
		return err
	}
	return checkMembers(name, data)
}

var repeatsMembers, holdsTimes sync.Map // reflect.Type → bool

// mayRepeatMembers: encoding/json schreibt keinen Schlüssel doppelt. Das kann nur
// fertiges JSON darin, also ein eigener Marshaler oder ein Interface.
func mayRepeatMembers(t reflect.Type) bool { return knownByType(&repeatsMembers, t, holdsRawJSON) }

func mayHoldTime(t reflect.Type) bool { return knownByType(&holdsTimes, t, holdsTime) }

// knownByType merkt sich je Typ, was find über ihn herausfindet.
func knownByType(cache *sync.Map, t reflect.Type, find func(reflect.Type, map[reflect.Type]bool) bool) bool {
	if known, ok := cache.Load(t); ok {
		return known.(bool)
	}
	found := find(t, map[reflect.Type]bool{})
	cache.Store(t, found)
	return found
}

func holdsTime(t reflect.Type, seen map[reflect.Type]bool) bool {
	if t == timeType {
		return true
	}
	if seen[t] {
		return false
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Interface:
		return true
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		return holdsTime(t.Elem(), seen)
	case reflect.Struct:
		for i := range t.NumField() {
			if holdsTime(t.Field(i).Type, seen) {
				return true
			}
		}
	}
	return false
}

// checkUnaltered: encoding/json ersetzt ungültiges UTF-8 still durch U+FFFD und kürzt
// Zonen mit Sekunden auf Minuten. Nachgesehen wird nur, wo das geschehen sein kann.
func checkUnaltered(name string, data []byte, v reflect.Value) error {
	replaced := bytes.ContainsRune(data, utf8.RuneError) || bytes.Contains(data, []byte(`\ufffd`))
	if !replaced && !mayHoldTime(v.Type()) {
		return nil
	}
	// Wie Marshal: eine Kopie, deren Felder nicht adressierbar sind.
	if problem := alteredByJSON(reflect.ValueOf(v.Interface())); problem != "" {
		return fmt.Errorf("%w: %s: %s", ErrInvalidValue, name, problem)
	}
	return nil
}

// alteredByJSON nennt, was encoding/json an v verändert; "" wenn nichts.
func alteredByJSON(v reflect.Value) string {
	switch {
	case !v.IsValid():
		return ""
	case v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface:
		return alteredByJSON(v.Elem())
	case v.Type() == timeType:
		if _, offset := v.Interface().(time.Time).Zone(); offset%60 != 0 {
			return zoneSeconds
		}
		return ""
	case marshalsByMethod(v):
		return ""
	}
	switch v.Kind() {
	case reflect.String:
		if !utf8.ValidString(v.String()) {
			return invalidText
		}
	case reflect.Slice, reflect.Array:
		return alteredElements(v)
	case reflect.Map:
		return alteredEntries(v)
	case reflect.Struct:
		return alteredFields(v)
	}
	return ""
}

// marshalsByMethod: encoding/json fragt v nach seiner Form, statt es zu durchlaufen.
// Eine Methode am Zeiger zählt nur, wo v adressierbar ist.
func marshalsByMethod(v reflect.Value) bool {
	t := v.Type()
	for _, own := range []reflect.Type{reflect.TypeFor[json.Marshaler](), reflect.TypeFor[encoding.TextMarshaler]()} {
		if t.Implements(own) || v.CanAddr() && reflect.PointerTo(t).Implements(own) {
			return true
		}
	}
	return false
}

func alteredElements(v reflect.Value) string {
	if v.Type().Elem().Kind() == reflect.Uint8 { // []byte wird Base64
		return ""
	}
	for i := range v.Len() {
		if problem := alteredByJSON(v.Index(i)); problem != "" {
			return problem
		}
	}
	return ""
}

func alteredEntries(v reflect.Value) string {
	for entry := v.MapRange(); entry.Next(); {
		if key := entry.Key(); key.Kind() == reflect.String && !utf8.ValidString(key.String()) {
			return invalidText
		}
		if problem := alteredByJSON(entry.Value()); problem != "" {
			return problem
		}
	}
	return ""
}

func alteredFields(v reflect.Value) string {
	for i := range v.NumField() {
		if !writtenToJSON(v.Type().Field(i)) {
			continue
		}
		if problem := alteredByJSON(v.Field(i)); problem != "" {
			return problem
		}
	}
	return ""
}

// writtenToJSON: encoding/json schreibt exportierte Felder und die eingebetteter Structs.
func writtenToJSON(f reflect.StructField) bool {
	if f.Tag.Get("json") == "-" {
		return false
	}
	t := f.Type
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return f.IsExported() || f.Anonymous && t.Kind() == reflect.Struct
}

func holdsRawJSON(t reflect.Type, seen map[reflect.Type]bool) bool {
	if seen[t] || t == reflect.TypeFor[time.Time]() || t == reflect.TypeFor[ID]() {
		return false
	}
	seen[t] = true
	if marshaler := reflect.TypeFor[json.Marshaler](); t.Implements(marshaler) || reflect.PointerTo(t).Implements(marshaler) {
		return true
	}
	switch t.Kind() {
	case reflect.Interface:
		return true
	case reflect.Map:
		// Zwei Schlüssel mit eigener Textform können denselben Text ergeben.
		return t.Key() != reflect.TypeFor[ID]() && t.Key().Implements(reflect.TypeFor[encoding.TextMarshaler]()) ||
			holdsRawJSON(t.Elem(), seen)
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return holdsRawJSON(t.Elem(), seen)
	case reflect.Struct:
		for i := range t.NumField() {
			if holdsRawJSON(t.Field(i).Type, seen) {
				return true
			}
		}
	}
	return false
}

// checkMembers lehnt doppelte Schlüssel ab: Welcher gilt, ist offen, und eine
// Verified-Zeile ließe sich damit nicht versiegeln.
func checkMembers(name string, data []byte) error {
	if textMembers(data) < 2 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil || textMembers(data) == decodedMembers(v) {
		return nil
	}
	return fmt.Errorf("%w: %s: ein JSON-Schlüssel kommt doppelt vor", ErrInvalidValue, name)
}

func checkEncodable(name string, data []byte) error {
	if problem := documentProblem(data); problem != "" {
		return fmt.Errorf("%w: %s: %s", ErrInvalidValue, name, problem)
	}
	return checkAccepted(name, data)
}

// checkAccepted: PostgreSQL nimmt kein NUL-Zeichen und nur gültiges UTF-8 in JSON.
func checkAccepted(name string, data []byte) error {
	problem := textProblem(string(data))
	if problem == "" && escapedNUL(data) {
		problem = "Text mit NUL-Byte lässt sich nicht speichern"
	}
	if problem != "" {
		return fmt.Errorf("%w: %s: %s", ErrInvalidValue, name, problem)
	}
	return nil
}

// documentProblem nennt, warum sich das Dokument als Ganzes nicht speichern lässt.
func documentProblem(data []byte) string {
	switch {
	case !utf8.Valid(data):
		return invalidText
	case jsonDepth(data) > maxJSONDepth:
		return fmt.Sprintf("mehr als %d Ebenen verschachtelt", maxJSONDepth)
	}
	return ""
}

// jsonDepth ist die größte Verschachtelung in gültigem JSON.
func jsonDepth(data []byte) (deepest int) {
	depth, quoted := 0, false
	for i := 0; i < len(data); i++ {
		switch c := data[i]; {
		case quoted && c == '\\':
			i++
		case c == '"':
			quoted = !quoted
		case quoted:
		case c == '{' || c == '[':
			depth++
			deepest = max(deepest, depth)
		case c == '}' || c == ']':
			depth--
		}
	}
	return deepest
}

// escapedNUL: Ein Text in diesem gültigen JSON enthält das Zeichen NUL.
func escapedNUL(data []byte) bool {
	for {
		i := bytes.IndexByte(data, '\\')
		if i < 0 || i+1 >= len(data) {
			return false
		}
		if bytes.HasPrefix(data[i+1:], []byte("u0000")) {
			return true
		}
		data = data[i+2:] // auch \\ ist damit verbraucht
	}
}
