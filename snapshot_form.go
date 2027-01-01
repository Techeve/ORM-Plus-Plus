package orm

import (
	"bytes"
	"crypto/sha256"
	"encoding"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// Der Standard-Snapshot beginnt mit einer Kennung der Model-Form. Passt sie nicht,
// bliebe etwa ein umbenanntes Feld beim Lesen still leer.
const snapshotFormStart = `{"$ormpp_form":`

// formMark ist der Anfang eines Standard-Snapshots dieses Models; nil, wenn das
// Model seine Form selbst bestimmt.
func (m *model) formMark(self any) []byte {
	_, writes := self.(snapshotMarshaler)
	_, reads := self.(snapshotUnmarshaler)
	if writes || reads || writesItself(m.goType) || readsItself(m.goType) {
		return nil
	}
	m.es.formOnce.Do(func() {
		var form strings.Builder
		describeForm(&form, m.goType, map[reflect.Type]bool{})
		sum := sha256.Sum256([]byte(form.String()))
		m.es.mark = fmt.Appendf(nil, `%s"%x"`, snapshotFormStart, sum[:8])
	})
	return m.es.mark
}

func readsItself(t reflect.Type) bool {
	ptr := reflect.PointerTo(t)
	return ptr.Implements(reflect.TypeFor[json.Unmarshaler]()) ||
		ptr.Implements(reflect.TypeFor[encoding.TextUnmarshaler]())
}

// describeForm schreibt auf, woraus der Stand eines Typs besteht; open bricht
// Typen ab, die sich selbst enthalten.
func describeForm(form *strings.Builder, t reflect.Type, open map[reflect.Type]bool) {
	if open[t] || writesItself(t) || readsItself(t) {
		form.WriteString(t.String())
		return
	}
	open[t] = true
	defer delete(open, t)
	form.WriteString(t.Kind().String())
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		describeForm(form, t.Elem(), open)
	case reflect.Struct:
		for i := range t.NumField() {
			if f := t.Field(i); f.IsExported() || f.Anonymous {
				fmt.Fprintf(form, "{%s %q ", f.Name, f.Tag.Get("json"))
				describeForm(form, f.Type, open)
				form.WriteByte('}')
			}
		}
	}
}

// markForm setzt die Kennung als erstes Feld in das JSON-Objekt.
func markForm(mark, state []byte) []byte {
	if mark == nil {
		return state
	}
	out := slices.Clone(mark)
	if len(state) > len("{}") {
		out = append(out, ',')
	}
	return append(out, state[1:]...)
}

// fitsSnapshot sagt, ob ein Stand zur heutigen Form des Models passt.
func (m *model) fitsSnapshot(self any, state []byte) bool {
	mark := m.formMark(self)
	switch {
	case mark == nil || bytes.HasPrefix(state, mark):
		return true
	case bytes.HasPrefix(state, []byte(snapshotFormStart)):
		return false
	}
	return knowsAllFields(m.goType, state)
}

// knowsAllFields liest einen Stand ohne Kennung (bis v1.6.0) probeweise und streng.
func knowsAllFields(t reflect.Type, state []byte) bool {
	var object map[string]json.RawMessage
	if json.Unmarshal(state, &object) != nil {
		return true // kein Objekt: Den Fehler meldet das Lesen.
	}
	delete(object, snapshotHidden)
	rest, _ := json.Marshal(object) // gerade erst gelesen
	strict := json.NewDecoder(bytes.NewReader(rest))
	strict.DisallowUnknownFields()
	return strict.Decode(reflect.New(t).Interface()) == nil
}
