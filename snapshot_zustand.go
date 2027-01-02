package orm

import (
	"encoding"
	"encoding/json"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
)

// Der Standard-Snapshot ist JSON: Was JSON nicht schreibt, ginge beim Laden
// verloren, und hinter einem Interface läse es einen anderen Typ zurück.
// Solche Modelle falten immer aus den Events.

// snapshots sagt, ob für das Model Snapshots genutzt und angelegt werden.
func (m *model) snapshots() bool {
	if m.opts.snapshotDisabled {
		return false
	}
	m.es.stateOnce.Do(func() {
		lost := unsavedState(m)
		if m.es.lossy = len(lost) > 0; m.es.lossy {
			slog.Warn("orm: keine Snapshots, der Standard-Snapshot verliert Felder des Zustands — "+
				"Felder exportieren und fest typisieren oder SnapshotMarshal und SnapshotUnmarshal implementieren",
				"model", m.name, "felder", strings.Join(lost, ", "))
		}
	})
	return !m.es.lossy
}

// unsavedState nennt die Felder, die der Standard-Snapshot nicht trägt: nicht
// exportierte, solche, die JSON auslässt und ORM++ nicht gesondert sichert, und Interfaces.
func unsavedState(m *model) []string {
	ptr := reflect.PointerTo(m.goType)
	ownFormat := ptr.Implements(reflect.TypeFor[snapshotMarshaler]()) &&
		ptr.Implements(reflect.TypeFor[snapshotUnmarshaler]())
	if ownFormat || writesItself(m.goType) {
		return nil
	}
	w := stateWalk{seen: map[reflect.Type]bool{m.goType: true}}
	for _, f := range m.fields {
		if f.jsonSkip {
			w.hidden = append(w.hidden, f.index)
		}
	}
	w.clashes(m.goType, "")
	w.fields(m.goType, "", nil)
	return w.lost
}

// writesItself: Der Typ bestimmt seine Form selbst, etwa time.Time.
func writesItself(t reflect.Type) bool {
	ptr := reflect.PointerTo(t)
	return ptr.Implements(reflect.TypeFor[json.Marshaler]()) ||
		ptr.Implements(reflect.TypeFor[encoding.TextMarshaler]())
}

type stateWalk struct {
	seen   map[reflect.Type]bool
	hidden [][]int // Felder, die der Snapshot gesondert trägt
	lost   []string
}

func (w *stateWalk) value(t reflect.Type, path string) {
	switch {
	case writesItself(t):
	case t.Kind() == reflect.Interface:
		w.lost = append(w.lost, path)
	case t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice || t.Kind() == reflect.Array || t.Kind() == reflect.Map:
		w.value(t.Elem(), path)
	case t.Kind() == reflect.Struct && !w.seen[t]:
		w.seen[t] = true
		w.clashes(t, path)
		w.fields(t, path, nil)
	}
}

// clashes: Was wegen gleicher JSON-Namen wegfällt, trägt nur der Zusatz.
func (w *stateWalk) clashes(t reflect.Type, path string) {
	for _, c := range jsonClashes(t) {
		same := func(index []int) bool { return slices.Equal(index, c.index) }
		if path != "" || !slices.ContainsFunc(w.hidden, same) {
			w.lost = append(w.lost, dotted(path, c.path))
		}
	}
}

// fields prüft ein Struct; index ist sein Weg vom Model aus, nil unterhalb
// benannter Felder.
func (w *stateWalk) fields(t reflect.Type, path string, index []int) {
	top := path == ""
	for i := range t.NumField() {
		sf := t.Field(i)
		at := append(slices.Clip(index), i)
		name := sf.Name
		if !top {
			name = path + "." + name
		}
		skipped := sf.Tag.Get("json") == "-"
		embedded := sf.Anonymous && sf.Type.Kind() == reflect.Struct
		switch {
		case sf.Type == reflect.TypeFor[Aggregate](), sf.Name == "_", stateless(sf.Type):
		case embedded && !skipped:
			w.fields(sf.Type, path, at)
		case skipped && top && slices.ContainsFunc(w.hidden, func(h []int) bool { return slices.Equal(h, at) }):
			w.value(sf.Type, name)
		case skipped || !sf.IsExported():
			w.lost = append(w.lost, name)
		default:
			w.value(sf.Type, name)
		}
	}
}

// stateless: Sperren und leere Typen tragen keinen Zustand.
func stateless(t reflect.Type) bool {
	return t.Size() == 0 || t == reflect.TypeFor[sync.Mutex]() ||
		t == reflect.TypeFor[sync.RWMutex]() || t == reflect.TypeFor[sync.Once]()
}
