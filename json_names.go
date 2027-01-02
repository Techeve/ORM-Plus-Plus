package orm

import (
	"cmp"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// Von gleich benannten Feldern eines JSON-Objekts schreibt encoding/json höchstens
// eines, die anderen lässt es still weg. Hier steht dieselbe Regel.

type jsonField struct {
	name   string // Name im JSON-Objekt
	tagged bool
	empty  bool // der Typ trägt keinen Zustand
	index  []int
	path   string // Go-Namen vom Struct aus
}

// jsonClash ist ein Feld, das wegen eines gleich benannten wegfällt.
type jsonClash struct {
	jsonField
	rival string // Weg des anderen Feldes
}

// jsonClashes sind die Felder unter dem Struct t, die dabei einen Wert verlören.
func jsonClashes(t reflect.Type) []jsonClash {
	fields := jsonFields(t)
	untagged := func(f jsonField) int {
		if f.tagged {
			return 0
		}
		return 1
	}
	slices.SortStableFunc(fields, func(a, b jsonField) int {
		return cmp.Or(strings.Compare(a.name, b.name), len(a.index)-len(b.index), untagged(a)-untagged(b))
	})
	var out []jsonClash
	for len(fields) > 0 {
		n := 1
		for n < len(fields) && fields[n].name == fields[0].name {
			n++
		}
		out = append(out, droppedOf(fields[:n])...)
		fields = fields[n:]
	}
	return out
}

// droppedOf: Gleich benannte Felder, sortiert nach Ebene und Tag. Das erste gewinnt,
// wenn es höher liegt oder als einziges auf seiner Ebene einen Tag trägt.
func droppedOf(group []jsonField) []jsonClash {
	if len(group) == 1 {
		return nil
	}
	first, second := group[0], group[1]
	wins := len(first.index) < len(second.index) || first.tagged && !second.tagged
	var out []jsonClash
	for i, f := range group {
		rival := first.path
		if i == 0 {
			rival = second.path
		}
		if !f.empty && (i > 0 || !wins) {
			out = append(out, jsonClash{f, rival})
		}
	}
	return out
}

// jsonFields sammelt die Kandidaten Ebene für Ebene durch die eingebetteten Structs.
func jsonFields(root reflect.Type) []jsonField {
	type embedded struct {
		t     reflect.Type
		index []int
		path  string
	}
	var out []jsonField
	visited := map[reflect.Type]bool{}
	var times map[reflect.Type]int // wie oft ein Struct auf dieser Ebene eingebettet ist
	for level := []embedded{{t: root}}; len(level) > 0; {
		var next []embedded
		nextTimes := map[reflect.Type]int{}
		for _, e := range level {
			if visited[e.t] {
				continue
			}
			visited[e.t] = true
			for i := range e.t.NumField() {
				sf := e.t.Field(i)
				name, embeds, ok := jsonMember(sf)
				index, path := append(slices.Clip(e.index), i), e.path+sf.Name
				switch {
				case !ok:
				case embeds:
					st := indirectStruct(sf.Type)
					if nextTimes[st]++; nextTimes[st] == 1 {
						next = append(next, embedded{st, index, path + "."})
					}
				default:
					f := jsonField{cmp.Or(name, sf.Name), name != "", stateless(sf.Type), index, path}
					out = append(out, f)
					if times[e.t] > 1 { // doppelt eingebettet heben sich die Felder auf
						out = append(out, f)
					}
				}
			}
		}
		level, times = next, nextTimes
	}
	return out
}

func indirectStruct(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Pointer {
		return t.Elem()
	}
	return t
}

// jsonMember sagt, was encoding/json aus einem Feld macht: den Namen aus dem Tag und
// ob es die Felder darunter einreiht. ok ist false, wenn es das Feld übergeht.
func jsonMember(sf reflect.StructField) (name string, embeds, ok bool) {
	isStruct := indirectStruct(sf.Type).Kind() == reflect.Struct
	tag, tagged := sf.Tag.Lookup("json")
	// Nicht exportiert bleibt nur ein eingebettetes Struct: Seine Felder zählen.
	if tag == "-" || !sf.IsExported() && (!sf.Anonymous || !isStruct) {
		return "", false, false
	}
	if tagged {
		name, embeds = jsonTag(sf.Tag)
	}
	return name, isStruct && (embeds || sf.Anonymous && name == ""), true
}

type jsonProbe struct{ OrmppProbeMember bool }

// jsonTag fragt encoding/json selbst, wie es einen Tag liest: Welche Zeichen ein Name
// haben darf und welche Optionen es gibt, hängt von der Go-Version ab.
func jsonTag(tag reflect.StructTag) (name string, embeds bool) {
	probe := reflect.StructOf([]reflect.StructField{{Name: "OrmppProbeField", Type: reflect.TypeFor[jsonProbe](), Tag: tag}})
	v := reflect.New(probe).Elem()
	v.Field(0).Field(0).SetBool(true)
	var object map[string]any
	// Scheitert das Schreiben, etwa an einer unbekannten Option, bleibt der Feldname.
	if data, err := json.Marshal(v.Interface()); err == nil {
		_ = json.Unmarshal(data, &object) // gerade erst geschrieben
	}
	for key := range object {
		switch key {
		case "OrmppProbeMember":
			return "", true
		case "OrmppProbeField":
			return "", false
		}
		return key, false
	}
	return "", false
}

// droppedByJSON sind die Felder von t selbst, die wegen gleicher Namen wegfallen.
func droppedByJSON(t reflect.Type) map[int]bool {
	out := map[int]bool{}
	for _, c := range jsonClashes(t) {
		if len(c.index) == 1 {
			out[c.index[0]] = true
		}
	}
	return out
}

// lostInJSON nennt das erste Feld unter t, das beim Speichern als JSON verloren ginge.
func lostInJSON(t reflect.Type, path string, seen map[reflect.Type]bool) error {
	if seen[t] || writesItself(t) {
		return nil
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		return lostInJSON(t.Elem(), path, seen)
	case reflect.Struct:
		return lostInStruct(t, path, seen)
	}
	return nil
}

func lostInStruct(t reflect.Type, path string, seen map[reflect.Type]bool) error {
	if clashes := jsonClashes(t); len(clashes) > 0 {
		return clashes[0].fault(path)
	}
	for i := range t.NumField() {
		sf := t.Field(i)
		if _, _, ok := jsonMember(sf); !ok {
			continue
		}
		if err := lostInJSON(sf.Type, dotted(path, sf.Name), seen); err != nil {
			return err
		}
	}
	return nil
}

func (c jsonClash) fault(path string) error {
	rival := dotted(path, c.rival)
	if c.rival == c.path {
		rival += " über ein zweites eingebettetes Struct"
	}
	return fmt.Errorf("%s und %s heißen im JSON beide %q, encoding/json lässt %s weg — "+
		`json-Namen ändern oder mit json:"-" ausnehmen`, dotted(path, c.path), rival, c.name, dotted(path, c.path))
}

func dotted(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}
