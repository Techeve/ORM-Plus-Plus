package orm

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
)

type (
	regelTief struct{ Name, Nur string }
	regelEins struct{ Name string }
	regelZwei struct{ Name string }
	regelTag  struct {
		Anders string `json:"Name"`
	}
	regelLinks struct{ regelTief }
	// Rechts bettet dasselbe Struct ein wie Links.
	regelRechts struct{ regelTief }
	regelText   string //nolint:unused // gehört zur geprüften Form
	regelIntern string //nolint:unused // gehört zur geprüften Form
)

// fuelle gibt jedem Textfeld eine Marke aus Typ und Feldname und nennt alle Marken.
func fuelle(v reflect.Value) []string {
	var marken []string
	for i := range v.NumField() {
		sf := v.Type().Field(i)
		embedded := sf.Anonymous && indirectStruct(sf.Type).Kind() == reflect.Struct
		if sf.Tag.Get("json") == "-" || !sf.IsExported() && !embedded {
			continue
		}
		f := v.Field(i)
		if f.Kind() == reflect.Pointer {
			f.Set(reflect.New(f.Type().Elem()))
			f = f.Elem()
		}
		if f.Kind() == reflect.Struct {
			marken = append(marken, fuelle(f)...)
			continue
		}
		marke := v.Type().String() + "." + sf.Name
		f.SetString(marke)
		marken = append(marken, marke)
	}
	return marken
}

// wegfallende sind die Marken unter den Feldern, die die Regel als verloren meldet.
func wegfallende(t reflect.Type) []string {
	var marken []string
	for _, c := range jsonClashes(t) {
		parent := t
		for _, i := range c.index[:len(c.index)-1] {
			parent = indirectStruct(parent.Field(i).Type)
		}
		sf := parent.Field(c.index[len(c.index)-1])
		if st := indirectStruct(sf.Type); st.Kind() == reflect.Struct {
			marken = append(marken, fuelle(reflect.New(st).Elem())...)
			continue
		}
		marken = append(marken, parent.String()+"."+sf.Name)
	}
	slices.Sort(marken)
	return slices.Compact(marken)
}

// gleichGetaggt baut zwei Felder mit demselben Tag; im Quelltext lehnte go vet sie ab.
func gleichGetaggt(name string) reflect.Type {
	tag := reflect.StructTag(`json:"` + name + `"`)
	return reflect.StructOf([]reflect.StructField{
		{Name: "A", Type: reflect.TypeFor[string](), Tag: tag},
		{Name: "B", Type: reflect.TypeFor[string](), Tag: tag},
	})
}

// Die Regel muss zu dem passen, was encoding/json der verwendeten Go-Version wirklich schreibt.
func TestJSONRegelEntsprichtEncodingJSON(t *testing.T) {
	t.Parallel()
	type Tags struct {
		C      string `json:"Dee"`
		Dee    string
		E      string `json:"-"`
		F      string `json:"E"`
		G      string `json:"-,"` //nolint:staticcheck // ungewöhnlicher Name, Absicht
		I      string `json:",omitempty"`
		J      string `json:"I,string"`
		K      string `json:"k"`
		Klein  string `json:"K"`
		intern string //nolint:unused // gehört zur geprüften Form
	}
	type Zeichen struct {
		C string `json:"a'b"`  //nolint:staticcheck // ungewöhnlicher Name, Absicht
		D string `json:"a\\b"` //nolint:staticcheck // ungewöhnlicher Name, Absicht
		E string `json:"a"`
		H string `json:"'H'"`
	}
	type Ebenen struct {
		regelTief
		Name string
	}
	type Gleichauf struct {
		regelEins
		regelZwei
	}
	type TagGewinnt struct {
		regelEins
		*regelTag `json:"-"`
		Tief      struct{ regelEins } `json:"Nur"`
		Nur       string
	}
	type TagTiefer struct {
		regelEins
		regelTag
	}
	type Doppelt struct {
		regelLinks
		regelRechts
	}
	type NebenDoppelt struct {
		regelLinks
		regelRechts
		Nur string
	}
	type Benannt struct {
		regelEins `json:"Nur"`
		Nur       string
	}
	type Skalar struct {
		regelText          //nolint:unused // gehört zur geprüften Form
		regelIntern        //nolint:unused // gehört zur geprüften Form
		Anders      string `json:"regelText"`
		RegelIntern string `json:"regelIntern"`
	}
	type Eingereiht struct {
		Innen regelTief `json:",embed"`
		Name  string
	}
	type EinZeiger struct {
		*RegelOffen
		Name string
	}
	typen := []reflect.Type{
		reflect.TypeFor[Tags](), reflect.TypeFor[Zeichen](), reflect.TypeFor[Ebenen](),
		reflect.TypeFor[Gleichauf](), reflect.TypeFor[TagGewinnt](), reflect.TypeFor[TagTiefer](),
		reflect.TypeFor[Doppelt](), reflect.TypeFor[NebenDoppelt](), reflect.TypeFor[Benannt](),
		reflect.TypeFor[Skalar](), reflect.TypeFor[Eingereiht](), reflect.TypeFor[EinZeiger](),
	}
	for _, name := range []string{"gleich", "-,", "€", "mit leer", `x\ty`, "a'b"} {
		typen = append(typen, gleichGetaggt(name))
	}
	for _, typ := range typen {
		v := reflect.New(typ).Elem()
		marken := fuelle(v)
		data, err := json.Marshal(v.Interface())
		mussOk(t, err)
		var fehlen []string
		for _, marke := range marken {
			quoted, _ := json.Marshal(marke)
			if !strings.Contains(string(data), strings.Trim(string(quoted), `"`)) {
				fehlen = append(fehlen, marke)
			}
		}
		slices.Sort(fehlen)
		if fehlen, regel := slices.Compact(fehlen), wegfallende(typ); !slices.Equal(fehlen, regel) {
			t.Errorf("%s: encoding/json lässt %v weg, die Regel nennt %v\n%s", typ, fehlen, regel, data)
		}
	}
}

// RegelOffen ist exportiert: Nur dann lässt sich der eingebettete Zeiger füllen.
type RegelOffen struct{ Name string }
