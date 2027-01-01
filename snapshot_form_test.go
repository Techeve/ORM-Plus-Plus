package orm

import (
	"cmp"
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// Passt der Standard-Snapshot nicht zur Form des Models, wird aus den Ereignissen geladen.

type blattOrt struct {
	Ort    string
	Zusatz string `json:",omitempty"`
}

// blattZeichen liest auch seine frühere Form.
type blattZeichen struct{ Wert string }

func (z *blattZeichen) UnmarshalJSON(data []byte) error {
	var form struct{ Wert, Alt string }
	err := json.Unmarshal(data, &form)
	z.Wert = cmp.Or(form.Wert, form.Alt)
	return err
}

type Stammblatt struct {
	Aggregate
	Name    string
	Kurz    string               `json:"kurz,omitempty"`
	Sitz    blattOrt             `orm:"json"`
	Lager   []blattOrt           `orm:"json"`
	Filiale map[string]*blattOrt `orm:"json"`
	Zeichen blattZeichen         `orm:"json"`
	PIN     string               `json:"-"`
}

type BlattAngelegt struct{ Name string }

func (s *Stammblatt) Apply(e Event) error {
	s.Name, s.PIN = e.Payload.(BlattAngelegt).Name, "1234"
	s.Sitz, s.Zeichen = blattOrt{Ort: "Bonn"}, blattZeichen{Wert: "K"}
	s.Lager, s.Filiale = []blattOrt{{Ort: "Kiel"}}, map[string]*blattOrt{"a": {Ort: "Ulm"}}
	return nil
}

func blattStand(t *testing.T) (*DB, *Stammblatt, string) {
	t.Helper()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Stammblatt](db, EventSourced(), SnapshotEvery(1), Events(E[BlattAngelegt]("blatt.angelegt")))
	})
	s := New[Stammblatt](db)
	_, err := s.Append(einzelTenant, BlattAngelegt{Name: "Anna"})
	mussOk(t, err)
	mussOk(t, db.maybeSnapshot(context.Background(), modelVon[Stammblatt](db), ""))
	var state []byte
	mussOk(t, db.q().QueryRowContext(einzelTenant, `SELECT state FROM stammblatt_snapshots`).Scan(&state))
	return db, s, string(state)
}

// Der Name verrät, woher geladen wurde: "Stand" aus dem Snapshot, "Anna" aus dem Ereignis.
func TestSnapshotZaehltNurInDerFormDesModels(t *testing.T) {
	t.Parallel()
	db, s, state := blattStand(t)
	mark := string(modelVon[Stammblatt](db).formMark(new(Stammblatt)))
	if !strings.HasPrefix(state, mark+",") {
		t.Fatalf("Stand ohne Kennung vorn: %s", state)
	}
	// Ältere Instanzen übergehen die Kennung.
	var alt Stammblatt
	mussOk(t, json.Unmarshal([]byte(state), &alt))
	if alt.Name != "Anna" || alt.Sitz.Ort != "Bonn" {
		t.Fatalf("ältere Instanz liest %+v", alt)
	}

	state = strings.Replace(state, `"Name":"Anna"`, `"Name":"Stand"`, 1)
	ohne := "{" + strings.TrimPrefix(state, mark+",") // so schrieb v1.6.0
	aendere := func(alt, neu string) string {
		if !strings.Contains(ohne, alt) {
			t.Fatalf("%q steht nicht im Stand %s", alt, ohne)
		}
		return strings.Replace(ohne, alt, neu, 1)
	}
	faelle := []struct{ fall, state, name string }{
		{"eigene Kennung", state, "Stand"},
		{"fremde Kennung", strings.Replace(state, mark, snapshotFormStart+`"0000"`, 1), "Anna"},
		{"ohne Kennung", ohne, "Stand"},
		{"eigenes UnmarshalJSON", aendere(`{"Wert":"K"}`, `{"Alt":"K"}`), "Stand"},
		{"Feld umbenannt", aendere(`"Sitz":`, `"Adresse":`), "Anna"},
		{"im Struct umbenannt", aendere(`"Ort":"Bonn"`, `"Stadt":"Bonn"`), "Anna"},
		{"in der Liste umbenannt", aendere(`"Ort":"Kiel"`, `"Stadt":"Kiel"`), "Anna"},
		{"in der Map umbenannt", aendere(`"Ort":"Ulm"`, `"Stadt":"Ulm"`), "Anna"},
		{"Feld zu viel", aendere(`"Ort":"Bonn"`, `"Ort":"Bonn","Land":"de"`), "Anna"},
	}
	for _, f := range faelle {
		_, err := db.q().ExecContext(einzelTenant, `UPDATE stammblatt_snapshots SET state = ?`, []byte(f.state))
		mussOk(t, err)
		got, err := Load[Stammblatt](einzelTenant, db, s.ID())
		mussOk(t, err)
		if got.Name != f.name || got.PIN != "1234" || got.Zeichen.Wert != "K" || !reflect.DeepEqual(got.Sitz, s.Sitz) ||
			!reflect.DeepEqual(got.Lager, s.Lager) || !reflect.DeepEqual(got.Filiale, s.Filiale) {
			t.Errorf("%s: %+v, erwartet Name %q", f.fall, got, f.name)
		}
	}
}

// Ohne Zusatz für json:"-" gilt für alte Stände dasselbe.
func TestSnapshotOhneKennungMitFremdemFeld(t *testing.T) {
	t.Parallel()
	db, ctx := esTestDB(t, ticketEvents(), SnapshotEvery(1))
	tk := New[Ticket](db)
	_, err := tk.Append(ctx, TicketOpened{Title: "Anna"})
	mussOk(t, err)
	mussOk(t, db.maybeSnapshot(context.Background(), modelVon[Ticket](db), ""))
	for state, titel := range map[string]string{
		`{"Title":"Stand","Status":"open","Notes":null}`:         "Stand",
		`{"Title":"Stand","Status":"open","Notes":null,"Alt":1}`: "Anna",
	} {
		_, err := db.q().ExecContext(ctx, `UPDATE ticket_snapshots SET state = ?`, []byte(state))
		mussOk(t, err)
		got, err := Load[Ticket](ctx, db, tk.ID())
		mussOk(t, err)
		if got.Title != titel {
			t.Errorf("%s: Titel %q, erwartet %q", state, got.Title, titel)
		}
	}
}

type formBaum struct{ Kinder []formBaum }

type formSelbst struct{ Aggregate }

func (formSelbst) MarshalJSON() ([]byte, error) { return []byte(`{}`), nil }

func kennung[T any]() string {
	m := &model{goType: reflect.TypeFor[T](), es: &esInfo{}}
	return string(m.formMark(new(T)))
}

// Jede Änderung an den geschriebenen Feldern ändert die Kennung, auch ein neues mit omitempty.
func TestSnapshotKennungFolgtDerForm(t *testing.T) {
	t.Parallel()
	type ort struct{ Ort string }
	type gleicherOrt struct{ Ort string }
	basis := kennung[struct {
		Name string
		Orte []ort
		Baum []formBaum
	}]()
	gleich := kennung[struct {
		Name string
		Orte []gleicherOrt
		Baum []formBaum
		rest int //nolint:unused // gehört nicht zum Stand
	}]()
	if basis == "" || gleich != basis {
		t.Errorf("gleiche Form: %q und %q", basis, gleich)
	}
	andere := map[string]string{
		"Feld mit omitempty dazu": kennung[struct {
			Name string
			Orte []ort
			Baum []formBaum
			Kurz string `json:",omitempty"`
		}](),
		"in der Liste umbenannt": kennung[struct {
			Name string
			Orte []struct{ Stadt string }
			Baum []formBaum
		}](),
		"anderer Tag": kennung[struct {
			Name string `json:"n"`
			Orte []ort
			Baum []formBaum
		}](),
		"anderer Typ": kennung[struct {
			Name int
			Orte []ort
			Baum []formBaum
		}](),
	}
	for fall, k := range andere {
		if k == basis {
			t.Errorf("%s: Kennung unverändert", fall)
		}
	}
	if k := kennung[formSelbst](); k != "" {
		t.Errorf("eigenes MarshalJSON: Kennung %q", k)
	}
	if k := kennung[BinTicket](); k != "" {
		t.Errorf("eigener Snapshot: Kennung %q", k)
	}
}
