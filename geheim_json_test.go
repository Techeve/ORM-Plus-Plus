package orm

import (
	"strings"
	"testing"
)

// encrypted und lookup wirken nur auf Feldern des Models: in einem json-Feld
// stünde der Wert im Klartext, deshalb wird die Deklaration abgelehnt.

type zugang struct {
	User  string
	Token string `orm:"encrypted"`
}

type suchzugang struct {
	Mail string `orm:"encrypted,lookup"`
}

type verschachtelt struct {
	Liste []*zugang
}

type JSONDirekt struct {
	ID   ID     `orm:"pk"`
	Cred zugang `orm:"json"`
}

type JSONZeiger struct {
	ID   ID      `orm:"pk"`
	Cred *zugang `orm:"json"`
}

type JSONSlice struct {
	ID    ID           `orm:"pk"`
	Creds []suchzugang `orm:"json"`
}

type JSONMap struct {
	ID    ID                        `orm:"pk"`
	Creds map[string]*verschachtelt `orm:"json"`
}

type JSONZustand struct {
	Aggregate
	Titel string
	Cred  zugang `orm:"json"`
}

func (j *JSONZustand) Apply(Event) error { return nil }

type JSONOhneGeheimnis struct {
	ID   ID `orm:"pk"`
	Cred struct {
		User  string
		Token string `orm:"encrypted" json:"-"`
	} `orm:"json"`
}

func deklarationsFehler(t *testing.T, setup func(*DB), teile ...string) {
	t.Helper()
	_, err := startDB(t, newTestStore(t), setup, siegelSchluessel)
	if err == nil {
		t.Fatal("Migrate nimmt das Geheimnis im json-Feld an")
	}
	for _, teil := range teile {
		if !strings.Contains(err.Error(), teil) {
			t.Errorf("Meldung nennt %q nicht: %v", teil, err)
		}
	}
}

func TestGeheimnisImJSONFeldWirdAbgelehnt(t *testing.T) {
	t.Parallel()
	for name, fall := range map[string]struct {
		setup func(*DB)
		pfad  string
	}{
		"Struct":  {func(db *DB) { Register[JSONDirekt](db, CRUD()) }, "JSONDirekt.Cred.Token"},
		"Zeiger":  {func(db *DB) { Register[JSONZeiger](db, CRUD()) }, "JSONZeiger.Cred.Token"},
		"Slice":   {func(db *DB) { Register[JSONSlice](db, CRUD()) }, "JSONSlice.Creds.Mail"},
		"Map":     {func(db *DB) { Register[JSONMap](db, CRUD()) }, "JSONMap.Creds.Liste.Token"},
		"Zustand": {func(db *DB) { Register[JSONZustand](db, EventSourced(), Events(E[NoteAdded]("notiert"))) }, "JSONZustand.Cred.Token"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			deklarationsFehler(t, fall.setup, fall.pfad, "json")
		})
	}
}

func TestGeheimnisMitJSONAusschlussBleibtErlaubt(t *testing.T) {
	t.Parallel()
	mussStarten(t, newTestStore(t), func(db *DB) { Register[JSONOhneGeheimnis](db, CRUD()) })
}

type eingebettetesGeheimnis struct {
	Token string `orm:"encrypted"`
}

type MitEingebettetemGeheimnis struct {
	eingebettetesGeheimnis
	ID ID `orm:"pk"`
}

func TestEingebettetesGeheimnisWirdNichtInsJSONFeldVerwiesen(t *testing.T) {
	t.Parallel()
	_, err := startDB(t, newTestStore(t), func(db *DB) { Register[MitEingebettetemGeheimnis](db, CRUD()) }, siegelSchluessel)
	if err == nil {
		t.Fatal("eingebettetes Struct angenommen")
	}
	if strings.Contains(err.Error(), `orm:"json"`) || !strings.Contains(err.Error(), "eingebettetesGeheimnis.Token") {
		t.Errorf("Meldung: %v", err)
	}
}
