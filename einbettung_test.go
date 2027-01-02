package orm

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

type Nachweis struct {
	Token string `orm:"encrypted"`
}

type Suchbar struct {
	Kennung string `orm:"encrypted,lookup"`
}

type Kette struct {
	Weiter  *Kette
	Glieder []Kette
	Tief    map[string][]*Nachweis
}

type ringListe []ringListe

type EreignisDirekt struct {
	Token string `orm:"encrypted"`
}
type EreignisVerschachtelt struct{ Inhalt Nachweis }
type EreignisEingebettet struct{ Nachweis }
type EreignisZeiger struct{ Inhalt *Nachweis }
type EreignisListe struct{ Inhalte []Nachweis }
type EreignisKarte struct{ Inhalte map[string]*Suchbar }
type EreignisKette struct{ Start Kette }
type EreignisKlar struct {
	Titel string
	Ring  ringListe
	Nie   string `json:"-" orm:"encrypted"`
}

type AkteES struct {
	Aggregate

	Titel string
}

func (a *AkteES) Apply(Event) error { return nil }

func migriereAkte[P any](t *testing.T) error {
	t.Helper()
	_, err := anlage(t, newTestStore(t), 1, func(db *DB) {
		Register[AkteES](db, EventSourced(), Events(E[P]("akte.angelegt")))
	})
	return err
}

func TestEreignisPayloadKenntKeineVerschluesselung(t *testing.T) {
	t.Parallel()
	for name, migriere := range map[string]func(*testing.T) error{
		"direkt":         migriereAkte[EreignisDirekt],
		"verschachtelt":  migriereAkte[EreignisVerschachtelt],
		"eingebettet":    migriereAkte[EreignisEingebettet],
		"Zeiger":         migriereAkte[EreignisZeiger],
		"Liste":          migriereAkte[EreignisListe],
		"Karte mit Such": migriereAkte[EreignisKarte],
		"Kette":          migriereAkte[EreignisKette],
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := migriere(t)
			if err == nil || !strings.Contains(err.Error(), "Klartext") {
				t.Fatalf("Migrate: %v, erwartet Ablehnung mit Hinweis auf Klartext", err)
			}
		})
	}
}

func TestEreignisPayloadOhneGeheimnisBleibtErlaubt(t *testing.T) {
	t.Parallel()
	if err := migriereAkte[EreignisKlar](t); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
}

type Zeitstempel struct{ Notiz string }
type versionierung struct {
	Version int64 `orm:"version"`
}
type Mantel struct{ Zeitstempel }
type Leerhuelle struct {
	_       string
	Unsaved string `orm:"-"`
}

type MitEinbettung struct {
	ID ID `orm:"pk"`
	Zeitstempel
}
type MitVerstecktemTyp struct {
	ID ID `orm:"pk"`
	versionierung
}
type MitEingebettetemZeiger struct {
	ID ID `orm:"pk"`
	*Zeitstempel
}
type MitDoppelterEinbettung struct {
	ID ID `orm:"pk"`
	Mantel
}
type MitAusschluss struct {
	ID          ID `orm:"pk"`
	Zeitstempel `orm:"-"`
	sync.Mutex
	Leerhuelle
}

func migriereModell[T any](t *testing.T) error {
	t.Helper()
	_, err := anlage(t, newTestStore(t), 1, func(db *DB) { Register[T](db, CRUD()) })
	return err
}

func TestEingebettetesStructMitFeldernWirdGemeldet(t *testing.T) {
	t.Parallel()
	for name, migriere := range map[string]func(*testing.T) error{
		"Struct":                migriereModell[MitEinbettung],
		"nicht exportiert":      migriereModell[MitVerstecktemTyp],
		"Zeiger":                migriereModell[MitEingebettetemZeiger],
		"doppelt verschachtelt": migriereModell[MitDoppelterEinbettung],
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := migriere(t)
			if err == nil || !strings.Contains(err.Error(), `orm:"-"`) {
				t.Fatalf("Migrate: %v, erwartet Ablehnung mit Hinweis", err)
			}
		})
	}
}

func TestEingebettetesStructOhneZuSpeicherndeFelderBleibtErlaubt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := mussAnlage(t, store, 1, func(db *DB) { Register[MitAusschluss](db, CRUD()) })
	if err := Repo[MitAusschluss](db).Insert(einMandant(context.Background()), &MitAusschluss{}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
}

type Email string
type Merkmale []string
type Rechte map[string]bool
type Sprecher interface{ Sprich() }
type zaehler int //nolint:unused // gehört zur geprüften Form

type uhrzeit struct{ wert int } //nolint:unused // gehört zur geprüften Form

func (uhrzeit) MarshalText() ([]byte, error) { return nil, nil }

func TestEingebettetesFeldDasVerlorenGingeWirdAbgelehnt(t *testing.T) {
	t.Parallel()
	type MitText struct {
		ID ID `orm:"pk"`
		Email
	}
	type MitTextZeiger struct {
		ID ID `orm:"pk"`
		*Email
	}
	type MitListe struct {
		ID ID `orm:"pk"`
		Merkmale
	}
	type MitKarte struct {
		ID ID `orm:"pk"`
		Rechte
	}
	type MitKennung struct {
		Schluessel ID `orm:"pk"`
		ID
	}
	type MitSchnittstelle struct {
		ID ID `orm:"pk"`
		Sprecher
	}
	type MitZeit struct {
		ID ID `orm:"pk"`
		time.Time
	}
	type MitZeitZeiger struct {
		ID ID `orm:"pk"`
		*time.Time
	}
	type MitEigenerForm struct {
		ID ID `orm:"pk"`
		uhrzeit
	}
	type MitTagAmSkalar struct {
		ID      ID            `orm:"pk"`
		zaehler `orm:"index"` //nolint:unused // gehört zur geprüften Form
	}
	type MitTagAmSchloss struct {
		ID         ID `orm:"pk"`
		sync.Mutex `orm:"json"`
	}
	for name, fall := range map[string]struct {
		modell func(*DB)
		feld   string
	}{
		"benannter Text":  {crudModell[MitText](), "Email"},
		"Zeiger auf Text": {crudModell[MitTextZeiger](), "Email"},
		"Liste":           {crudModell[MitListe](), "Merkmale"},
		"Karte":           {crudModell[MitKarte](), "Rechte"},
		"orm.ID":          {crudModell[MitKennung](), "ID"},
		"Schnittstelle":   {crudModell[MitSchnittstelle](), "Sprecher"},
		"time.Time":       {crudModell[MitZeit](), "Time"},
		"*time.Time":      {crudModell[MitZeitZeiger](), "Time"},
		"eigene Form":     {crudModell[MitEigenerForm](), "uhrzeit"},
		"Tag am Skalar":   {crudModell[MitTagAmSkalar](), "zaehler"},
		"Tag am Schloss":  {crudModell[MitTagAmSchloss](), "Mutex"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := deklariert(fall.modell)
			if err == nil || !strings.Contains(err.Error(), fall.feld) || !strings.Contains(err.Error(), `orm:"-"`) {
				t.Fatalf("Meldung %v, erwartet Ablehnung von %s", err, fall.feld)
			}
		})
	}
}

func TestEingebettetesFeldOhneVerlustBleibtErlaubt(t *testing.T) {
	t.Parallel()
	type Harmlos struct {
		ID      ID `orm:"pk"`
		zaehler    //nolint:unused // gehört zur geprüften Form
		*sync.RWMutex
		sync.Once
		Email    `orm:"-"`
		Merkmale `orm:"-"`
	}
	mussOk(t, deklariert(crudModell[Harmlos]()))
}

func TestNichtExportiertesFeldMitTagWirdAbgelehnt(t *testing.T) {
	t.Parallel()
	type Vergessen struct {
		ID    ID     `orm:"pk"`
		email string `orm:"unique"` //nolint:unused // gehört zur geprüften Form
	}
	type Ausgenommen struct {
		ID     ID     `orm:"pk"`
		intern string `orm:"-"` //nolint:unused // gehört zur geprüften Form
		frei   string //nolint:unused // gehört zur geprüften Form
	}
	err := deklariert(crudModell[Vergessen]())
	if err == nil || !strings.Contains(err.Error(), "Vergessen.email") || !strings.Contains(err.Error(), "groß") {
		t.Fatalf("Meldung %v, erwartet Ablehnung von email", err)
	}
	mussOk(t, deklariert(crudModell[Ausgenommen]()))
}
