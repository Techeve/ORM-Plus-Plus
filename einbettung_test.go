package orm

import (
	"context"
	"strings"
	"sync"
	"testing"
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
