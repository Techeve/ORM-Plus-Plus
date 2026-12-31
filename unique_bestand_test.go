package orm

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// Eindeutigkeit gilt über die Werte, die eine Zeile nach dem Schreiben hat.

type Dokument struct {
	ID      ID     `orm:"pk"`
	Urheber string `orm:"immutable"`
	Titel   string
}

type Bestandsantrag struct {
	ID    ID `orm:"pk"`
	Titel string
	Stand string `orm:"default=neu"`
}

var nordwest = WithGeo(WithTenant(context.Background(), SingleTenant), "na")

func regelDB(t *testing.T) *DB {
	t.Helper()
	db := zweiRegionen(t, newTestStore(t), func(db *DB) {
		Register[Dokument](db, CRUD(), Unique("Urheber", "Titel"))
		Register[Bestandsantrag](db, CRUD(), Unique("Titel", "Stand"))
	})
	mussOk(t, db.Migrate(frist(t)))
	return db
}

func TestEindeutigkeitNimmtFesteFelderAusDemBestand(t *testing.T) {
	t.Parallel()
	db := regelDB(t)
	repo := Repo[Dokument](db)
	plan := &Dokument{Urheber: "u", Titel: "Plan"}
	eigen := &Dokument{Urheber: "v", Titel: "x"}
	fremd := &Dokument{Urheber: "u", Titel: "y"}
	mussEinfuegen(t, db, nordwest, plan, eigen, fremd)

	// Die mitgegebenen festen Werte zählen nicht: geschrieben werden sie nicht.
	eigen.Urheber, eigen.Titel = "u", "Plan"
	mussOk(t, repo.Update(nordwest, eigen))
	eigen.Urheber = "u"
	mussOk(t, repo.Upsert(nordwest, eigen))

	fremd.Urheber, fremd.Titel = "w", "Plan"
	erwarteDublette(t, repo.Update(nordwest, fremd))
	erwarteDublette(t, repo.Upsert(nordwest, fremd))
	erwarteDublette(t, repo.Insert(nordwest, &Dokument{Urheber: "v", Titel: "Plan"}))
}

func TestEindeutigkeitNimmtVorgabenNurFuerNeueZeilen(t *testing.T) {
	t.Parallel()
	db := regelDB(t)
	repo := Repo[Bestandsantrag](db)
	mussEinfuegen(t, db, nordwest, &Bestandsantrag{Titel: "Plan"})
	b := &Bestandsantrag{Titel: "x", Stand: "alt"}
	mussEinfuegen(t, db, nordwest, b)
	// Eine vorhandene Zeile bekommt keine Vorgabe: ihr Stand wird leer.
	mussOk(t, repo.Upsert(nordwest, &Bestandsantrag{ID: b.ID, Titel: "Plan"}))
	erwarteDublette(t, repo.Upsert(nordwest, &Bestandsantrag{ID: NewID(), Titel: "Plan"}))
}

// Auch eine Massenänderung, die nur einen Teil der Regel setzt, hält sie während der Umstellung ein.
func TestSuchindexTeilweiseZuweisungWaehrendDerUmstellung(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	setup := func(db *DB) { Register[Zugang](db, CRUD(), Unique("Bereich", "Mail")) }
	db := mussStarten(t, store, setup, siegelSchluessel)
	mussEinfuegen(t, db, einzeln, &Zugang{Bereich: "web", Mail: "a@example.org"})
	alteInstanz(t, db)
	mussOk(t, db.Close())
	db = mussStarten(t, store, setup, siegelSchluessel)

	neu := func(bereich, mail string) ID {
		z := &Zugang{Bereich: bereich, Mail: mail}
		mussEinfuegen(t, db, einzeln, z)
		return z.ID
	}
	b, c := neu("post", "a@example.org"), neu("web", "c@example.org")
	d, e := neu("app", "d@example.org"), neu("shop", "d@example.org")
	setze := func(a Assignment, ids ...any) (int64, error) {
		return Query[Zugang](db, einzeln).Where(In("ID", ids...)).UpdateSet(a)
	}
	_, err := setze(Set("Bereich", "web"), b)
	erwarteDublette(t, err)
	_, err = setze(Set("Mail", "A@example.org"), c)
	erwarteDublette(t, err)
	_, err = setze(Set("Bereich", "x"), d, e)
	erwarteDublette(t, err)
	if n, err := setze(Set("Bereich", "neu"), b); err != nil || n != 1 {
		t.Errorf("ohne Dublette: %d %v", n, err)
	}
}

// Gleichzeitige Schreiber in verschiedenen Regionen bekommen denselben Wert nur einmal.
func TestEindeutigkeitBeiGleichzeitigemSchreibenUeberRegionen(t *testing.T) {
	t.Parallel()
	db := regelDB(t)
	if !db.dial.serializesAppends() {
		t.Skip("ohne Advisory-Sperren bleibt der Wettlauf")
	}
	regionen := []string{"eu-central", "na"}
	for runde := range 15 {
		titel := fmt.Sprint("runde ", runde)
		errs := make(chan error)
		for i := range 4 {
			ctx := WithGeo(WithTenant(context.Background(), SingleTenant), regionen[i%2])
			go func() { errs <- Repo[Dokument](db).Insert(ctx, &Dokument{Urheber: "u", Titel: titel}) }()
		}
		angelegt := 0
		for range 4 {
			switch err := <-errs; {
			case err == nil:
				angelegt++
			case !errors.Is(err, ErrUniqueConflict):
				t.Errorf("Insert: %v", err)
			}
		}
		if angelegt != 1 {
			t.Fatalf("%s: %d Zeilen angelegt", titel, angelegt)
		}
	}
}
