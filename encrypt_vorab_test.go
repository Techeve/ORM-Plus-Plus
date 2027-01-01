package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// EncryptFields prüft vor der ersten Änderung, was die Umstellung aufhielte.

type Briefkasten struct {
	ID    ID     `orm:"pk"`
	Mail  string `orm:"encrypted,lookup,unique"`
	Stich string `orm:"encrypted,lookup"`
}

// briefkastenAlt legt Klartext mit exakt vergleichendem unique und einem Index an.
func briefkastenAlt(t *testing.T, store func() Driver, mails ...string) []ID {
	t.Helper()
	type Briefkasten struct {
		ID    ID     `orm:"pk"`
		Mail  string `orm:"unique"`
		Stich string `orm:"index"`
	}
	db := mussStarten(t, store, func(db *DB) { Register[Briefkasten](db, CRUD()) })
	var ids []ID
	for _, mail := range mails {
		b := &Briefkasten{Mail: mail, Stich: mail}
		mussEinfuegen(t, db, einzelTenant, b)
		ids = append(ids, b.ID)
	}
	mussOk(t, db.Close())
	return ids
}

func briefkastenNeu(t *testing.T, store func() Driver) (*DB, error) {
	t.Helper()
	return startDB(t, store, func(db *DB) {
		Register[Briefkasten](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[Briefkasten]("Mail", "Stich"))
	}, siegelSchluessel)
}

func TestEncryptFieldsMeldetGleicheWerteVorJederAenderung(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ids := briefkastenAlt(t, store, "a@b.de", "A@b.de ", "c@b.de")
	db, err := briefkastenNeu(t, store)
	if !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("Migrate: %v", err)
	}
	for _, teil := range []string{"briefkasten", "Mail", ids[0].String(), ids[1].String()} {
		if !strings.Contains(err.Error(), teil) {
			t.Errorf("Meldung nennt %q nicht: %v", teil, err)
		}
	}
	if got := spalte(t, db, "briefkasten", "mail", ids[0]); got != "a@b.de" {
		t.Errorf("Wert verändert: %q", got)
	}
	if got := offeneFreigaben(t, db); len(got) != 0 {
		t.Errorf("Freigaben trotz Abbruch: %v", got)
	}
}

func TestEncryptFieldsEntferntIndizesDerKlartextspalte(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	lang := strings.Repeat("x", 20000)
	ids := briefkastenAlt(t, store, "a@b.de", "kurz")
	db, err := Open(store())
	mussOk(t, err)
	setzeSpalte(t, db, "briefkasten", "mail", ids[1], lang) // über der heutigen Grenze für Indizes
	mussOk(t, db.Close())
	db, err = briefkastenNeu(t, store)
	mussOk(t, err)
	for _, column := range []string{"mail", "stich"} {
		got, err := db.dial.columnIndexes(db.q(), "briefkasten", column)
		mussOk(t, err)
		if len(got) != 0 {
			t.Errorf("Indizes auf %s: %v", column, got)
		}
	}
	x, err := Query[Briefkasten](db, einzelTenant).Where(Eq("Mail", lang)).First()
	if err != nil || x.ID != ids[1] {
		t.Errorf("Eq: %v", err)
	}
	err = Repo[Briefkasten](db).Insert(einzelTenant, &Briefkasten{Mail: "A@B.DE"})
	if !errors.Is(err, ErrUniqueConflict) {
		t.Errorf("unique über den Suchwert: %v", err)
	}
}

// Ein Binärwert, der wie Ciphertext beginnt, steht nicht in Teilen in der Fehlermeldung.
func TestEncryptFieldsNenntKeineBytesAusKlartext(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	type Schliessfach struct {
		ID    ID `orm:"pk"`
		Daten []byte
	}
	db := mussStarten(t, store, func(db *DB) { Register[Schliessfach](db, CRUD()) })
	wert := append([]byte{cipherBound, 14}, []byte("passwortgeheim-und-noch-viel-mehr-text-dahinter")...)
	s := &Schliessfach{Daten: wert}
	mussEinfuegen(t, db, einzelTenant, s)
	mussOk(t, db.Close())
	err := schliessfachVerschluesseln(t, store)
	if err == nil {
		t.Fatal("Migrate nimmt den Wert an")
	}
	if strings.Contains(err.Error(), "passwort") || !strings.Contains(err.Error(), s.ID.String()) {
		t.Errorf("Meldung: %v", err)
	}
}

func schliessfachVerschluesseln(t *testing.T, store func() Driver) error {
	t.Helper()
	type Schliessfach struct {
		ID    ID     `orm:"pk"`
		Daten []byte `orm:"encrypted"`
	}
	_, err := startDB(t, store, func(db *DB) {
		Register[Schliessfach](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[Schliessfach]("Daten"))
	}, siegelSchluessel)
	return err
}

// Eine ältere Instanz prüft nur über ihren Index: Er bleibt, bis sie weg ist.
func TestEncryptFieldsLaesstAelterenInstanzenDieEindeutigkeit(t *testing.T) {
	t.Parallel()
	type Briefkasten struct {
		ID    ID     `orm:"pk"`
		Mail  string `orm:"unique"`
		Stich string `orm:"index"`
	}
	bg := context.Background()
	store := newTestStore(t)
	alt := mussStarten(t, store, func(db *DB) { Register[Briefkasten](db, CRUD()) })
	mussEinfuegen(t, alt, einzelTenant, &Briefkasten{Mail: "a@b.de"})
	neu, err := briefkastenNeu(t, store)
	mussOk(t, err)

	spaeter := &Briefkasten{Mail: "c@d.de"}
	mussOk(t, retryConflicts(bg, func() error { return Repo[Briefkasten](alt).Insert(einzelTenant, spaeter) }))
	err = Repo[Briefkasten](alt).Insert(einzelTenant, &Briefkasten{Mail: "c@d.de"})
	if !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("zweite gleiche Adresse über die ältere Instanz: %v", err)
	}

	mussOk(t, alt.Close())
	mussOk(t, neu.FinalizeMigration(bg, 2))
	got, err := neu.dial.columnIndexes(neu.q(), "briefkasten", "mail")
	if err != nil || len(got) != 0 {
		t.Errorf("Indizes nach dem Abschluss: %v (%v)", got, err)
	}
	if wert := rohwert(t, neu, "briefkasten", "mail", spaeter.ID.String()); !looksEncrypted(wert) {
		t.Errorf("Wert der älteren Instanz blieb Klartext")
	}
}
