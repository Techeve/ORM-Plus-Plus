package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// Bekommt ein verschlüsseltes Feld nachträglich lookup, füllt Migrate die Suchwerte.

type Zutritt struct {
	ID   ID     `orm:"pk"`
	Mail string `orm:"encrypted,lookup,unique"`
}

var einzelTenant = WithTenant(context.Background(), SingleTenant)

// zutrittOhneSuche legt den Stand vor dem lookup-Tag an.
func zutrittOhneSuche(t *testing.T, store func() Driver, mails ...string) []ID {
	t.Helper()
	type Zutritt struct {
		ID   ID     `orm:"pk"`
		Mail string `orm:"encrypted"`
	}
	db := mussStarten(t, store, func(db *DB) { Register[Zutritt](db, CRUD()) }, siegelSchluessel)
	var ids []ID
	for _, mail := range mails {
		z := &Zutritt{Mail: mail}
		mussEinfuegen(t, db, einzelTenant, z)
		ids = append(ids, z.ID)
	}
	mussOk(t, db.Close())
	return ids
}

func zutrittMitSuche(t *testing.T, store func() Driver) (*DB, error) {
	t.Helper()
	return startDB(t, store, func(db *DB) {
		Register[Zutritt](db, CRUD())
		SchemaVersion(db, 2)
	}, siegelSchluessel)
}

func erwarteZutritt(t *testing.T, db *DB, mail string, id ID) {
	t.Helper()
	got, err := Query[Zutritt](db, einzelTenant).Where(Eq("Mail", mail)).First()
	if err != nil || got.ID != id {
		t.Errorf("Eq(%q): %+v (%v), erwartet %s", mail, got, err, id)
	}
}

func TestNachtraeglichesLookupFindetAlteZeilen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ids := zutrittOhneSuche(t, store, "Anna@example.org", "bert@example.org", "", "")
	db, err := zutrittMitSuche(t, store)
	mussOk(t, err)
	erwarteZutritt(t, db, "anna@example.org", ids[0])
	erwarteZutritt(t, db, "bert@example.org", ids[1])
	err = Repo[Zutritt](db).Insert(einzelTenant, &Zutritt{Mail: "ANNA@example.org"})
	if !errors.Is(err, ErrUniqueConflict) {
		t.Errorf("Dublette zum Bestand: %v", err)
	}
}

func TestNachtraeglichesLookupMeldetDublettenVorJederAenderung(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ids := zutrittOhneSuche(t, store, "anna@example.org", " ANNA@example.org")
	db, err := zutrittMitSuche(t, store)
	if !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("Migrate: %v", err)
	}
	for _, teil := range []string{"zutritt", ids[0].String(), ids[1].String()} {
		if !strings.Contains(err.Error(), teil) {
			t.Errorf("Meldung nennt %q nicht: %v", teil, err)
		}
	}
	cols, err := db.dial.tableColumns(db.q(), "zutritt")
	mussOk(t, err)
	for _, c := range cols {
		if c == "mail_lookup" {
			t.Error("Spalte wurde trotz Dubletten ergänzt")
		}
	}
	st, err := db.readSchemaState(context.Background())
	mussOk(t, err)
	if st.current != 1 || st.target == 2 {
		t.Errorf("Schemastand verändert: %+v", st)
	}
}

// So hinterließ ein früheres Upgrade den Bestand: Spalte und Index da, Suchwerte leer.
func TestFehlendeSuchwerteWerdenBeimStartErgaenzt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ids := zutrittOhneSuche(t, store, "anna@example.org", "bert@example.org")
	db, err := zutrittMitSuche(t, store)
	mussOk(t, err)
	mustExec(t, db, `UPDATE zutritt SET mail_lookup = NULL`)
	mustExec(t, db, `DELETE FROM ormpp_migration_progress WHERE step LIKE 'lookup-fill:%'`)
	mussOk(t, db.Close())
	db, err = zutrittMitSuche(t, store)
	mussOk(t, err)
	erwarteZutritt(t, db, "anna@example.org", ids[0])
	erwarteZutritt(t, db, "bert@example.org", ids[1])
}

// Eine Dublette, die am Index vorbei entstand, hält den Start einer laufenden Anlage nicht auf.
func TestDubletteOhneSuchwertLaesstDenStartZu(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ids := zutrittOhneSuche(t, store, "anna@example.org", "bert@example.org")
	db, err := zutrittMitSuche(t, store)
	mussOk(t, err)
	anna := rohwert(t, db, "zutritt", "mail", ids[0].String())
	bert := mussLesen[Zutritt](t, db, einzelTenant, ids[1])
	bert.Mail = "anna@example.org"
	neu, err := encryptValue(StaticKey(testKey(9)), []byte(bert.Mail), cellRef{table: "zutritt", tenant: SingleTenant.String(), pk: ids[1].String()}, "mail")
	mussOk(t, err)
	setzeRohwert(t, db, "zutritt", "mail", ids[1].String(), neu)
	setzeRohwert(t, db, "zutritt", "mail_lookup", ids[1].String(), nil)
	mussOk(t, db.Close())
	db, err = zutrittMitSuche(t, store)
	mussOk(t, err)
	erwarteZutritt(t, db, "anna@example.org", ids[0])
	if string(rohwert(t, db, "zutritt", "mail", ids[0].String())) != string(anna) {
		t.Error("erste Zeile verändert")
	}
}
