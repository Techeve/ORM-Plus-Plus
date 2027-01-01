package orm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

type Anschrift struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"index"`
	Mail string `orm:"encrypted,lookup"`
}

// anschriftDB legt "anna" und "bert" mit Adresse und "leer" ohne an.
func anschriftDB(t *testing.T) (*DB, context.Context, map[string]ID) {
	t.Helper()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Anschrift](db, CRUD()) }, siegelSchluessel)
	ctx := WithTenant(context.Background(), SingleTenant)
	ids := map[string]ID{}
	for name, mail := range map[string]string{"anna": "anna@example.org", "bert": "bert@example.org", "leer": ""} {
		k := &Anschrift{Name: name, Mail: mail}
		mussEinfuegen(t, db, ctx, k)
		ids[name] = k.ID
	}
	return db, ctx, ids
}

func anschriften(t *testing.T, db *DB, ctx context.Context, conds ...Cond) []string {
	t.Helper()
	q := Query[Anschrift](db, ctx).OrderBy("Name", Asc)
	for _, c := range conds {
		q.Where(c)
	}
	list, err := q.All()
	if err != nil {
		t.Fatalf("Abfrage: %v", err)
	}
	var out []string
	for _, k := range list {
		out = append(out, k.Name)
	}
	return out
}

func erwarteAnschriften(t *testing.T, db *DB, ctx context.Context, c Cond, want ...string) {
	t.Helper()
	if got := anschriften(t, db, ctx, c); !slices.Equal(got, want) {
		t.Errorf("%+v: %v, erwartet %v", c, got, want)
	}
}

func TestSuchwertAusLeerraumTrifftNichts(t *testing.T) {
	t.Parallel()
	db, ctx, _ := anschriftDB(t)
	blank := "  \t"
	for _, c := range []Cond{Eq("Mail", " "), Eq("Mail", &blank), In("Mail", " ", blank), Not(Ne("Mail", " "))} {
		erwarteAnschriften(t, db, ctx, c)
	}
	alle := []string{"anna", "bert", "leer"}
	erwarteAnschriften(t, db, ctx, Ne("Mail", " "), alle...)
	erwarteAnschriften(t, db, ctx, Not(Eq("Mail", " ")), alle...)
	erwarteAnschriften(t, db, ctx, In("Mail", " ", "ANNA@example.org"), "anna")
	erwarteAnschriften(t, db, ctx, Eq("Mail", ""), "leer")
	erwarteAnschriften(t, db, ctx, Eq("Mail", nil), "leer")
}

// ohneSuchwert stellt die Zeile her, die eine Instanz ohne Suchfeld schreibt.
func ohneSuchwert(t *testing.T, db *DB, id ID) {
	t.Helper()
	setzeSpalte(t, db, "anschrift", "mail_lookup", id, nil)
}

func TestZeileMitWertOhneSuchwertGiltNichtAlsLeer(t *testing.T) {
	t.Parallel()
	db, ctx, ids := anschriftDB(t)
	ohneSuchwert(t, db, ids["anna"])
	for _, c := range []Cond{IsNull("Mail"), Eq("Mail", ""), Eq("Mail", nil), In("Mail", nil), Not(NotNull("Mail"))} {
		erwarteAnschriften(t, db, ctx, c, "leer")
	}
	erwarteAnschriften(t, db, ctx, Or(IsNull("Mail"), Eq("Name", "bert")), "bert", "leer")
	erwarteAnschriften(t, db, ctx, And(IsNull("Mail"), Eq("Name", "anna")))
}

func TestFirstUeberspringtZeilenOhneSuchwert(t *testing.T) {
	t.Parallel()
	db, ctx, ids := anschriftDB(t)
	ohneSuchwert(t, db, ids["anna"])
	got, err := Query[Anschrift](db, ctx).Where(IsNull("Mail")).OrderBy("Name", Asc).First()
	if err != nil || got.Name != "leer" {
		t.Fatalf("First: %+v (%v)", got, err)
	}
}

func TestMassenaenderungVerschontZeilenMitWertOhneSuchwert(t *testing.T) {
	t.Parallel()
	db, ctx, ids := anschriftDB(t)
	ohneSuchwert(t, db, ids["anna"])
	if n, err := Query[Anschrift](db, ctx).Where(IsNull("Mail")).Delete(); err == nil {
		t.Fatalf("Delete traf %d Zeilen ohne Fehler", n)
	}
	if _, err := Query[Anschrift](db, ctx).Where(Eq("Mail", "")).UpdateSet(Set("Name", "x")); err == nil {
		t.Fatal("UpdateSet ohne Fehler")
	}
	erwarteAnschriften(t, db, ctx, NotNull("Name"), "anna", "bert", "leer")
}

// Ein Suchwert, der nicht zum Wert seiner Zeile gehört, fällt bei jeder Bedingung auf.
func TestFremderSuchwertFaelltBeiJederBedingungAuf(t *testing.T) {
	t.Parallel()
	db, ctx, ids := anschriftDB(t)
	bert := spalte(t, db, "anschrift", "mail_lookup", ids["bert"])
	setzeSpalte(t, db, "anschrift", "mail_lookup", ids["anna"], []byte(bert))
	for _, c := range []Cond{
		Ne("Mail", "carl@example.org"), Not(Eq("Mail", "carl@example.org")), NotNull("Mail"), Not(IsNull("Mail")),
	} {
		_, err := Query[Anschrift](db, ctx).Where(c).All()
		if err == nil || !strings.Contains(err.Error(), "Suchindex passt nicht") {
			t.Errorf("%+v: %v", c, err)
		}
	}
	setzeSpalte(t, db, "anschrift", "mail_lookup", ids["leer"], []byte(bert))
	if _, err := Query[Anschrift](db, ctx).Where(NotNull("Mail")).Delete(); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("Delete: %v", err)
	}
}
