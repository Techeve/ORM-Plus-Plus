package orm

import (
	"context"
	"errors"
	"testing"
	"time"
)

type ZuwName string

type ZuwBlatt struct {
	ID      ID     `orm:"pk"`
	Titel   string `orm:"required"`
	Eigner  *ID    `orm:"ref=User"`
	Seiten  int8
	Menge   uint
	Gewicht float64
	Anteil  float32
	Offen   bool
	Art     ZuwName `orm:"enum=a|b"`
	Notiz   *string
	Pflicht *string   `orm:"required"`
	Faellig time.Time `orm:"required"`
	Daten   []byte    `orm:"required"`
	Liste   []string  `orm:"required,json"`
	Geheim  string    `orm:"encrypted,required"`
	Mail    string    `orm:"encrypted,lookup"`
}

func zuwDB(t *testing.T) (*DB, context.Context, *ZuwBlatt) {
	t.Helper()
	db, err := Open(newTestStore(t)(), Encryption(StaticKey(testKey(1))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	Register[User](db, CRUD())
	Register[ZuwBlatt](db, CRUD())
	mussOk(t, db.Migrate(context.Background()))
	ctx := WithTenant(context.Background(), SingleTenant)
	pflicht := "p"
	b := &ZuwBlatt{Titel: "t", Art: "a", Pflicht: &pflicht, Faellig: time.Now(), Daten: []byte{1},
		Liste: []string{"x"}, Geheim: "g"}
	mussOk(t, Repo[ZuwBlatt](db).Insert(ctx, b))
	return db, ctx, b
}

func zuweisen(db *DB, ctx context.Context, field string, v any) error {
	_, err := Query[ZuwBlatt](db, ctx).UpdateSet(Set(field, v))
	return err
}

func TestZuweisungWandeltVerlustfrei(t *testing.T) {
	t.Parallel()
	db, ctx, b := zuwDB(t)
	u := mustInsertUser(t, db, ctx, "a@example.org")
	notiz := "n"
	for _, s := range []Assignment{
		Set("Seiten", int64(-7)), Set("Seiten", uint(7)), Set("Seiten", 7.0), Set("Menge", int8(3)),
		Set("Gewicht", 5), Set("Gewicht", float32(1.5)), Set("Anteil", 0.5), Set("Anteil", 2),
		Set("Offen", true), Set("Art", "b"), Set("Notiz", &notiz), Set("Notiz", nil),
		Set("Eigner", u.ID.String()), Set("Titel", ZuwName("neu")), Set("Mail", ZuwName("m@example.org")),
	} {
		if err := zuweisen(db, ctx, s.field, s.value); err != nil {
			t.Errorf("%s = %#v: %v", s.field, s.value, err)
		}
	}
	got, err := Repo[ZuwBlatt](db).Get(ctx, b.ID)
	if err != nil {
		t.Fatalf("Zeile unlesbar: %v", err)
	}
	if got.Seiten != 7 || got.Menge != 3 || got.Anteil != 2 || got.Art != "b" || got.Titel != "neu" ||
		got.Eigner == nil || *got.Eigner != u.ID || got.Mail != "m@example.org" {
		t.Fatalf("Werte: %+v", got)
	}
}

func TestZuweisungUnpassenderWertAbgelehnt(t *testing.T) {
	t.Parallel()
	db, ctx, b := zuwDB(t)
	for _, s := range []Assignment{
		Set("Seiten", 200), Set("Seiten", 1.5), Set("Seiten", "7"), Set("Menge", -1), Set("Menge", -1.0),
		Set("Gewicht", "1"), Set("Gewicht", int64(1<<53+1)), Set("Anteil", 0.1), Set("Offen", 1),
		Set("Titel", 7), Set("Notiz", 7), Set("Art", "c"), Set("Faellig", "morgen"),
		Set("Daten", "abc"), Set("Eigner", "kein-schlüssel"), Set("Eigner", 7), Set("Geheim", 7), Set("Mail", 7),
		Set("Seiten", nil),
	} {
		if err := zuweisen(db, ctx, s.field, s.value); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s = %#v: %v, erwartet ErrInvalidValue", s.field, s.value, err)
		}
	}
	if _, err := Repo[ZuwBlatt](db).Get(ctx, b.ID); err != nil {
		t.Fatalf("Zeile unlesbar: %v", err)
	}
}

// Auch als Text bleibt ein Verweis ein Verweis und wird geprüft.
func TestZuweisungPrueftVerweisAlsText(t *testing.T) {
	t.Parallel()
	db, ctx, _ := zuwDB(t)
	other, err := db.Tenants().Create(context.Background(), TenantInfo{Name: "Zweiter"})
	mussOk(t, err)
	fremd := mustInsertUser(t, db, WithTenant(context.Background(), other.ID), "f@example.org")
	for _, v := range []any{fremd.ID.String(), NewID().String(), fremd.ID, ZuwName(fremd.ID.String())} {
		if err := zuweisen(db, ctx, "Eigner", v); !errors.Is(err, ErrInvalidReference) {
			t.Errorf("%T: %v, erwartet ErrInvalidReference", v, err)
		}
	}
}

func TestZuweisungLeertKeinPflichtfeld(t *testing.T) {
	t.Parallel()
	db, ctx, _ := zuwDB(t)
	var keine *string
	for _, s := range []Assignment{
		Set("Titel", ""), Set("Titel", nil), Set("Titel", keine), Set("Pflicht", nil), Set("Pflicht", keine),
		Set("Faellig", time.Time{}), Set("Daten", []byte(nil)), Set("Daten", nil), Set("Liste", []string(nil)),
		Set("Geheim", ""), Set("Geheim", nil),
	} {
		if err := zuweisen(db, ctx, s.field, s.value); !errors.Is(err, ErrRequiredField) {
			t.Errorf("%s = %#v: %v, erwartet ErrRequiredField", s.field, s.value, err)
		}
	}
	// Wie beim Insert: ein Zeiger auf den Leerwert ist gesetzt.
	leer := ""
	mussOk(t, zuweisen(db, ctx, "Pflicht", &leer))
}
