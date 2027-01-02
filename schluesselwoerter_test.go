package orm

import (
	"context"
	"testing"
)

// SQL-Schlüsselwörter sind als Modell- und Feldnamen zugesagt: Alle Bezeichner sind gequotet.
func TestSchluesselwoerterAlsNamen(t *testing.T) {
	t.Parallel()
	type Order struct {
		ID         ID     `orm:"pk"`
		Select     string `orm:"unique"`
		From       string `orm:"index"`
		Where      string `orm:"prefix"`
		Group      string `orm:"default=a,enum=a|b"`
		Table      int64
		Limit      int64
		Offset     int64
		Check      bool
		Default    *string
		References string
		Primary    string `orm:"encrypted,lookup"`
		Key        []byte
		Version    int64 `orm:"version"`
	}
	type Select struct {
		ID    ID `orm:"pk"`
		Order ID `orm:"ref=Order,ondelete=cascade"`
		Join  string
		Union string
		Desc  string
		To    string
	}
	type User struct {
		ID     ID     `orm:"pk"`
		Grant  string `orm:"unique"`
		Window string
		Column string
		All    string
		Index  string `orm:"index"`
	}
	store := newTestStore(t)
	setup := func(db *DB) {
		Register[Order](db, CRUD(), Index("Table", "Limit"), Unique("Offset", "From"))
		Register[Select](db, CRUD())
		Register[User](db, CRUD())
	}
	schluessel := Encryption(StaticKey(testKey(3)))
	db := mussStarten(t, store, setup, schluessel)
	ctx := einMandant(context.Background())
	o := &Order{Select: "eins", From: "f", Where: "wohin", Table: 1, Primary: "geheim", Key: []byte{1}}
	mussEinfuegen(t, db, ctx, o)
	mussEinfuegen(t, db, ctx, &Select{Order: o.ID, Join: "j", Union: "u", Desc: "d", To: "t"})
	mussEinfuegen(t, db, ctx, &User{Grant: "g", Window: "w", Column: "c", All: "a", Index: "i"})

	treffer, err := Repo[Order](db).Query(ctx).Where(And(Eq("Select", "eins"), Eq("Primary", "geheim"),
		Prefix("Where", "woh"))).OrderBy("Table", Asc).All()
	mussOk(t, err)
	if len(treffer) != 1 || treffer[0].Group != "a" {
		t.Fatalf("Suche: %+v", treffer)
	}
	o.Where, o.Offset = "woanders", 7
	mussOk(t, Repo[Order](db).Update(ctx, o))
	mussOk(t, Repo[Order](db).Upsert(ctx, o))

	db = mussStarten(t, store, setup, schluessel)
	gelesen := mussLesen[Order](t, db, ctx, o.ID)
	if gelesen.Where != "woanders" || gelesen.Offset != 7 || gelesen.Primary != "geheim" {
		t.Fatalf("nach Neustart: %+v", gelesen)
	}
	mussOk(t, Repo[Order](db).Delete(ctx, o.ID))
	rest, err := Repo[Select](db).Query(ctx).All()
	mussOk(t, err)
	if len(rest) != 0 {
		t.Fatalf("Kaskade: %+v", rest)
	}
}
