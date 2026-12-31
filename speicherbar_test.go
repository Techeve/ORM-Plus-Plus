package orm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// Merkblatt trägt je eine Textspalte, eine freie und eine wörtliche JSON-Spalte.
type Merkblatt struct {
	ID     ID              `orm:"pk"`
	Text   string          `orm:"index"`
	Frei   any             `orm:"json"`
	Roh    json.RawMessage `orm:"json"`
	Geheim string          `orm:"encrypted"`
}

func merkblattDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db, err := Open(newTestStore(t)(), Encryption(StaticKey(testKey(3))))
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Merkblatt](db, CRUD())
	Register[Ticket](db, EventSourced(), ticketEvents())
	mussOk(t, db.Migrate(context.Background()))
	_, ctx := pruefTenant(t, db)
	return db, ctx
}

// geschachtelt liefert Listen in der gegebenen Tiefe.
func geschachtelt(tiefe int) string {
	return strings.Repeat("[", tiefe) + strings.Repeat("]", tiefe)
}

// Text mit NUL-Byte oder ungültigem UTF-8 und zu tiefes JSON nimmt keine Datenbank an.
func TestNichtSpeicherbareWerteWerdenAbgelehnt(t *testing.T) {
	t.Parallel()
	db, ctx := merkblattDB(t)
	faelle := map[string]*Merkblatt{
		"NUL im Text":              {Text: "a\x00b"},
		"ungültiges UTF-8":         {Text: "a\xffb"},
		"NUL im JSON-Wert":         {Frei: map[string]any{"a": "x\x00"}},
		"NUL im JSON-Schlüssel":    {Frei: map[string]any{"x\x00": 1}},
		"NUL in wörtlichem JSON":   {Roh: json.RawMessage(`"\u0000"`)},
		"UTF-8 in wörtlichem JSON": {Roh: json.RawMessage("\"a\xffb\"")},
		"zu tief":                  {Roh: json.RawMessage(geschachtelt(maxJSONDepth + 1))},
	}
	for name, blatt := range faelle {
		if err := Repo[Merkblatt](db).Insert(ctx, blatt); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s: %v, erwartet ErrInvalidValue", name, err)
		}
	}
	erlaubt := &Merkblatt{Text: "Zeile\n\t€", Frei: `\u0000 als Text`, Roh: json.RawMessage(geschachtelt(maxJSONDepth)),
		Geheim: "a\x00b"}
	mussOk(t, Repo[Merkblatt](db).Insert(ctx, erlaubt))
	_, err := Query[Merkblatt](db, ctx).Where(Eq("Text", "a\x00b")).All()
	if !errors.Is(err, ErrInvalidValue) {
		t.Errorf("Abfrage: %v, erwartet ErrInvalidValue", err)
	}
}

// Für Ereignis-Payloads gilt dasselbe wie für Spalten.
func TestNichtSpeicherbarePayloadsWerdenAbgelehnt(t *testing.T) {
	t.Parallel()
	db, ctx := merkblattDB(t)
	tk := New[Ticket](db)
	if _, err := tk.Append(ctx, NoteAdded{Note: "a\x00b"}); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("NUL: %v, erwartet ErrInvalidValue", err)
	}
	_, err := tk.Append(ctx, TicketOpened{Title: `\u0000 als Text`})
	mussOk(t, err)
}

// Text, der schon so in der Datenbank steht, hält weder Änderungen an anderen Feldern noch
// Sicherungen auf.
func TestVorhandenerTextBleibtNutzbar(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, ctx := merkblattDB(t)
	if !db.dial.keepsAnyText() {
		t.Skip("die Datenbank nimmt solchen Text gar nicht an")
	}
	tenant, _ := tenantFrom(ctx)
	blatt := &Merkblatt{Text: "alt", Frei: "x", Roh: json.RawMessage(`1`), Geheim: "g"}
	mussOk(t, Repo[Merkblatt](db).Insert(ctx, blatt))
	setzeSpalte(t, db, "merkblatt", "text", blatt.ID, "a\x00b")
	setzeSpalte(t, db, "merkblatt", "roh", blatt.ID, `{"a":1,"a":"\u0000"}`)

	got := mussLesen[Merkblatt](t, db, ctx, blatt.ID)
	got.Geheim = "neu"
	mussOk(t, Repo[Merkblatt](db).Update(ctx, got))
	got.Geheim = "noch neuer"
	mussOk(t, Repo[Merkblatt](db).Upsert(ctx, got))
	got.Text = "c\x00d"
	if err := Repo[Merkblatt](db).Update(ctx, got); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("neuer unzulässiger Text: %v", err)
	}

	strom := export(t, db, tenant)
	mussOk(t, db.Tenants().Archive(bg, tenant))
	mussOk(t, db.Tenants().Import(bg, tenant, bytes.NewReader(strom)))
	if zurueck := mussLesen[Merkblatt](t, db, ctx, blatt.ID); zurueck.Text != "a\x00b" || zurueck.Geheim != "noch neuer" {
		t.Errorf("nach dem Import: %+v", zurueck)
	}
}
