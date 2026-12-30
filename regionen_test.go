package orm

import (
	"context"
	"errors"
	"testing"
	"time"
)

// regionsZugriffe sind alle Wege, die auf die Heimatregion beschnitten werden.
func regionsZugriffe(t *testing.T, db *DB, ctx context.Context, note *Note, tk *Ticket) map[string]func() error {
	repo := Repo[Note](db)
	query := func() QueryBuilder[Note] { return repo.Query(ctx) }
	return map[string]func() error{
		"Get": func() error { _, err := repo.Get(ctx, note.ID); return err },
		"GetForUpdate": func() error {
			return db.Tx(context.Background(), func(tx Tx) error {
				_, err := Repo[Note](tx).GetForUpdate(ctx, note.ID)
				return err
			})
		},
		"Insert":       func() error { return repo.Insert(ctx, &Note{Text: "neu"}) },
		"Update":       func() error { return repo.Update(ctx, &Note{ID: note.ID, Text: "anders"}) },
		"Upsert":       func() error { return repo.Upsert(ctx, &Note{ID: note.ID, Text: "anders"}) },
		"Delete":       func() error { return repo.Delete(ctx, note.ID) },
		"All":          func() error { _, err := query().All(); return err },
		"First":        func() error { _, err := query().First(); return err },
		"Count":        func() error { _, err := query().Count(); return err },
		"Exists":       func() error { _, err := query().Exists(); return err },
		"UpdateSet":    func() error { _, err := query().UpdateSet(Set("Text", "anders")); return err },
		"Query.Delete": func() error { _, err := query().Delete(); return err },
		"Iter": func() error {
			for _, err := range query().Iter() {
				if err != nil {
					return err
				}
			}
			return nil
		},
		"Load":      func() error { _, err := Load[Ticket](ctx, db, tk.ID()); return err },
		"Append":    func() error { _, err := tk.Append(ctx, NoteAdded{Note: "neu"}); return err },
		"Refresh":   func() error { return tk.Refresh(ctx) },
		"AtVersion": func() error { _, err := tk.AtVersion(ctx, 1); return err },
		"AtTime":    func() error { _, err := tk.AtTime(ctx, time.Now()); return err },
		"History": func() error {
			for _, err := range tk.History(ctx) {
				if err != nil {
					return err
				}
			}
			return nil
		},
		"Stream": func() error {
			for _, err := range Stream[Ticket](ctx, db) {
				if err != nil {
					return err
				}
			}
			return nil
		},
	}
}

// Eine Region, die die Topologie nicht kennt, ist auf jedem Weg ein Fehler:
// Ohne ihn fiele die Beschneidung still weg und der Zugriff liefe über alle Regionen.
func TestUnbekannteRegionImKontext(t *testing.T) {
	t.Parallel()
	db, _ := geoTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))
	tenant := neuerTenant(t, db, "Mandant")
	gut := inRegion(tenant, "eu-central")
	note := &Note{Text: "bleibt"}
	if err := Repo[Note](db).Insert(gut, note); err != nil {
		t.Fatal(err)
	}
	tk := ticketMitNotiz(t, db, gut)

	falsch := inRegion(tenant, "mars")
	for name, zugriff := range regionsZugriffe(t, db, falsch, note, tk) {
		if err := zugriff(); !errors.Is(err, ErrRegionNotActive) {
			t.Errorf("%s: %v, erwartet ErrRegionNotActive", name, err)
		}
	}

	// Watch hat keinen Fehlerkanal: Er schließt sofort.
	ctx, stopp := context.WithCancel(falsch)
	defer stopp()
	select {
	case ce, offen := <-Watch[Ticket](ctx, db):
		if offen {
			t.Errorf("Watch liefert ein Event: %v", ce.Type)
		}
	case <-time.After(5 * time.Second):
		t.Error("Watch bleibt offen")
	}

	if got, err := Repo[Note](db).Get(gut, note.ID); err != nil || got.Text != "bleibt" {
		t.Errorf("Zeile verändert: %+v (%v)", got, err)
	}
}

// Ohne Topologie gibt es nichts zu beschneiden, WithGeo stört das Lesen nicht.
func TestRegionImKontextOhneTopologie(t *testing.T) {
	t.Parallel()
	db, ctx := geoTestDB(t, newTestStore(t))
	note := &Note{Text: "da"}
	if err := Repo[Note](db).Insert(ctx, note); err != nil {
		t.Fatal(err)
	}
	tenant := neuerTenant(t, db, "Mandant")
	tk := ticketMitNotiz(t, db, WithTenant(context.Background(), tenant))
	if _, err := Load[Ticket](inRegion(tenant, "mars"), db, tk.ID()); err != nil {
		t.Errorf("Load: %v", err)
	}
	if _, err := Repo[Note](db).Query(inRegion(tenant, "mars")).Count(); err != nil {
		t.Errorf("Count: %v", err)
	}
}
