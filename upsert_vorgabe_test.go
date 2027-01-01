package orm

import (
	"context"
	"testing"
	"time"
)

type Schalter struct {
	ID       ID        `orm:"pk"`
	Name     string    `orm:"required"`
	Aktiv    bool      `orm:"default=true"`
	Stufe    int       `orm:"default=5"`
	Kanal    string    `orm:"default=mail"`
	Art      string    `orm:"enum=a|b,default=a"`
	Herkunft string    `orm:"default=api,immutable"`
	Seit     time.Time `orm:"autocreate"`
	Angelegt time.Time `orm:"autocreate,immutable"`
	Version  int64     `orm:"version"`
}

// jedeUpsertForm deckt die drei Schreibwege ab: ein Statement, zweistufig auf
// Geo-Modellen und versiegelt.
func jedeUpsertForm(t *testing.T, fn func(t *testing.T, db *DB, ctx context.Context)) {
	for name, form := range map[string]struct {
		regions []RegionDecl
		opts    []ModelOption
	}{
		"ein Statement": {},
		"zweistufig":    {regions: []RegionDecl{Region("eu"), Region("na")}},
		"versiegelt":    {opts: []ModelOption{Verified()}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, err := Open(newTestStore(t)(), Encryption(StaticKey(testKey(1))))
			mussOk(t, err)
			t.Cleanup(func() { db.Close() })
			Register[Schalter](db, CRUD(), form.opts...)
			Topology(db, form.regions...)
			mussOk(t, db.Migrate(context.Background()))
			ctx := WithTenant(context.Background(), SingleTenant)
			if form.regions != nil {
				ctx = WithGeo(ctx, "eu")
			}
			fn(t, db, ctx)
		})
	}
}

func TestUpsertVorgabenNurBeimAnlegen(t *testing.T) {
	t.Parallel()
	jedeUpsertForm(t, func(t *testing.T, db *DB, ctx context.Context) {
		repo := Repo[Schalter](db)
		neu := &Schalter{Name: "neu"}
		mussOk(t, repo.Upsert(ctx, neu))
		got := mussLesen[Schalter](t, db, ctx, neu.ID)
		for _, s := range []*Schalter{neu, got} {
			if !s.Aktiv || s.Stufe != 5 || s.Kanal != "mail" || s.Herkunft != "api" || s.Seit.IsZero() || s.Angelegt.IsZero() {
				t.Fatalf("nach dem Anlegen: %+v", s)
			}
		}

		neu.Art = "b"
		mussOk(t, repo.Upsert(ctx, neu))

		leer := &Schalter{ID: neu.ID, Name: "leer"}
		mussOk(t, repo.Upsert(ctx, leer))
		got = mussLesen[Schalter](t, db, ctx, neu.ID)
		if got.Aktiv || got.Stufe != 0 || got.Kanal != "" {
			t.Fatalf("leere Werte nicht übernommen: %+v", got)
		}
		if got.Herkunft != "api" || !got.Angelegt.Equal(neu.Angelegt) || got.Version != 2 {
			t.Fatalf("unveränderliche Werte: %+v", got)
		}
		// Der Anlagezeitpunkt bleibt auch ohne immutable stehen.
		if !got.Seit.Equal(neu.Seit) || !leer.Seit.Equal(neu.Seit) {
			t.Fatalf("Seit: gespeichert %v, Objekt %v, erwartet %v", got.Seit, leer.Seit, neu.Seit)
		}
		// "" ist kein Wert der enum-Menge: Die Zeile behält ihren.
		if got.Art != "b" || leer.Art != "b" {
			t.Fatalf("enum: gespeichert %q, Objekt %q", got.Art, leer.Art)
		}
		// Das Objekt zeigt den gespeicherten Stand.
		if leer.Aktiv || leer.Stufe != 0 || leer.Kanal != "" ||
			leer.Herkunft != "api" || !leer.Angelegt.Equal(neu.Angelegt) || leer.Version != 2 {
			t.Fatalf("Objekt: %+v", leer)
		}
	})
}

// Ein Abbruch darf dem Objekt keine Vorgaben anhängen, die der nächste Versuch
// dann als gewollte Werte schriebe.
func TestUpsertVorgabenNachAbbruch(t *testing.T) {
	t.Parallel()
	jedeUpsertForm(t, func(t *testing.T, db *DB, ctx context.Context) {
		s := &Schalter{Name: "a"}
		mussOk(t, Repo[Schalter](db).Insert(ctx, &Schalter{ID: NewID(), Name: "b"}))
		abbruch := context.Canceled
		if err := db.Tx(ctx, func(tx Tx) error {
			mussOk(t, Repo[Schalter](tx).Upsert(ctx, s))
			return abbruch
		}); err != abbruch {
			t.Fatal(err)
		}
		if s.Aktiv || s.Stufe != 0 || s.Kanal != "" || s.Herkunft != "" || !s.Seit.IsZero() {
			t.Fatalf("Objekt nach Abbruch: %+v", s)
		}
	})
}

type Stempel struct {
	ID       ID        `orm:"pk"`
	Angelegt time.Time `orm:"autocreate,immutable"`
	Herkunft string    `orm:"default=api,immutable"`
	Stand    int64     `orm:"version,immutable"`
}

// Auch ohne änderbares Feld zeigt das Objekt nach Upsert die gespeicherte Zeile.
func TestUpsertOhneAenderbareFelderLiestDieZeileZurueck(t *testing.T) {
	t.Parallel()
	for name, form := range map[string]struct {
		regions []RegionDecl
		opts    []ModelOption
	}{
		"ein Statement": {},
		"zweistufig":    {regions: []RegionDecl{Region("eu"), Region("na")}},
		"versiegelt":    {opts: []ModelOption{Verified()}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := mussStarten(t, newTestStore(t), func(db *DB) {
				Register[Stempel](db, CRUD(), form.opts...)
				Topology(db, form.regions...)
			}, siegelSchluessel)
			ctx := einzelTenant
			if form.regions != nil {
				ctx = WithGeo(ctx, "eu")
			}
			erste := &Stempel{Herkunft: "import"}
			mussOk(t, Repo[Stempel](db).Upsert(ctx, erste))
			pruefe := func(s *Stempel) {
				t.Helper()
				if s.Herkunft != "import" || !s.Angelegt.Equal(erste.Angelegt) || s.Stand != 0 {
					t.Errorf("Objekt: %+v, gespeichert %+v", s, erste)
				}
			}
			for _, neu := range []*Stempel{
				{ID: erste.ID},
				{ID: erste.ID, Angelegt: time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC), Herkunft: "anders", Stand: 7},
			} {
				inTx := *neu
				mussOk(t, Repo[Stempel](db).Upsert(ctx, neu))
				pruefe(neu)
				mussOk(t, db.Tx(ctx, func(tx Tx) error { return Repo[Stempel](tx).Upsert(ctx, &inTx) }))
				pruefe(&inTx)
			}
		})
	}
}
