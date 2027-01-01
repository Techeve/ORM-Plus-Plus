package orm

import (
	"bytes"
	"context"
	"testing"
	"time"
)

type Vorgaben struct {
	ID    ID      `orm:"pk"`
	An    bool    `orm:"default=true"`
	Aus   bool    `orm:"default=false"`
	Menge uint8   `orm:"default=7"`
	Kurs  float64 `orm:"default=1.5"`
	Art   string  `orm:"default=it's"`
	Frei  *bool   `orm:"default=true"`
}

func TestDefaultAufNeuerTabelle(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Vorgaben](db, CRUD()) })
	ctx := WithTenant(context.Background(), SingleTenant)
	repo := Repo[Vorgaben](db)
	v := &Vorgaben{}
	mussOk(t, repo.Insert(ctx, v))
	got, err := repo.Get(ctx, v.ID)
	mussOk(t, err)
	if !got.An || got.Aus || got.Menge != 7 || got.Kurs != 1.5 || got.Art != "it's" || got.Frei != nil {
		t.Fatalf("gelesen: %+v", got)
	}
}

// Bestandszeilen bekommen für jede neue Spalte den Wert, den ein Insert mit
// leerem Feld gespeichert hätte: lesbar und mit denselben Filtern zu finden.
func TestNeueSpaltenAufBestand(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]ModelOption{"ohne Hash": nil, "mit Hash": {Verified()}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			ctx := WithTenant(context.Background(), SingleTenant)
			var schreibeAlt func(*DB) error
			gen1 := mussStarten(t, store, func(db *DB) {
				type Posten struct {
					ID   ID `orm:"pk"`
					Text string
				}
				Register[Posten](db, CRUD(), opts...)
				SchemaVersion(db, 1)
				schreibeAlt = func(db *DB) error { return Repo[Posten](db).Insert(ctx, &Posten{Text: "alt"}) }
			}, siegelSchluessel)
			mussOk(t, schreibeAlt(gen1))
			mussOk(t, gen1.Close())

			type Posten struct {
				ID      ID `orm:"pk"`
				Text    string
				An      bool    `orm:"default=true"`
				Menge   uint8   `orm:"default=7"`
				Kurs    float64 `orm:"default=1.5"`
				Frei    *bool   `orm:"default=true"`
				Ab      time.Time
				Bis     *time.Time
				Fremd   ID
				Daten   []byte
				Geheim  []byte `orm:"encrypted"`
				Zaehler int
			}
			db := mussStarten(t, store, func(db *DB) {
				Register[Posten](db, CRUD(), opts...)
				SchemaVersion(db, 2)
			}, siegelSchluessel)
			repo := Repo[Posten](db)
			mussOk(t, repo.Insert(ctx, &Posten{Text: "neu"}))

			alle, err := repo.Query(ctx).OrderBy("Text", Asc).All()
			mussOk(t, err)
			if len(alle) != 2 {
				t.Fatalf("%d Zeilen statt 2", len(alle))
			}
			alt := alle[0]
			if !alt.An || alt.Menge != 7 || alt.Kurs != 1.5 || alt.Frei == nil || !*alt.Frei {
				t.Errorf("Startwerte: %+v", alt)
			}
			if !alt.Ab.IsZero() || alt.Bis != nil || !alt.Fremd.IsZero() || len(alt.Daten) != 0 || len(alt.Geheim) != 0 {
				t.Errorf("Leerwerte: %+v", alt)
			}
			for feld, wert := range map[string]any{"An": true, "Ab": time.Time{}, "Fremd": ID{}, "Daten": []byte(nil)} {
				n, err := repo.Query(ctx).Where(Eq(feld, wert)).Count()
				mussOk(t, err)
				if n != 2 {
					t.Errorf("Filter %s = %v findet %d Zeilen statt 2", feld, wert, n)
				}
			}
			mussOk(t, repo.Update(ctx, alt))
			ohneFunde(t, db)
		})
	}
}

func TestLeereBytesInPflichtfeld(t *testing.T) {
	t.Parallel()
	type Anhang struct {
		ID    ID `orm:"pk"`
		Daten []byte
		Frei  *[]byte
	}
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Anhang](db, CRUD()) })
	ctx := WithTenant(context.Background(), SingleTenant)
	repo := Repo[Anhang](db)
	a := &Anhang{}
	mussOk(t, repo.Insert(ctx, a))
	pruefe := func(want []byte) {
		t.Helper()
		got, err := repo.Get(ctx, a.ID)
		mussOk(t, err)
		if !bytes.Equal(got.Daten, want) || got.Frei != nil {
			t.Fatalf("gelesen: %+v", got)
		}
	}
	pruefe(nil)
	a.Daten = []byte("x")
	mussOk(t, repo.Update(ctx, a))
	pruefe([]byte("x"))
	_, err := repo.Query(ctx).Where(Eq("ID", a.ID)).UpdateSet(Set("Daten", []byte(nil)))
	mussOk(t, err)
	pruefe(nil)
	a.Daten = nil
	mussOk(t, repo.Upsert(ctx, a))
	pruefe(nil)
}

func TestDefaultAufZeigerWirdGeprueft(t *testing.T) {
	t.Parallel()
	type Falsch struct {
		ID ID   `orm:"pk"`
		N  *int `orm:"default=drei"`
	}
	if _, err := startDB(t, newTestStore(t), func(db *DB) { Register[Falsch](db, CRUD()) }); err == nil {
		t.Fatal("default=drei auf *int angenommen")
	}
}

// Frühere Stände füllten neue Zeit- und ID-Spalten mit ”.
func TestLeererTextAlsZeitUndID(t *testing.T) {
	t.Parallel()
	type Termin struct {
		ID    ID `orm:"pk"`
		Ab    time.Time
		Fremd ID
	}
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Termin](db, CRUD()) })
	ctx := WithTenant(context.Background(), SingleTenant)
	x := &Termin{Ab: time.Now(), Fremd: NewID()}
	mussEinfuegen(t, db, ctx, x)
	setzeSpalte(t, db, "termin", "ab", x.ID, "")
	setzeSpalte(t, db, "termin", "fremd", x.ID, "")
	if got := mussLesen[Termin](t, db, ctx, x.ID); !got.Ab.IsZero() || !got.Fremd.IsZero() {
		t.Fatalf("gelesen: %+v", got)
	}
}
