package orm

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func zahl(s string) map[string]any {
	return map[string]any{"n": []any{json.Number(s), "1e999 ist hier Text"}}
}

// Eine JSON-Zahl außerhalb von float64 oder mit mehr als 400 ausgeschriebenen
// Stellen stünde in der Datenbank um ein Vielfaches länger da als geschrieben.
func TestJsonZahlenHabenEineGrenze(t *testing.T) {
	t.Parallel()
	db, ctx := grenzDB(t)
	repo := Repo[GrenzAkte](db)
	a := &GrenzAkte{Werte: zahl("1")}
	legeAn(t, db, ctx, a)

	for _, s := range []string{
		"1e400", "-1E+100000", "1e-500", "0.0000000001e-395", "0e-100000", "1e99999999999999999999", "1e-99999999999999999999",
		"1" + strings.Repeat("0", 400), "0." + strings.Repeat("0", 400) + "1",
	} {
		neu := &GrenzAkte{Werte: zahl(s)}
		for weg, err := range map[string]error{
			"Insert":     repo.Insert(ctx, neu),
			"InsertMany": repo.InsertMany(ctx, []*GrenzAkte{{Werte: zahl(s)}}),
			"Upsert":     repo.Upsert(ctx, &GrenzAkte{ID: a.ID, Werte: zahl(s)}),
			"Update":     repo.Update(ctx, &GrenzAkte{ID: a.ID, Werte: zahl(s)}),
		} {
			if !errors.Is(err, ErrInvalidValue) {
				t.Errorf("%s %.20s: %v, erwartet ErrInvalidValue", weg, s, err)
			}
		}
		_, err := repo.Query(ctx).UpdateSet(Set("Werte", zahl(s)))
		if !errors.Is(err, ErrInvalidValue) {
			t.Errorf("UpdateSet %.20s: %v, erwartet ErrInvalidValue", s, err)
		}
	}
	for _, s := range []string{"1e308", "1.5e-398", "-0.5", "123456789012345678901234567890", strings.Repeat("9", 300)} {
		if err := repo.Insert(ctx, &GrenzAkte{Werte: zahl(s)}); err != nil {
			t.Errorf("%.20s: %v", s, err)
		}
	}
}

// Schon gespeicherte Zahlen über der Grenze bleiben beim Ändern anderer Felder.
func TestGespeicherteGrosseZahlBleibtAenderbar(t *testing.T) {
	t.Parallel()
	db, ctx := grenzDB(t)
	a := &GrenzAkte{Name: "alt"}
	legeAn(t, db, ctx, a)
	stored := `{"n":1` + strings.Repeat("0", 450) + `}`
	mustExec(t, db, `UPDATE "grenz_akte" SET "werte" = ?`, stored)

	a.Werte = map[string]any{"n": json.Number("1e450")}
	a.Name = "neu"
	mussOk(t, Repo[GrenzAkte](db).Update(ctx, a))
	a.Name = "neuer"
	mussOk(t, Repo[GrenzAkte](db).Upsert(ctx, a))

	a.Werte = map[string]any{"n": json.Number("1e451")}
	if err := Repo[GrenzAkte](db).Update(ctx, a); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("geänderte Zahl: %v, erwartet ErrInvalidValue", err)
	}
}
