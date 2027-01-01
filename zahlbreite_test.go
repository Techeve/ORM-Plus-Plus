package orm

import (
	"bytes"
	"context"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
)

type Zahlbreiten struct {
	ID        ID `orm:"pk"`
	Int8      int8
	Int16     int16
	Int32     int32
	Uint8     uint8
	Uint16    uint16
	Uint32    uint32
	Uint64    uint64
	Uint      uint
	Float32   float32
	OptAcht   *int8
	OptWort   *uint32
	OptFliess *float32
}

func randwerte() []*Zahlbreiten {
	acht, wort, fliess := int8(math.MinInt8), uint32(math.MaxUint32), float32(-math.MaxFloat32)
	return []*Zahlbreiten{
		{Int8: math.MinInt8, Int16: math.MinInt16, Int32: math.MinInt32, Float32: -math.MaxFloat32, OptAcht: &acht},
		{
			Int8: math.MaxInt8, Int16: math.MaxInt16, Int32: math.MaxInt32,
			Uint8: math.MaxUint8, Uint16: math.MaxUint16, Uint32: math.MaxUint32,
			Uint64: math.MaxInt64, Uint: math.MaxInt64, Float32: math.MaxFloat32,
			OptWort: &wort, OptFliess: &fliess,
		},
	}
}

// Ein Wert, den das Feld nicht fasst, ist ein Fehler und wird nicht gekürzt.
func TestLesenLehntZuBreiteZahlenAb(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Zahlbreiten](db, CRUD()) })
	rows := randwerte()
	mussEinfuegen(t, db, einzelTenant, rows...)
	for _, row := range rows {
		if got := mussLesen[Zahlbreiten](t, db, einzelTenant, row.ID); !reflect.DeepEqual(got, row) {
			t.Fatalf("Randwerte: %+v, erwartet %+v", got, row)
		}
	}
	for _, fall := range []struct {
		spalte, typ string
		werte       []any
	}{
		{"int8", "int8", []any{int64(128), int64(-129)}},
		{"int16", "int16", []any{int64(math.MaxInt16) + 1, int64(math.MinInt16) - 1}},
		{"int32", "int32", []any{int64(math.MaxInt32) + 1, int64(math.MinInt32) - 1}},
		{"uint8", "uint8", []any{int64(256), int64(-1)}},
		{"uint16", "uint16", []any{int64(math.MaxUint16) + 1, int64(-1)}},
		{"uint32", "uint32", []any{int64(math.MaxUint32) + 1, int64(-1)}},
		{"float32", "float32", []any{1e39, -1e39}},
		{"opt_acht", "int8", []any{int64(256)}},
		{"opt_wort", "uint32", []any{int64(-1)}},
		{"opt_fliess", "float32", []any{1e39}},
	} {
		for _, wert := range fall.werte {
			row := &Zahlbreiten{}
			mussEinfuegen(t, db, einzelTenant, row)
			setzeSpalte(t, db, "zahlbreiten", fall.spalte, row.ID, wert)
			_, err := Repo[Zahlbreiten](db).Get(einzelTenant, row.ID)
			if !errors.Is(err, ErrInvalidValue) {
				t.Errorf("%s = %v: %v, erwartet ErrInvalidValue", fall.spalte, wert, err)
				continue
			}
			for _, teil := range []string{"Zahlbreiten." + fall.spalte, "in " + fall.typ} {
				if !strings.Contains(err.Error(), teil) {
					t.Errorf("%s = %v: %q nennt %q nicht", fall.spalte, wert, err, teil)
				}
			}
		}
	}
}

// Frühere Versionen speicherten Werte über MaxInt64 als negative Zahl.
func TestFruehereGrosseUint64BleibenLesbar(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Zahlbreiten](db, CRUD()) })
	row := &Zahlbreiten{}
	mussEinfuegen(t, db, einzelTenant, row)
	setzeSpalte(t, db, "zahlbreiten", "uint64", row.ID, int64(-1))
	if got := mussLesen[Zahlbreiten](t, db, einzelTenant, row.ID); got.Uint64 != math.MaxUint64 {
		t.Errorf("Uint64 = %d", got.Uint64)
	}
}

func TestAbfragenUndExportMeldenZuBreiteZahlen(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Zahlbreiten](db, CRUD()) })
	tenant := neuerTenant(t, db, "Z")
	ctx := WithTenant(context.Background(), tenant)
	ids := []ID{NewID(), NewID(), NewID()}
	slices.SortFunc(ids, func(a, b ID) int { return strings.Compare(a.String(), b.String()) })
	kaputt := &Zahlbreiten{ID: ids[1]} // die mittlere beim Blättern
	mussEinfuegen(t, db, ctx, &Zahlbreiten{ID: ids[0]}, kaputt, &Zahlbreiten{ID: ids[2]})
	setzeSpalte(t, db, "zahlbreiten", "int8", kaputt.ID, int64(256))

	abfrage := func() QueryBuilder[Zahlbreiten] { return Query[Zahlbreiten](db, ctx).OrderBy("ID", Asc) }
	if _, err := abfrage().All(); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("All: %v", err)
	}
	if _, err := abfrage().Where(Eq("ID", kaputt.ID)).First(); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("First: %v", err)
	}
	gelesen, fehler := 0, 0
	for e, err := range abfrage().Iter() {
		switch {
		case err == nil:
			gelesen++
		case e == nil && errors.Is(err, ErrInvalidValue):
			fehler++
		default:
			t.Errorf("Iter: %+v, %v", e, err)
		}
	}
	if gelesen != 1 || fehler != 1 {
		t.Errorf("Iter: %d Zeilen und %d Fehler, erwartet je 1", gelesen, fehler)
	}
	var out bytes.Buffer
	if err := db.Tenants().Export(context.Background(), tenant, &out); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("Export: %v", err)
	}
}

type Pegelstand struct {
	ID    ID `orm:"pk"`
	Stand int64
}

type PegelstandV1 struct {
	ID    ID `orm:"pk"`
	Stand int8
}

type Messstelle struct {
	ID    ID `orm:"pk"`
	Stand int64
}

// Die alte Form fasst den gespeicherten Wert nicht: Die Zeile wartet, die übrigen kommen an.
func TestBackfillStelltZuBreiteZahlenZurueck(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussAnlage(t, store, 1, func(db *DB) { Register[Pegelstand](db, CRUD()) })
	passt, zuBreit := &Pegelstand{Stand: 100}, &Pegelstand{Stand: 256}
	mussEinfuegen(t, alt, einzelTenant, passt, zuBreit)

	neu := mussAnlage(t, store, 2, func(db *DB) {
		Register[Messstelle](db, CRUD())
		MigrationTo(db, 2, ReplaceModel[PegelstandV1, Messstelle](
			func(_ context.Context, old PegelstandV1) (Messstelle, error) {
				return Messstelle{Stand: int64(old.Stand)}, nil
			}))
	})
	mussOk(t, alt.Close())
	nlNachlauf(t, neu)

	if got := mussLesen[Messstelle](t, neu, einzelTenant, passt.ID); got.Stand != 100 {
		t.Errorf("Stand = %d, erwartet 100", got.Stand)
	}
	if wartend := nlWartend(t, neu); !strings.Contains(wartend, zuBreit.ID.String()+": ") ||
		!strings.Contains(wartend, "PegelstandV1.stand") {
		t.Errorf("Warteschlange:\n%s", wartend)
	}
	if err := neu.FinalizeMigration(context.Background(), 2); !errors.Is(err, ErrMigrationPending) {
		t.Errorf("FinalizeMigration: %v, erwartet ErrMigrationPending", err)
	}
}
