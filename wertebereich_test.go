package orm

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strconv"
	"testing"
	"time"
)

type Grenzwert struct {
	ID    ID `orm:"pk"`
	Am    time.Time
	Bis   *time.Time
	Wert  float64
	Fein  *float32
	Nr    uint64
	Extra *uint
}

func messDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db := mussAnlage(t, newTestStore(t), 1, func(db *DB) { Register[Grenzwert](db, CRUD()) })
	return db, einMandant(context.Background())
}

// unspeicherbar sind Werte, die eine Spalte nicht unverändert zurückgäbe.
func unspeicherbar() map[string]struct {
	feld string
	wert any
} {
	spaet := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	zone := time.Date(9999, 12, 31, 23, 59, 59, 0, time.FixedZone("west", -5*3600))
	frueh := time.Date(-1, 1, 1, 0, 0, 0, 0, time.UTC)
	klein := float32(math.Inf(1))
	gross := uint(math.MaxInt64) + 1
	return map[string]struct {
		feld string
		wert any
	}{
		"Jahr 10000":        {"Am", spaet},
		"Jahr 10000 in UTC": {"Bis", &zone},
		"Jahr vor 0":        {"Am", frueh},
		"NaN":               {"Wert", math.NaN()},
		"+Inf":              {"Wert", math.Inf(1)},
		"-Inf":              {"Wert", math.Inf(-1)},
		"float32 Inf":       {"Fein", &klein},
		"uint64 zu groß":    {"Nr", uint64(math.MaxInt64) + 1},
		"uint zu groß":      {"Extra", &gross},
	}
}

func setze(m *Grenzwert, feld string, wert any) {
	switch feld {
	case "Am":
		m.Am = wert.(time.Time)
	case "Bis":
		m.Bis = wert.(*time.Time)
	case "Wert":
		m.Wert = wert.(float64)
	case "Fein":
		m.Fein = wert.(*float32)
	case "Nr":
		m.Nr = wert.(uint64)
	case "Extra":
		m.Extra = wert.(*uint)
	}
}

func TestSchreibenLehntNichtSpeicherbareWerteAb(t *testing.T) {
	t.Parallel()
	db, ctx := messDB(t)
	repo := Repo[Grenzwert](db)
	bestand := &Grenzwert{}
	if err := repo.Insert(ctx, bestand); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	for name, fall := range unspeicherbar() {
		neu := &Grenzwert{}
		setze(neu, fall.feld, fall.wert)
		if err := repo.Insert(ctx, neu); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s: Insert: %v, erwartet ErrInvalidValue", name, err)
		}
		geaendert := *bestand
		setze(&geaendert, fall.feld, fall.wert)
		if err := repo.Update(ctx, &geaendert); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s: Update: %v, erwartet ErrInvalidValue", name, err)
		}
		if _, err := repo.Query(ctx).UpdateSet(Set(fall.feld, fall.wert)); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s: UpdateSet: %v, erwartet ErrInvalidValue", name, err)
		}
		if _, err := repo.Query(ctx).Where(Eq(fall.feld, fall.wert)).All(); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s: Abfrage: %v, erwartet ErrInvalidValue", name, err)
		}
	}
	if alle, err := repo.Query(ctx).All(); err != nil || len(alle) != 1 {
		t.Fatalf("All: %d Zeilen, %v", len(alle), err)
	}
}

func TestGrenzwerteBleibenSpeicherbar(t *testing.T) {
	t.Parallel()
	db, ctx := messDB(t)
	ende := time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
	gross := uint(math.MaxInt64)
	m := &Grenzwert{Am: ende, Wert: -math.MaxFloat64, Nr: math.MaxInt64, Extra: &gross}
	if err := Repo[Grenzwert](db).Insert(ctx, m); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	zurueck, err := Repo[Grenzwert](db).Get(ctx, m.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !zurueck.Am.Equal(ende) || zurueck.Wert != m.Wert || zurueck.Nr != m.Nr || *zurueck.Extra != gross {
		t.Fatalf("Get: %+v", zurueck)
	}
}

type Zaehlerstand struct {
	Aggregate

	Stand float64
}

type Abgelesen struct{ Text string }

func (z *Zaehlerstand) Apply(e Event) error {
	stand, err := strconv.ParseFloat(e.Payload.(Abgelesen).Text, 64)
	z.Stand = stand
	return err
}

func TestAppendMitNichtSpeicherbaremZustandSchreibtNichts(t *testing.T) {
	t.Parallel()
	db := mussAnlage(t, newTestStore(t), 1, func(db *DB) {
		Register[Zaehlerstand](db, EventSourced(), Events(E[Abgelesen]("zaehler.abgelesen")))
	})
	ctx := einMandant(context.Background())
	z := New[Zaehlerstand](db)
	if _, err := z.Append(ctx, Abgelesen{Text: "1"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if _, err := z.Append(ctx, Abgelesen{Text: "NaN"}); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Append NaN: %v, erwartet ErrInvalidValue", err)
	}
	inTx := db.Tx(ctx, func(tx Tx) error {
		geladen, err := Load[Zaehlerstand](ctx, tx, z.ID())
		if err != nil {
			return err
		}
		_, err = geladen.Append(ctx, Abgelesen{Text: "Inf"})
		return err
	})
	if !errors.Is(inTx, ErrInvalidValue) {
		t.Fatalf("Append in Tx: %v, erwartet ErrInvalidValue", inTx)
	}
	if _, err := z.Append(ctx, Abgelesen{Text: "2"}); err != nil {
		t.Fatalf("Append danach: %v", err)
	}
	geladen, err := Load[Zaehlerstand](ctx, db, z.ID())
	if err != nil || geladen.Version() != 2 || geladen.Stand != 2 {
		t.Fatalf("Load: %+v, %v", geladen, err)
	}
}

func TestVorgabeAusserhalbDesWertebereichsWirdAbgelehnt(t *testing.T) {
	t.Parallel()
	type vorgabe struct {
		typ  any
		text string
	}
	for _, v := range []vorgabe{
		{float64(0), "NaN"},
		{float32(0), "Inf"},
		{new(float64), "-Inf"},
		{uint64(0), "9223372036854775808"},
		{new(uint64), "9223372036854775808"},
		{new(time.Time), "10000-01-01T00:00:00Z"},
		{new(time.Time), "9999-12-31T23:59:59-05:00"},
		{new(time.Time), "-0001-01-01T00:00:00Z"},
	} {
		if _, err := parseDefault(reflect.TypeOf(v.typ), v.text); err == nil {
			t.Errorf("default %q für %T angenommen", v.text, v.typ)
		}
	}
	for _, v := range []vorgabe{
		{uint64(0), "9223372036854775807"},
		{new(time.Time), "2026-01-02T03:04:05Z"},
		{float64(0), "1.5"},
	} {
		if _, err := parseDefault(reflect.TypeOf(v.typ), v.text); err != nil {
			t.Errorf("default %q für %T: %v", v.text, v.typ, err)
		}
	}
}
