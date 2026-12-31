package orm

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"
)

// JSON mit doppelten Schlüsseln nimmt kein Schreibweg an; schon Gespeichertes bleibt nutzbar.

type Messbeleg struct {
	ID    ID `orm:"pk"`
	Name  string
	Werte json.RawMessage `orm:"json"`
}

type Sammlung struct {
	Aggregate
	Zuletzt json.RawMessage `orm:"json"`
	Anzahl  int
}

type Gesammelt struct{ Werte json.RawMessage }

func (s *Sammlung) Apply(e Event) error {
	if ev, ok := e.Payload.(Gesammelt); ok {
		if ev.Werte != nil {
			s.Zuletzt = ev.Werte
		}
		s.Anzahl++
	}
	return nil
}

func TestDoppelteSchluesselImJSONWerdenAbgelehnt(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Messbeleg](db, CRUD()) })
	ctx := WithTenant(context.Background(), SingleTenant)
	repo := Repo[Messbeleg](db)
	gut := &Messbeleg{Name: "gut", Werte: json.RawMessage(`{"a":1,"b":{"a":2}}`)}
	mussOk(t, repo.Insert(ctx, gut))
	doppelt := json.RawMessage(`[{"a":1,"\u0061":2}]`)
	setze := func(wert any) error {
		_, err := Query[Messbeleg](db, ctx).UpdateSet(Set("Werte", wert))
		return err
	}
	wege := map[string]func() error{
		"Insert":     func() error { return repo.Insert(ctx, &Messbeleg{Werte: doppelt}) },
		"InsertMany": func() error { return repo.InsertMany(ctx, []*Messbeleg{{Werte: doppelt}}) },
		"Update":     func() error { return repo.Update(ctx, &Messbeleg{ID: gut.ID, Werte: doppelt}) },
		"Upsert":     func() error { return repo.Upsert(ctx, &Messbeleg{ID: gut.ID, Werte: doppelt}) },
		"UpdateSet":  func() error { return setze(doppelt) },
		"Text":       func() error { return setze(string(doppelt)) },
	}
	for name, weg := range wege {
		if err := weg(); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%s: %v, erwartet ErrInvalidValue", name, err)
		}
	}
}

func TestAlterPayloadMitDoppeltenSchluesselnBleibtFaltbar(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Sammlung](db, EventSourced(), Events(E[Gesammelt]("gesammelt")))
	})
	ctx := WithTenant(context.Background(), SingleTenant)
	s := New[Sammlung](db)
	_, err := s.Append(ctx, Gesammelt{Werte: json.RawMessage(`{"a":1,"a":2}`)})
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("Append: %v, erwartet ErrInvalidValue", err)
	}
	s = New[Sammlung](db)
	_, err = s.Append(ctx, Gesammelt{Werte: json.RawMessage(`{"a":2}`)})
	mussOk(t, err)
	vonHand(t, db, `UPDATE "sammlung_events" SET "data" = '{"Werte":{"a":1,"a":2}}'`)
	geladen, err := Load[Sammlung](ctx, db, s.ID())
	mussOk(t, err)
	_, err = geladen.Append(ctx, Gesammelt{})
	mussOk(t, err)
	mussOk(t, RebuildProjection[Sammlung](ctx, db))
}

func TestNurFertigesJSONKannSchluesselDoppeltHaben(t *testing.T) {
	t.Parallel()
	type innen struct {
		Am   time.Time
		Wer  ID
		Text map[string][]string
	}
	type rund struct {
		N *rund
		I innen
	}
	for _, fall := range []struct {
		t    reflect.Type
		soll bool
	}{
		{reflect.TypeFor[rund](), false}, {reflect.TypeFor[map[ID]innen](), false}, {reflect.TypeFor[[]innen](), false},
		{reflect.TypeFor[json.RawMessage](), true}, {reflect.TypeFor[struct{ A []json.RawMessage }](), true},
		{reflect.TypeFor[map[string]any](), true}, {reflect.TypeFor[*struct {
			R *rund
			X any
		}](), true},
	} {
		if got := mayRepeatMembers(fall.t); got != fall.soll {
			t.Errorf("%s: %v, erwartet %v", fall.t, got, fall.soll)
		}
	}
}
