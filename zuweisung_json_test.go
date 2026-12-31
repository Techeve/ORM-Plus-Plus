package orm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
)

type JsonAkte struct {
	ID   ID             `orm:"pk"`
	Tags []string       `orm:"json,required"`
	Meta map[string]int `orm:"json"`
}

func TestUpdateSetPruefstJsonWerte(t *testing.T) {
	t.Parallel()
	db := syncDB(t, newTestStore(t), nil, func(db *DB) { Register[JsonAkte](db, CRUD()) })
	ctx := WithTenant(context.Background(), SingleTenant)
	a := &JsonAkte{Tags: []string{"a"}, Meta: map[string]int{"a": 1}}
	legeAn(t, db, ctx, a)
	setze := func(field string, value any) error {
		_, err := Repo[JsonAkte](db).Query(ctx).Where(Eq("ID", a.ID)).UpdateSet(Set(field, value))
		return err
	}

	for _, c := range []struct {
		field string
		value any
		want  error
	}{
		{"Meta", "kaputt", ErrInvalidValue},
		{"Meta", "", ErrInvalidValue},
		{"Meta", `{"a":"x"}`, ErrInvalidValue},
		{"Meta", `{"a":1} {}`, ErrInvalidValue},
		{"Meta", []string{"a"}, ErrInvalidValue},
		{"Meta", 7, ErrInvalidValue},
		{"Tags", "null", ErrRequiredField},
		{"Tags", json.RawMessage(`{"a":1}`), ErrInvalidValue},
	} {
		if err := setze(c.field, c.value); !errors.Is(err, c.want) {
			t.Errorf("%s = %v: %v, erwartet %v", c.field, c.value, err, c.want)
		}
	}
	mussLesen[JsonAkte](t, db, ctx, a.ID) // bleibt lesbar

	mussOk(t, setze("Meta", `{"b":2}`))
	mussOk(t, setze("Tags", []byte(`["b","c"]`)))
	got := mussLesen[JsonAkte](t, db, ctx, a.ID)
	if fmt.Sprint(got.Meta, got.Tags) != "map[b:2] [b c]" {
		t.Fatalf("aus JSON-Text: %v %v", got.Meta, got.Tags)
	}
	mussOk(t, setze("Meta", map[string]any{"c": 3}))
	mussOk(t, setze("Tags", &[]string{"d"}))
	got = mussLesen[JsonAkte](t, db, ctx, a.ID)
	if fmt.Sprint(got.Meta, got.Tags) != "map[c:3] [d]" {
		t.Fatalf("aus Werten: %v %v", got.Meta, got.Tags)
	}
	mussOk(t, setze("Meta", "null"))
	if got = mussLesen[JsonAkte](t, db, ctx, a.ID); got.Meta != nil {
		t.Fatalf("geleert: %v", got.Meta)
	}
}
