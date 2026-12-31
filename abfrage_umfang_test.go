package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type GrenzAkte struct {
	ID    ID             `orm:"pk"`
	Name  string         `orm:"index"`
	Werte map[string]any `orm:"json"`
}

func grenzDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db := syncDB(t, newTestStore(t), nil, func(db *DB) { Register[GrenzAkte](db, CRUD()) })
	return db, WithTenant(context.Background(), SingleTenant)
}

func TestInHatEineObergrenze(t *testing.T) {
	t.Parallel()
	db, ctx := grenzDB(t)
	repo := Repo[GrenzAkte](db)
	legeAn(t, db, ctx, &GrenzAkte{Name: "n1"})
	namen := make([]any, 65535)
	for i := range namen {
		namen[i] = "n" + string(rune('0'+i%10))
	}
	if n, err := repo.Query(ctx).Where(In("Name", namen...)).Count(); err != nil || n != 1 {
		t.Errorf("65535 Werte: %d (%v)", n, err)
	}
	if _, err := repo.Query(ctx).Where(In("Name", append(namen, "x")...)).Count(); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("65536 Werte: %v, erwartet ErrInvalidValue", err)
	}
}

func TestMusterHabenEineObergrenze(t *testing.T) {
	t.Parallel()
	db, ctx := grenzDB(t)
	repo := Repo[GrenzAkte](db)
	legeAn(t, db, ctx, &GrenzAkte{Name: "ärger"})
	passt := "%" + strings.Repeat("ä", 998) + "%"
	if _, err := repo.Query(ctx).Where(Like("Name", passt)).Count(); err != nil {
		t.Errorf("1000 Zeichen: %v", err)
	}
	if _, err := repo.Query(ctx).Where(Like("Name", passt+"%")).Count(); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("1001 Zeichen: %v, erwartet ErrInvalidValue", err)
	}
	lang := "ä" + strings.Repeat("x", 1000)
	if _, err := repo.Query(ctx).Where(Prefix("Name", lang)).Count(); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("Wortanfang mit 1001 Zeichen: %v, erwartet ErrInvalidValue", err)
	}
}

type InAkte struct {
	ID    ID `orm:"pk"`
	Text  string
	Zahl  int64
	Mass  float64
	Aktiv bool
	Am    time.Time
	Roh   []byte
	Alias *string
	Mail  string `orm:"encrypted,lookup"`
}

// Jede Liste findet dasselbe, ob kurz oder lang.
func TestInFindetAlleArtenVonWerten(t *testing.T) {
	t.Parallel()
	db := syncOpen(t, newTestStore(t), nil, func(db *DB) {
		db.opts.keys = StaticKey(testKey(2))
		Register[InAkte](db, CRUD())
	})
	mussOk(t, db.Migrate(context.Background()))
	ctx := WithTenant(context.Background(), SingleTenant)
	am := time.Date(2026, 3, 4, 5, 6, 7, 8, time.UTC)
	alias := "a"
	e := &InAkte{Text: "ä\"\\", Zahl: 1 << 60, Mass: 2.5, Aktiv: true, Am: am, Roh: []byte{0, 1, 255}, Alias: &alias, Mail: "a@b.de"}
	legeAn(t, db, ctx, e)
	legeAn(t, db, ctx, &InAkte{Text: "anders", Roh: []byte{9}})

	for field, c := range map[string]struct{ hit, miss any }{
		"ID": {e.ID, NewID()}, "Text": {e.Text, "x"}, "Zahl": {int64(1 << 60), int64(7)}, "Mass": {2.5, 3},
		"Aktiv": {true, true}, "Am": {am, am.Add(time.Second)}, "Roh": {e.Roh, []byte{2}},
		"Alias": {&alias, "b"}, "Mail": {"a@b.de", "c@d.de"},
	} {
		for _, n := range []int{2, 3000} {
			values := make([]any, n)
			for i := range values {
				values[i] = c.miss
			}
			values[n-1] = c.hit
			count, err := Query[InAkte](db, ctx).Where(In(field, values...)).Count()
			if err != nil || count != 1 {
				t.Errorf("%s unter %d Werten: %d (%v)", field, n, count, err)
			}
		}
	}
	n, err := Query[InAkte](db, ctx).Where(Not(In("Alias", "b", nil))).Count()
	if err != nil || n != 1 {
		t.Errorf("Not In mit nil: %d (%v)", n, err)
	}
	_, err = Query[InAkte](db, ctx).Where(In("Zahl", make([]any, maxInValues+1)...)).Count()
	if !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "Zahl") {
		t.Errorf("zu viele Werte: %v", err)
	}
}
