package orm

import (
	"context"
	"testing"
	"time"
)

type Messwert struct {
	ID     ID `orm:"pk"`
	Name   string
	Notiz  string
	Menge  int
	Preis  float64
	Aktiv  bool
	Wann   time.Time
	Meta   map[string]any `orm:"json"`
	Mail   string         `orm:"encrypted,lookup"`
	Gruppe string
}

func neuerMesswert() *Messwert {
	return &Messwert{
		Name: "name", Notiz: "eine kurze Notiz", Menge: 42, Preis: 12.5, Aktiv: true,
		Wann: time.Now(), Meta: map[string]any{"a": 1, "b": "zwei"}, Mail: "a@example.org", Gruppe: "g",
	}
}

// vergleich misst eine Operation ohne und mit Verified auf einem Bestand.
func vergleich(b *testing.B, bestand int, op func(b *testing.B, db *DB, ctx context.Context, rows []*Messwert)) {
	for _, fall := range []struct {
		name string
		opts []ModelOption
	}{{"ohne", nil}, {"verified", []ModelOption{Verified()}}} {
		b.Run(fall.name, func(b *testing.B) {
			db, err := Open(newTestStore(b)(), Encryption(StaticKey(testKey(3))))
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { db.Close() })
			Register[Messwert](db, CRUD(), fall.opts...)
			if err := db.Migrate(context.Background()); err != nil {
				b.Fatal(err)
			}
			ctx := WithTenant(context.Background(), SingleTenant)
			rows := make([]*Messwert, bestand)
			for i := range rows {
				rows[i] = neuerMesswert()
			}
			if err := Repo[Messwert](db).InsertMany(ctx, rows); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			op(b, db, ctx, rows)
		})
	}
}

func pruefe(b *testing.B, err error) {
	if err != nil {
		b.Fatal(err)
	}
}

func BenchmarkSiegelInsert(b *testing.B) {
	vergleich(b, 0, func(b *testing.B, db *DB, ctx context.Context, _ []*Messwert) {
		for b.Loop() {
			pruefe(b, Repo[Messwert](db).Insert(ctx, neuerMesswert()))
		}
	})
}

func BenchmarkSiegelGet(b *testing.B) {
	vergleich(b, 1, func(b *testing.B, db *DB, ctx context.Context, rows []*Messwert) {
		for b.Loop() {
			_, err := Repo[Messwert](db).Get(ctx, rows[0].ID)
			pruefe(b, err)
		}
	})
}

func BenchmarkSiegelAll1000(b *testing.B) {
	vergleich(b, 1000, func(b *testing.B, db *DB, ctx context.Context, _ []*Messwert) {
		for b.Loop() {
			list, err := Query[Messwert](db, ctx).All()
			pruefe(b, err)
			if len(list) != 1000 {
				b.Fatal(len(list))
			}
		}
	})
}

func BenchmarkSiegelUpdate(b *testing.B) {
	vergleich(b, 1, func(b *testing.B, db *DB, ctx context.Context, rows []*Messwert) {
		for b.Loop() {
			pruefe(b, Repo[Messwert](db).Update(ctx, rows[0]))
		}
	})
}

func BenchmarkSiegelUpdateSet100(b *testing.B) {
	vergleich(b, 100, func(b *testing.B, db *DB, ctx context.Context, _ []*Messwert) {
		for b.Loop() {
			_, err := Query[Messwert](db, ctx).UpdateSet(Set("Menge", 7))
			pruefe(b, err)
		}
	})
}
