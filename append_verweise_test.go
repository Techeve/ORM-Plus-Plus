package orm

import (
	"context"
	"errors"
	"testing"
)

// Verweise, die ein Append setzt oder ändert, müssen auf eine Zeile desselben
// Mandanten zeigen. Unveränderte Verweise werden nicht erneut geprüft.

type Halter struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"required"`
}

type Vorgang struct {
	Aggregate
	HalterID  *ID `orm:"ref=Halter"`
	Vertreter ID  `orm:"ref=Halter"`
	Notizen   int64
}

type VorgangZugeordnet struct{ Halter ID }
type VorgangVertreten struct{ Halter ID }
type VorgangNotiert struct{}

func (v *Vorgang) Apply(e Event) error {
	switch ev := e.Payload.(type) {
	case VorgangZugeordnet:
		v.HalterID = &ev.Halter
	case VorgangVertreten:
		v.Vertreter = ev.Halter
	case VorgangNotiert:
		v.Notizen++
	}
	return nil
}

func vorgangDB(t *testing.T) (db *DB, ctx context.Context, eigen, fremd ID) {
	t.Helper()
	return vorgangDBIn(t, nil)
}

// vorgangDBIn legt mit Regionen alles in der ersten an.
func vorgangDBIn(t *testing.T, regionen []RegionDecl) (db *DB, ctx context.Context, eigen, fremd ID) {
	t.Helper()
	db = syncDB(t, newTestStore(t), regionen, func(db *DB) {
		Register[Halter](db, CRUD())
		Register[Vorgang](db, EventSourced(), Events(E[VorgangZugeordnet]("vorgang.zugeordnet"),
			E[VorgangVertreten]("vorgang.vertreten"), E[VorgangNotiert]("vorgang.notiert")))
	})
	inHeimat := func(name string) context.Context {
		ctx := WithTenant(context.Background(), neuerTenant(t, db, name))
		if regionen != nil {
			ctx = WithGeo(ctx, regionen[0].name)
		}
		return ctx
	}
	ctx = inHeimat("A")
	a, b := &Halter{Name: "a"}, &Halter{Name: "b"}
	mussOk(t, Repo[Halter](db).Insert(ctx, a))
	mussOk(t, Repo[Halter](db).Insert(inHeimat("B"), b))
	return db, ctx, a.ID, b.ID
}

func vorgangEvents(t *testing.T, db *DB) (n int) {
	t.Helper()
	mussOk(t, db.q().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM vorgang_events`).Scan(&n))
	return n
}

// appendWege führt denselben Append ohne und mit Transaktion aus.
func appendWege(t *testing.T, db *DB, ctx context.Context, v *Vorgang, payload any) (direkt, inTx error) {
	t.Helper()
	_, direkt = v.Append(ctx, payload)
	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		var in *Vorgang
		if v.Version() == 0 {
			in = New[Vorgang](tx)
		} else {
			var err error
			if in, err = Load[Vorgang](ctx, tx, v.ID()); err != nil {
				return err
			}
		}
		_, inTx = in.Append(ctx, payload)
		return nil
	}))
	return direkt, inTx
}

func TestAppendPrueftNeueVerweise(t *testing.T) {
	t.Parallel()
	db, ctx, eigen, fremd := vorgangDB(t)
	neu, vorhanden := New[Vorgang](db), New[Vorgang](db)
	_, err := vorhanden.Append(ctx, VorgangZugeordnet{Halter: eigen}, VorgangVertreten{Halter: eigen})
	mussOk(t, err)

	for name, payload := range map[string]any{
		"fehlend": VorgangZugeordnet{Halter: NewID()},
		"fremd":   VorgangZugeordnet{Halter: fremd},
		"Wert":    VorgangVertreten{Halter: fremd},
	} {
		for _, v := range []*Vorgang{neu, vorhanden} {
			direkt, inTx := appendWege(t, db, ctx, v, payload)
			if !errors.Is(direkt, ErrInvalidReference) || !errors.Is(inTx, ErrInvalidReference) {
				t.Errorf("%s, Version %d: %v / %v", name, v.Version(), direkt, inTx)
			}
		}
	}
	if n := vorgangEvents(t, db); n != 2 {
		t.Errorf("%d Events, erwartet 2", n)
	}
	// Das Objekt trägt wieder den geladenen Stand.
	_, err = vorhanden.Append(ctx, VorgangNotiert{})
	mussOk(t, err)
	if *vorhanden.HalterID != eigen || vorhanden.Vertreter != eigen {
		t.Errorf("Stand nach Ablehnung: %v %v", *vorhanden.HalterID, vorhanden.Vertreter)
	}
}

func TestAppendPrueftUnveraenderteVerweiseNicht(t *testing.T) {
	t.Parallel()
	db, ctx, eigen, _ := vorgangDB(t)
	v := New[Vorgang](db)
	_, err := v.Append(ctx, VorgangZugeordnet{Halter: eigen})
	mussOk(t, err)
	_, err = db.q().ExecContext(ctx, `DELETE FROM halter WHERE id = ?`, eigen.String())
	mussOk(t, err)

	direkt, inTx := appendWege(t, db, ctx, v, VorgangNotiert{})
	mussOk(t, direkt)
	mussOk(t, inTx)
	// Falten und Projektion prüfen nicht.
	mussOk(t, RebuildProjection[Vorgang](context.Background(), db))
}
