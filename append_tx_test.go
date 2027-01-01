package orm

import (
	"context"
	"errors"
	"testing"
)

// Ein Append, der in einer laufenden Transaktion scheitert, hinterlässt nichts,
// auch wenn die Transaktion danach festgeschrieben wird.

type Konto struct {
	Aggregate
	Name  string `orm:"unique"`
	Stand int64
}

type KontoEroeffnet struct{ Name string }
type KontoBelastet struct{ Betrag int64 }

var errUeberzogen = errors.New("Konto überzogen")

func (k *Konto) Apply(e Event) error {
	switch ev := e.Payload.(type) {
	case KontoEroeffnet:
		k.Name = ev.Name
	case KontoBelastet:
		if ev.Betrag > 100 {
			return errUeberzogen
		}
		k.Stand -= ev.Betrag
	}
	return nil
}

func TestAppendInTxNimmtNurSichSelbstZurueck(t *testing.T) {
	t.Parallel()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Konto](db, EventSourced(), Events(E[KontoEroeffnet]("konto.eroeffnet"), E[KontoBelastet]("konto.belastet")))
	mussOk(t, db.Migrate(context.Background()))
	ctx := WithTenant(context.Background(), SingleTenant)

	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		in := New[Konto](tx)
		if _, err := in.Append(ctx, KontoEroeffnet{Name: "a"}, KontoBelastet{Betrag: 10}); err != nil {
			return err
		}
		if _, err := in.Append(ctx, KontoBelastet{Betrag: 1}, KontoBelastet{Betrag: 500}); !errors.Is(err, errUeberzogen) {
			t.Errorf("Apply-Fehler: %v", err)
		}
		// Am Read-Model scheitert erst die Datenbank: der Name ist vergeben.
		doppelt := New[Konto](tx)
		if _, err := doppelt.Append(ctx, KontoEroeffnet{Name: "a"}); err == nil {
			t.Error("doppelter Name angenommen")
		}
		_, err := in.Append(ctx, KontoBelastet{Betrag: 5})
		return err
	}))

	list, err := Query[Konto](db, ctx).All()
	mussOk(t, err)
	if len(list) != 1 || list[0].Stand != -15 || list[0].Version() != 3 {
		t.Fatalf("Read-Model: %d Zeilen %+v", len(list), list)
	}
	var alle int
	mussOk(t, db.q().QueryRowContext(ctx, `SELECT COUNT(*) FROM konto_events`).Scan(&alle))
	if alle != 3 {
		t.Errorf("%d Events insgesamt, erwartet 3", alle)
	}
}
