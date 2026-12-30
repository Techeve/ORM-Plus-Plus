package orm

import (
	"context"
	"fmt"
	"testing"
)

// Apply sieht beim Append denselben Payload wie beim späteren Falten.

type Zettel struct {
	Aggregate
	Intern string
	Art    string
}

type ZettelBeschrieben struct {
	Intern string `json:"-"`
	Extra  map[string]any
}

func (z *Zettel) Apply(e Event) error {
	ev := e.Payload.(ZettelBeschrieben)
	z.Intern, z.Art = ev.Intern, fmt.Sprintf("%T", ev.Extra["n"])
	return nil
}

func TestAppendReichtApplyDenGespeichertenPayload(t *testing.T) {
	t.Parallel()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Zettel](db, EventSourced(), Events(E[ZettelBeschrieben]("zettel.beschrieben")))
	mussOk(t, db.Migrate(context.Background()))
	ctx := WithTenant(context.Background(), SingleTenant)

	z := New[Zettel](db)
	_, err = z.Append(ctx, &ZettelBeschrieben{Intern: "nur im Speicher", Extra: map[string]any{"n": 1}})
	mussOk(t, err)
	geladen, err := Load[Zettel](ctx, db, z.ID())
	mussOk(t, err)
	for wo, got := range map[string]*Zettel{"Append": z, "Load": geladen} {
		if got.Intern != "" || got.Art != "float64" {
			t.Errorf("%s: %q %s", wo, got.Intern, got.Art)
		}
	}
}
