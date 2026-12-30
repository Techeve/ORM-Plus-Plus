package orm

import (
	"context"
	"strings"
	"testing"
)

// Ereignistypen, die eine neuere Instanz eingeführt hat, lädt die ältere nach.
// Ein Typ, den niemand kennt, ist ein Fehler und kein leerer Name.

type Mappe struct {
	Aggregate
	Stand int64
}

type MappeAngelegt struct{}
type MappeVersiegelt struct{}

func (m *Mappe) Apply(Event) error {
	m.Stand++
	return nil
}

func mappenInstanz(t *testing.T, store func() Driver, events ...EventDecl) *DB {
	t.Helper()
	db, err := Open(store())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Mappe](db, EventSourced(), Events(events...))
	mussOk(t, db.Migrate(context.Background()))
	return db
}

// alteUndNeueInstanz: Nur die neue kennt mappe.versiegelt.
func alteUndNeueInstanz(t *testing.T) (alt, neu *DB, ctx context.Context, m *Mappe) {
	t.Helper()
	store := newTestStore(t)
	angelegt := E[MappeAngelegt]("mappe.angelegt")
	alt = mappenInstanz(t, store, angelegt)
	neu = mappenInstanz(t, store, angelegt, E[MappeVersiegelt]("mappe.versiegelt"))
	ctx = WithTenant(context.Background(), SingleTenant)
	m = New[Mappe](neu)
	_, err := m.Append(ctx, MappeAngelegt{}, MappeVersiegelt{})
	mussOk(t, err)
	return alt, neu, ctx, m
}

func reaktorTypen(db *DB, pattern string) *[]string {
	got := &[]string{}
	OnEvent[Mappe](db, pattern, func(_ context.Context, ce CloudEvent, _ Tx) error {
		*got = append(*got, ce.Type)
		return nil
	}, Named("typen"))
	return got
}

func TestReaktorStelltNeueTypenZu(t *testing.T) {
	t.Parallel()
	alt, _, _, _ := alteUndNeueInstanz(t)
	got := reaktorTypen(alt, "mappe.*")
	mussOk(t, alt.newRegionWorker("").processReactor(context.Background(), alt.reactors[0]))
	if len(*got) != 2 || !strings.HasSuffix((*got)[1], ".mappe.versiegelt.v1") {
		t.Fatalf("zugestellt: %q", *got)
	}
}

func TestStreamNenntNeueTypen(t *testing.T) {
	t.Parallel()
	alt, _, ctx, m := alteUndNeueInstanz(t)
	in := New[Mappe](alt)
	in.id = m.ID()
	var got []string
	for ce, err := range in.History(ctx) {
		mussOk(t, err)
		got = append(got, ce.Type)
	}
	if len(got) != 2 || !strings.HasSuffix(got[1], ".mappe.versiegelt.v1") {
		t.Fatalf("Historie: %q", got)
	}
}

func TestUnbekannterTypIstEinFehler(t *testing.T) {
	t.Parallel()
	db := mappenInstanz(t, newTestStore(t), E[MappeAngelegt]("mappe.angelegt"))
	ctx := WithTenant(context.Background(), SingleTenant)
	_, err := New[Mappe](db).Append(ctx, MappeAngelegt{})
	mussOk(t, err)
	_, err = db.q().ExecContext(ctx, `UPDATE mappe_events SET type_id = 999`)
	mussOk(t, err)

	got := reaktorTypen(db, "mappe.*")
	if err := db.newRegionWorker("").processReactor(ctx, db.reactors[0]); err == nil {
		t.Error("Reaktor meldet keinen Fehler")
	}
	if cp := checkpointVon(t, db, "view:typen", "local"); cp != 0 || len(*got) != 0 {
		t.Errorf("Checkpoint %d, zugestellt %q", cp, *got)
	}
	var streamErr error
	for ce, err := range Stream[Mappe](ctx, db) {
		if err == nil {
			t.Errorf("Ereignis mit Typ %q", ce.Type)
		}
		streamErr = err
	}
	if streamErr == nil {
		t.Error("Stream meldet keinen Fehler")
	}
}
