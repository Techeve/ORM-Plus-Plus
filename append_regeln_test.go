package orm

import (
	"context"
	"testing"
)

// enum und required gelten auch beim Append, für das, was er ändert.

type Mitglied struct {
	Aggregate
	Name   string  `orm:"required"`
	Rolle  string  `orm:"enum=leser|autor"`
	Status *string `orm:"enum=aktiv|ruhend"`
	Notiz  string
}

type MitgliedGeaendert struct {
	Name, Rolle *string
	Status      *string
	Notiz       string
}

func (m *Mitglied) Apply(e Event) error {
	ev := e.Payload.(MitgliedGeaendert)
	if ev.Name != nil {
		m.Name = *ev.Name
	}
	if ev.Rolle != nil {
		m.Rolle = *ev.Rolle
	}
	if ev.Status != nil {
		m.Status = ev.Status
	}
	m.Notiz += ev.Notiz
	return nil
}

func mitgliedDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Mitglied](db, EventSourced(), Events(E[MitgliedGeaendert]("mitglied.geaendert")))
	mussOk(t, db.Migrate(context.Background()))
	return db, WithTenant(context.Background(), SingleTenant)
}

func aendere(ctx context.Context, m *Mitglied, ev MitgliedGeaendert) error {
	_, err := m.Append(ctx, ev)
	return err
}

func TestAppendPrueftEnumUndRequired(t *testing.T) {
	t.Parallel()
	db, ctx := mitgliedDB(t)
	name, rolle, fremd, leer := "Ada", "leser", "admin", ""
	m := New[Mitglied](db)
	wantErr(t, "erster Append ohne Name", aendere(ctx, m, MitgliedGeaendert{Rolle: &rolle}), ErrRequiredField)
	wantErr(t, "fremde Rolle", aendere(ctx, m, MitgliedGeaendert{Name: &name, Rolle: &fremd}), ErrInvalidValue)
	mussOk(t, aendere(ctx, m, MitgliedGeaendert{Name: &name, Rolle: &rolle}))
	wantErr(t, "Name geleert", aendere(ctx, m, MitgliedGeaendert{Name: &leer}), ErrRequiredField)
	wantErr(t, "Rolle geleert", aendere(ctx, m, MitgliedGeaendert{Rolle: &leer}), ErrInvalidValue)
	wantErr(t, "fremder Status", aendere(ctx, m, MitgliedGeaendert{Status: &fremd}), ErrInvalidValue)
	wantErr(t, "in einer Tx", db.Tx(ctx, func(tx Tx) error {
		in, err := Load[Mitglied](ctx, tx, m.ID())
		if err != nil {
			return err
		}
		return aendere(ctx, in, MitgliedGeaendert{Rolle: &fremd})
	}), ErrInvalidValue)

	mussOk(t, aendere(ctx, m, MitgliedGeaendert{Notiz: "gut"}))
	geladen, err := Load[Mitglied](ctx, db, m.ID())
	mussOk(t, err)
	if geladen.Version() != 2 || geladen.Name != name || geladen.Rolle != rolle || geladen.Status != nil || m.Rolle != rolle {
		t.Fatalf("Stand: %+v, Objekt %+v", geladen, m)
	}
}

// Werte aus alten Events bleiben ladbar, und ein Append, der sie nicht anfasst,
// geht durch.
func TestAppendLaesstAlteWerteGelten(t *testing.T) {
	t.Parallel()
	db, ctx := mitgliedDB(t)
	name, rolle := "Ada", "leser"
	m := New[Mitglied](db)
	mussOk(t, aendere(ctx, m, MitgliedGeaendert{Name: &name, Rolle: &rolle}))
	_, err := db.q().ExecContext(ctx, `UPDATE mitglied_events SET data = ?`, `{"Name":"","Rolle":"chef"}`)
	mussOk(t, err)

	alt, err := Load[Mitglied](ctx, db, m.ID())
	mussOk(t, err)
	if alt.Rolle != "chef" {
		t.Fatalf("Rolle %q", alt.Rolle)
	}
	mussOk(t, aendere(ctx, alt, MitgliedGeaendert{Notiz: "weiter"}))
}
