package orm

import (
	"context"
	"testing"
)

// Jeder Konsument hat seine Zeile, bevor er liest: Ein Umzug findet sie, auch
// wenn die umziehende Instanz den Konsumenten nicht kennt.
func TestReaktorVerliertNachEinemUmzugNichts(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	anlage := func(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) }
	ohne := syncDB(t, store, syncRegionen, anlage)
	mit := syncDB(t, store, syncRegionen, anlage)
	if mit.dial.name() == "sqlite" {
		t.Skip("der Umzug aus dem Handler braucht einen zweiten Schreiber")
	}
	bg := context.Background()
	zieht, bleibt := neuerTenant(t, mit, "A"), neuerTenant(t, mit, "B")
	angekommen := map[string]bool{}
	umgezogen := false
	OnEvent[Ticket](mit, "*", func(_ context.Context, ce CloudEvent, _ Tx) error {
		angekommen[ce.Subject] = true
		if !umgezogen {
			umgezogen = true
			mussOk(t, ohne.MoveTenant(bg, zieht, "na"))
		}
		return nil
	})
	liefere := func() {
		mussOk(t, mit.newRegionWorker("eu-central").processReactor(bg, mit.reactors[0]))
	}
	oeffne := func(tenant ID) ID {
		tk := New[Ticket](mit)
		_, err := tk.Append(inRegion(tenant, "eu-central"), TicketOpened{Title: "x"})
		mussOk(t, err)
		return tk.ID()
	}
	oeffne(zieht)
	liefere()
	neu := oeffne(bleibt) // bekommt die frei gewordene Sequenz
	liefere()
	if !angekommen[neu.String()] {
		t.Fatal("das Event nach dem Umzug kam nie beim Reaktor an")
	}
}
