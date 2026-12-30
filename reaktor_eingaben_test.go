package orm

import (
	"context"
	"strings"
	"testing"
)

// Fehler in Registrierungen fallen beim Start auf, nicht als stilles Nichtstun.

func TestUngueltigesMusterIstEinFehler(t *testing.T) {
	t.Parallel()
	for _, pattern := range []string{"ticket.[", `ticket.\`, "[]", "x[a-"} {
		db, ctx := esTestDB(t)
		OnEvent[Ticket](db, pattern, func(context.Context, CloudEvent, Tx) error { return nil })
		if err := db.StartWorkers(ctx); err == nil || !strings.Contains(err.Error(), "Muster") {
			t.Errorf("StartWorkers mit %q: %v", pattern, err)
		}
		_, err := New[Ticket](db).Append(ctx, TicketOpened{Title: "A"})
		mussOk(t, err)
		if err := db.newRegionWorker("").processReactor(ctx, db.reactors[0]); err == nil {
			t.Errorf("Reaktor mit %q meldet nichts", pattern)
		}
		if cp := checkpointVon(t, db, "view:Ticket:"+pattern, "local"); cp != 0 {
			t.Errorf("Checkpoint %d mit %q", cp, pattern)
		}
	}
}
