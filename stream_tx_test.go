package orm

import (
	"testing"
)

// Stream in einer Transaktion liest mit deren Sicht, auch die eigenen Events.
func TestStreamInTxSiehtEigeneEvents(t *testing.T) {
	t.Parallel()
	db, ctx := esTestDB(t)
	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		if _, err := New[Ticket](tx).Append(ctx, TicketOpened{Title: "x"}); err != nil {
			return err
		}
		n := 0
		for _, err := range Stream[Ticket](ctx, tx) {
			if err != nil {
				return err
			}
			n++
		}
		if n != 1 {
			t.Errorf("%d Events in der Transaktion, erwartet 1", n)
		}
		return nil
	}))
}
