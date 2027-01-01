package orm

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"testing"
)

// Der Auszug zählt nur die Ereignisse des Tenants, nicht die der ganzen Region.
func TestExportZaehltEreignisseJeTenant(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	_, anderer := pruefTenant(t, db)
	tenant, ctx := pruefTenant(t, db)
	for range 3 {
		_, err := New[Ticket](db).Append(anderer, TicketOpened{Title: "fremd"})
		mussOk(t, err)
		_, err = New[Ticket](db).Append(ctx, TicketOpened{Title: "eigen"})
		mussOk(t, err)
	}
	var strom bytes.Buffer
	mussOk(t, db.Tenants().Export(bg, tenant, &strom))

	var nummern []int
	for dec := json.NewDecoder(&strom); dec.More(); {
		var satz struct {
			Type string
			Data struct{ Sequence int }
		}
		mussOk(t, dec.Decode(&satz))
		if satz.Type == "event" {
			nummern = append(nummern, satz.Data.Sequence)
		}
	}
	if !slices.Equal(nummern, []int{1, 2, 3}) {
		t.Fatalf("Ereignisnummern %v", nummern)
	}
}
