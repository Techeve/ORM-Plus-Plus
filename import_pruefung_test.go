package orm

import (
	"errors"
	"testing"
)

// Jeder Satz wird geprüft, bevor er geschrieben wird.
func TestImportLehntUnlesbareSaetzeAb(t *testing.T) {
	t.Parallel()
	db := pruefDB(t, newTestStore(t))
	agg := NewID()
	feld := func(s satz, name string, value any) satz {
		s["data"].(satz)[name] = value
		return s
	}
	ok := func() satz { return eroeffnet(db, agg) }
	notiz := func(seq int) satz { return ereignisSatz(db, agg, seq, "ticket.note_added", satz{"Note": "n"}) }
	doppelt := notiz(2)
	erstes := ok()
	feld(doppelt, "id", erstes["data"].(satz)["id"])
	crud := ok()
	crud["model"] = "Vault"
	crudStand := standSatz(agg, 1, satz{})
	crudStand["model"] = "Vault"

	faelle := map[string][]satz{
		"Aggregat-ID":               {feld(ok(), "subject", "x")},
		"Jahr nach UTC über 9999":   {feld(ok(), "time", "9999-12-31T23:00:00-02:00")},
		"Jahr nach UTC vor 0":       {feld(ok(), "time", "0000-01-01T00:00:00+02:00")},
		"Payload passt nicht":       {feld(ok(), "data", satz{"Title": 7})},
		"Payload ist eine Liste":    {ok(), feld(notiz(2), "data", []int{1})},
		"Ereignis für CRUD-Model":   {crud},
		"Snapshot für CRUD-Model":   {crudStand},
		"Ereignis-ID doppelt":       {erstes, doppelt},
		"Ereignisse ab 2":           {notiz(2)},
		"Lücke":                     {ok(), notiz(3)},
		"Sequenz doppelt":           {ok(), notiz(1)},
		"Snapshot ohne Ereignisse":  {standSatz(agg, 1, satz{"Title": "x"})},
		"Snapshot hinter dem Log":   {ok(), standSatz(agg, 2, satz{"Title": "x"})},
		"Snapshot-Zustand unlesbar": {ok(), standSatz(agg, 1, []int{1})},
		"Snapshot-ID ungültig":      {ok(), feld(standSatz(agg, 1, satz{}), "aggregate_id", "x")},
		"Snapshot-Zeit unlesbar":    {ok(), feld(standSatz(agg, 1, satz{}), "taken_at", "gestern")},
		"Snapshot doppelt":          {ok(), standSatz(agg, 1, satz{}), standSatz(agg, 1, satz{})},
		"Zeile doppelt":             {akteSatz(Akte{ID: agg}), akteSatz(Akte{ID: agg})},
		"Zeile ohne ID":             {satz{"type": "row", "model": "Akte", "data": satz{}}},
	}
	for name, saetze := range faelle {
		ziel, _ := pruefTenant(t, db)
		err := importiere(db, ziel, sicherung(t, db, saetze...))
		if !errors.Is(err, ErrInvalidExport) {
			t.Errorf("%s: %v, erwartet ErrInvalidExport", name, err)
		}
		unveraendert(t, db, ziel)
		agg = NewID()
	}
}
