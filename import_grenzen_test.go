package orm

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// Ein Satz über der Grenze (Vorgabe 64 MiB), zu tiefe oder nicht speicherbare Payloads lehnt der Import ab.
func TestImportBegrenztSaetze(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	if db.maxRecord != 64<<20 {
		t.Fatalf("Vorgabe %d Byte je Satz, erwartet 64 MiB", db.maxRecord)
	}
	db.maxRecord = 64 << 10
	riesig := satz{"type": "row", "model": "Vault", "data": satz{"ID": NewID(), "APIKey": "k",
		"Name": strings.Repeat("x", int(db.maxRecord))}}
	notiz := func(data any) []satz {
		agg := NewID()
		return []satz{eroeffnet(db, agg), ereignisSatz(db, agg, 2, "ticket.note_added", data)}
	}
	faelle := map[string][]satz{
		"Satz zu groß":       {riesig},
		"Payload zu tief":    notiz(satz{"Note": "n", "Mehr": json.RawMessage(geschachtelt(maxJSONDepth))}),
		"Payload kein UTF-8": notiz(json.RawMessage("{\"Note\":\"a\xffb\"}")),
	}
	for name, saetze := range faelle {
		tenant, _ := pruefTenant(t, db)
		if err := importiere(db, tenant, sicherung(t, db, saetze...)); !errors.Is(err, ErrInvalidExport) {
			t.Errorf("%s: %v, erwartet ErrInvalidExport", name, err)
		}
		info, err := db.Tenants().Get(bg, tenant)
		mussOk(t, err)
		if info.Status != "active" {
			t.Errorf("%s: Status %q", name, info.Status)
		}
	}
}
