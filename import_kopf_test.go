package orm

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// Nennt der Kopf eines Auszugs die Modelle nicht, ist der Stand nicht prüfbar.
func TestImportOhneModellangabeGiltAlsAbweichung(t *testing.T) {
	t.Parallel()
	db := pruefDB(t, newTestStore(t))
	tenant, _ := pruefTenant(t, db)
	strom := sicherung(t, db, eroeffnet(db, NewID()))
	angabe := []byte(`"models":"` + db.reg.checksum() + `",`)
	if !bytes.Contains(strom, angabe) {
		t.Fatalf("Kopf ohne Modellangabe: %s", strom)
	}
	ohne := unterschreiben(t, db, bytes.Replace(strom, angabe, nil, 1))

	if err := importiere(db, tenant, ohne); !errors.Is(err, ErrExportSchemaMismatch) {
		t.Fatalf("Import: %v, erwartet ErrExportSchemaMismatch", err)
	}
	unveraendert(t, db, tenant)
	mussOk(t, db.Tenants().Import(context.Background(), tenant, bytes.NewReader(ohne), AllowSchemaDrift()))
}
