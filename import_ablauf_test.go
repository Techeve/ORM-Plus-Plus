package orm

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

// Purge und Ersetzen kommen mit Verweisen eines Models auf sich selbst zurecht.
func TestLeerenMitSelbstverweisen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	// Die Eltern stehen vor den Kindern: SQLite löscht sie in dieser Folge.
	eltern := &Akte{ID: NewID()}
	kind := &Akte{ID: NewID(), Eltern: &eltern.ID}
	mussOk(t, Repo[Akte](db).InsertMany(ctx, []*Akte{eltern, kind}))

	var strom bytes.Buffer
	mussOk(t, db.Tenants().Export(bg, tenant, &strom))
	mussOk(t, db.Tenants().Archive(bg, tenant))
	mussOk(t, db.Tenants().Import(bg, tenant, strings.NewReader(strom.String())))
	if n := zaehle(t, db, "akte", tenant); n != 2 {
		t.Fatalf("%d Akten nach Import", n)
	}
	mussOk(t, db.Tenants().Archive(bg, tenant))
	mussOk(t, db.Tenants().Purge(bg, tenant))
	if n := zaehle(t, db, "akte", tenant); n != 0 {
		t.Fatalf("%d Akten nach Purge", n)
	}
}
