package orm

import (
	"context"
	"slices"
	"testing"
)

// nlNeueID vergibt bei jedem Lauf eine neue ID.
func nlNeueID(_ context.Context, old CustomerV1) (Account, error) {
	return Account{ID: NewID(), Name: old.Name, Address: old.City}, nil
}

func nlKonten(t *testing.T, db *DB, ctx context.Context) []string {
	t.Helper()
	konten, err := Query[Account](db, ctx).OrderBy("Name", Asc).All()
	mussOk(t, err)
	out := []string{}
	for _, k := range konten {
		out = append(out, k.Name+"/"+k.Address)
	}
	return out
}

func TestNachlaufMitNeuerID(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	bestand, weg := &Customer{Name: "bestand"}, &Customer{Name: "weg"}
	mussEinfuegen(t, alt, ctx, bestand, weg)
	neu := mussStarten(t, store, nlGen2(nlNeueID))
	spaeter := &Customer{Name: "spaeter"}
	mussEinfuegen(t, alt, ctx, spaeter)
	nlNachlauf(t, neu)

	for _, c := range []*Customer{bestand, spaeter} {
		c.City = "Ulm"
		mussOk(t, Repo[Customer](alt).Update(ctx, c))
	}
	mussOk(t, Repo[Customer](alt).Delete(ctx, weg.ID))
	nlNachlauf(t, neu)

	got := nlKonten(t, neu, ctx)
	if want := []string{"bestand/Ulm", "spaeter/Ulm"}; !slices.Equal(got, want) {
		t.Fatalf("Konten %v, erwartet %v", got, want)
	}
	mussOk(t, alt.Close())
	mussOk(t, neu.FinalizeMigration(bg, 2))
	var n int
	mussOk(t, neu.q().QueryRowContext(bg, `SELECT COUNT(*) FROM ormpp_dualwrite_ids`).Scan(&n))
	if n != 0 {
		t.Fatalf("%d Zuordnungen nach dem Abschluss", n)
	}
}
