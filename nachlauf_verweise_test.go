package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type NlVerweis struct {
	ID        ID  `orm:"pk"`
	AccountID *ID `orm:"ref=Account"`
}

// nlVerweise macht aus der Stadt des Kunden den Verweis auf ein Konto.
func nlVerweise(db *DB) {
	Register[Account](db, CRUD())
	Register[NlVerweis](db, CRUD())
	SchemaVersion(db, 2)
	MigrationTo(db, 2, ReplaceModel[CustomerV1, NlVerweis](func(_ context.Context, old CustomerV1) (NlVerweis, error) {
		if old.City == "" {
			return NlVerweis{}, nil
		}
		id, err := ParseID(old.City)
		return NlVerweis{AccountID: &id}, err
	}))
}

func nlKundenGen1MitKonto(db *DB) {
	kundenGen1()(db)
	Register[Account](db, CRUD())
}

// nlZweiTenants: ein Konto gehört Tenant b, die Kunden gehören Tenant a.
func nlZweiTenants(t *testing.T, alt *DB) (a context.Context, eigen, fremd ID) {
	t.Helper()
	a = nlMandant(t, alt, "a")
	b := nlMandant(t, alt, "b")
	mein, anderes := &Account{Name: "mein"}, &Account{Name: "anderes"}
	mussEinfuegen(t, alt, a, mein)
	mussEinfuegen(t, alt, b, anderes)
	return a, mein.ID, anderes.ID
}

func TestBackfillVerweisNurImEigenenTenant(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, nlKundenGen1MitKonto)
	a, eigen, fremd := nlZweiTenants(t, alt)
	falsch := &Customer{Name: "falsch", City: fremd.String()}
	mussEinfuegen(t, alt, a, &Customer{Name: "gut", City: eigen.String()}, falsch)

	neu := mussStarten(t, store, nlVerweise)

	nlFehlt[NlVerweis](t, neu, a, falsch.ID)
	if wartend := nlWartend(t, neu); !strings.Contains(wartend, falsch.ID.String()+": ") ||
		!strings.Contains(wartend, ErrInvalidReference.Error()) {
		t.Fatalf("Warteschlange: %q", wartend)
	}
}

func TestNachlaufVerweisNurImEigenenTenant(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	alt := mussStarten(t, store, nlKundenGen1MitKonto)
	a, eigen, fremd := nlZweiTenants(t, alt)
	neu := mussStarten(t, store, nlVerweise)
	gut, falsch := &Customer{Name: "gut"}, &Customer{Name: "falsch"}
	mussEinfuegen(t, alt, a, gut, falsch)
	setzeSpalte(t, alt, "customer", "city", gut.ID, eigen.String())
	setzeSpalte(t, alt, "customer", "city", falsch.ID, fremd.String())

	nlNachlauf(t, neu)

	if got := mussLesen[NlVerweis](t, neu, a, gut.ID); got.AccountID == nil || *got.AccountID != eigen {
		t.Fatalf("Verweis: %+v", got)
	}
	if got, err := Repo[NlVerweis](neu).Get(a, falsch.ID); err == nil && got.AccountID != nil && *got.AccountID == fremd {
		t.Fatalf("Verweis in einen anderen Tenant: %+v", got)
	}
	if st, err := neu.MigrationStatus(bg); err != nil || st.Deferred == 0 {
		t.Fatalf("zurückgestellt: %+v, %v", st, err)
	}
}
