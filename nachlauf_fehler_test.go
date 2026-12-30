package orm

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
)

// nlGen2 ist die neue Generation mit eigener Umrechnung.
func nlGen2(fn func(context.Context, CustomerV1) (Account, error)) func(*DB) {
	return func(db *DB) {
		Register[Account](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, ReplaceModel[CustomerV1, Account](fn))
	}
}

func nlNachlauf(t *testing.T, db *DB) {
	t.Helper()
	mussOk(t, db.drainDualWrite(context.Background(), func() bool { return true }))
}

// nlWaehlerisch lehnt bis zur Korrektur manche Namen ab.
func nlWaehlerisch(korrigiert *atomic.Bool, aufrufe *atomic.Int32) func(context.Context, CustomerV1) (Account, error) {
	return func(_ context.Context, old CustomerV1) (Account, error) {
		aufrufe.Add(1)
		switch {
		case korrigiert.Load():
		case old.Name == "kaputt":
			return Account{}, errors.New("nicht umrechenbar")
		case old.Name == "panik":
			panic("nicht umrechenbar")
		case old.Name == "leer":
			return Account{}, nil // required-Feld fehlt
		}
		return Account{Name: old.Name, Address: old.City}, nil
	}
}

func TestNachlaufFehlerHaeltAndereNichtAuf(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	var korrigiert atomic.Bool
	var aufrufe atomic.Int32
	alt := mussStarten(t, store, kundenGen1())
	neu := mussStarten(t, store, nlGen2(nlWaehlerisch(&korrigiert, &aufrufe)))

	kaputt, panik, leer := &Customer{Name: "kaputt"}, &Customer{Name: "panik"}, &Customer{Name: "leer"}
	gut := &Customer{Name: "gut"}
	mussEinfuegen(t, alt, ctx, kaputt, panik, leer, gut)
	nlNachlauf(t, neu)
	mussLesen[Account](t, neu, ctx, gut.ID)

	// Spätere Änderungen derselben Zeile warten, andere Zeilen laufen weiter.
	kaputt.City = "Ulm"
	mussOk(t, Repo[Customer](alt).Update(ctx, kaputt))
	gut.City = "Bonn"
	mussOk(t, Repo[Customer](alt).Update(ctx, gut))
	// Der Abstand soll sicher nicht abgelaufen sein, auch auf langsamen Backends.
	vonHand(t, neu, `UPDATE ormpp_dualwrite_queue SET retry_at = '2100-01-01T00:00:00.000000000Z' WHERE attempts > 0`)
	bisher := aufrufe.Load()
	nlNachlauf(t, neu)
	if got := mussLesen[Account](t, neu, ctx, gut.ID); got.Address != "Bonn" {
		t.Fatalf("spätere Änderung fehlt: %+v", got)
	}
	// Erneut erst mit Abstand: nur die eine gesunde Zeile wurde umgerechnet.
	if n := aufrufe.Load() - bisher; n != 1 {
		t.Fatalf("%d Umrechnungen, erwartet 1", n)
	}
	if st, err := neu.MigrationStatus(bg); err != nil || st.Deferred != 4 {
		t.Fatalf("zurückgestellt: %+v, %v", st, err)
	}
	mussOk(t, alt.Close())

	err := neu.FinalizeMigration(bg, 2)
	if !errors.Is(err, ErrMigrationPending) || !strings.Contains(err.Error(), "4 ") {
		t.Fatalf("Abschluss mit zurückgestellten Einträgen: %v", err)
	}
	if st, err := neu.readSchemaState(bg); err != nil || st.phase != phaseDualWrite {
		t.Fatalf("Zustand %+v, %v", st, err)
	}

	korrigiert.Store(true)
	mussOk(t, neu.FinalizeMigration(bg, 2))
	if got := mussLesen[Account](t, neu, ctx, kaputt.ID); got.Address != "Ulm" {
		t.Fatalf("nachgeholte Zeile: %+v", got)
	}
	if n, err := Query[Account](neu, ctx).Count(); err != nil || n != 4 {
		t.Fatalf("%d Konten, %v", n, err)
	}
}

func TestNachlaufVerbindungsfehlerIstKeinDatenfehler(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	var weg atomic.Bool
	alt := mussStarten(t, store, kundenGen1())
	neu := mussStarten(t, store, nlGen2(func(_ context.Context, old CustomerV1) (Account, error) {
		if weg.Load() {
			return Account{}, fmt.Errorf("Nachschlagen: %w", driver.ErrBadConn)
		}
		return Account{Name: old.Name}, nil
	}))
	c := &Customer{Name: "c"}
	mussEinfuegen(t, alt, ctx, c)

	weg.Store(true)
	if err := neu.drainDualWrite(bg, func() bool { return true }); !errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("Nachlauf: %v", err)
	}
	weg.Store(false)
	nlNachlauf(t, neu)

	mussLesen[Account](t, neu, ctx, c.ID)
}

func TestBackfillFehlerNenntZeile(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"kaputt", "leer", "panik"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			bg := context.Background()
			var korrigiert atomic.Bool
			var aufrufe atomic.Int32
			alt := mussStarten(t, store, kundenGen1())
			c := &Customer{Name: name}
			mussEinfuegen(t, alt, WithTenant(bg, SingleTenant), c)

			_, err := startDB(t, store, nlGen2(nlWaehlerisch(&korrigiert, &aufrufe)))

			if err == nil || !strings.Contains(err.Error(), "customer "+c.ID.String()) {
				t.Fatalf("Migrate: %v", err)
			}
		})
	}
}
