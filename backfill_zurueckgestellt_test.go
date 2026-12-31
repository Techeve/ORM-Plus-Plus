package orm

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
)

// Zeilen, die das neue Model ablehnt, halten den Start der neuen Version nicht auf.
func TestBackfillStelltUnzulaessigeZeilenZurueck(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	var korrigiert atomic.Bool
	var aufrufe atomic.Int32
	alt := mussStarten(t, store, kundenGen1())
	kaputt, panik, leer := &Customer{Name: "kaputt"}, &Customer{Name: "panik"}, &Customer{Name: "leer"}
	gut, auch := &Customer{Name: "gut"}, &Customer{Name: "auch"}
	mussEinfuegen(t, alt, einzeln, gut, kaputt, panik, leer, auch)

	neu := mussStarten(t, store, nlGen2(nlWaehlerisch(&korrigiert, &aufrufe)))

	mussLesen[Account](t, neu, einzeln, gut.ID)
	mussLesen[Account](t, neu, einzeln, auch.ID)
	wartend := nlWartend(t, neu)
	for _, c := range []*Customer{kaputt, panik, leer} {
		if !strings.Contains(wartend, c.ID.String()+": ") {
			t.Fatalf("%s fehlt in der Warteschlange:\n%s", c.Name, wartend)
		}
	}
	mussOk(t, alt.Close())
	if err := neu.FinalizeMigration(bg, 2); !errors.Is(err, ErrMigrationPending) {
		t.Fatalf("Abschluss mit zurückgestellten Zeilen: %v", err)
	}
	korrigiert.Store(true)
	mussOk(t, neu.FinalizeMigration(bg, 2))
	if n, err := Query[Account](neu, einzeln).Count(); err != nil || n != 5 {
		t.Fatalf("%d Konten (%v), erwartet 5", n, err)
	}
}

// Ein fehlender Schlüssel liegt nicht an der Zeile: Die neue Generation startet nicht
// mit leerer Tabelle.
func TestBackfillOhneSchluesselBrichtAb(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, nlTresorGen1, Encryption(schluesselbund("k1")))
	mussEinfuegen(t, alt, einzeln, &NlGeheim{Name: "g", Pin: "1234"})
	bund := schluesselbund("k2")
	delete(bund.keys, "k1")

	neu, err := startDB(t, store, nlTresorGen2(func(_ context.Context, old NlGeheimV1) (NlTresor, error) {
		return NlTresor{Pin: old.Pin}, nil
	}), Encryption(bund))

	if err == nil {
		t.Fatal("Migrate ohne Schlüssel der Quelle gelang")
	}
	if wartend := nlWartend(t, neu); wartend != "" {
		t.Fatalf("zurückgestellt statt abgebrochen:\n%s", wartend)
	}
}

// Scheitert jede Zeile, ist die Transformation falsch: Die alte Generation bleibt in Betrieb.
func TestBackfillBrichtBeiFalscherTransformationAb(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, kundenGen1())
	for range brokenStepRows + 2 {
		mussEinfuegen(t, alt, einzeln, &Customer{Name: "gut"})
	}
	var falsch atomic.Bool
	falsch.Store(true)
	gen2 := nlGen2(func(_ context.Context, old CustomerV1) (Account, error) {
		if falsch.Load() {
			return Account{}, errors.New("unbekanntes Format")
		}
		return Account{Name: old.Name}, nil
	})

	if _, err := startDB(t, store, gen2); err == nil || !strings.Contains(err.Error(), "unbekanntes Format") {
		t.Fatalf("Migrate: %v", err)
	}

	falsch.Store(false)
	neu := mussStarten(t, store, gen2)
	if n, err := Query[Account](neu, einzeln).Count(); err != nil || n != brokenStepRows+2 {
		t.Fatalf("%d Konten (%v), erwartet %d", n, err, brokenStepRows+2)
	}
	mussOk(t, alt.Close())
	mussOk(t, neu.FinalizeMigration(context.Background(), 2))
}
