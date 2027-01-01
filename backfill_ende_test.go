package orm

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
)

// nlZaehlend zählt die Umrechnungen.
func nlZaehlend(aufrufe *atomic.Int32) func(*DB) {
	return nlGen2(func(_ context.Context, old CustomerV1) (Account, error) {
		aufrufe.Add(1)
		return Account{Name: old.Name, Address: old.City}, nil
	})
}

// nlMigriere startet die neue Generation; haken läuft nach jedem Stapel des Umbaus.
func nlMigriere(t *testing.T, store func() Driver, setup func(*DB), plan MigrationPlan, haken func(), opts ...OpenOption) *DB {
	t.Helper()
	db, err := Open(store(), opts...)
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	setup(db)
	db.afterBackfillBatch = haken
	mussOk(t, db.Migrate(context.Background(), plan))
	return db
}

// Was die alte Generation während des Umbaus anlegt, kommt über die Warteschlange.
func TestBackfillEndetBeimStandSeinesBeginns(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, kundenGen1())
	mussEinfuegen(t, alt, einzeln, &Customer{Name: "a"}, &Customer{Name: "b"}, &Customer{Name: "c"})
	var aufrufe atomic.Int32
	stapel, zulauf := 0, 0

	neu := nlMigriere(t, store, nlZaehlend(&aufrufe), MigrationPlan{BatchSize: 1}, func() {
		stapel++
		if zulauf < 20 {
			zulauf++
			mussEinfuegen(t, alt, einzeln, &Customer{Name: "neu"})
		}
	})

	if stapel != 3 {
		t.Fatalf("%d Stapel im Umbau, erwartet 3", stapel)
	}
	nlNachlauf(t, neu)
	if n, err := Query[Account](neu, einzeln).Count(); err != nil || n != int64(3+zulauf) {
		t.Fatalf("%d Konten (%v), erwartet %d", n, err, 3+zulauf)
	}
}

func TestBackfillStapelNachBytes(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, kundenGen1())
	const stapelBytes = 256 << 10
	gross := strings.Repeat("x", stapelBytes*3/8)
	for range 6 {
		mussEinfuegen(t, alt, einzeln, &Customer{Name: "g", City: gross})
	}
	var aufrufe atomic.Int32
	stapel, groesster := 0, int32(0)

	neu := nlMigriere(t, store, func(db *DB) {
		db.backfillBytes = stapelBytes
		nlZaehlend(&aufrufe)(db)
	}, MigrationPlan{}, func() {
		stapel++
		groesster = max(groesster, aufrufe.Swap(0))
	})

	if groesster > 3 || stapel < 2 {
		t.Fatalf("%d Stapel mit höchstens %d Zeilen zu %d Byte", stapel, groesster, len(gross))
	}
	if n, err := Query[Account](neu, einzeln).Count(); err != nil || n != 6 {
		t.Fatalf("%d Konten (%v), erwartet 6", n, err)
	}
}
