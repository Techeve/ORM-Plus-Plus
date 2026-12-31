package orm

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// Ein gebündelter Append hält die Ziele seiner neuen Verweise bis zum Schreiben
// fest: Read-Models tragen keine Fremdschlüssel.

var vorgangAnlagen = map[string][]RegionDecl{"eine Region": nil, "Partitionen": syncRegionen}

// jeAnlage führt den Test mit und ohne Partitionen aus.
func jeAnlage(t *testing.T, test func(t *testing.T, db *DB, ctx context.Context, halter ID, geo string)) {
	t.Helper()
	for name, regionen := range vorgangAnlagen {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ctx, halter, _ := vorgangDBIn(t, regionen)
			geo := "local"
			if regionen != nil {
				geo = regionen[0].name
			}
			test(t, db, ctx, halter, geo)
		})
	}
}

// Ein Ziel, das zwischen Prüfung und Schreiben gelöscht wird, lässt nur den
// Append scheitern, der darauf verweist.
func TestAppendGemeinsamMeldetGeloeschtesZiel(t *testing.T) {
	t.Parallel()
	jeAnlage(t, func(t *testing.T, db *DB, ctx context.Context, halter ID, geo string) {
		weg := &Halter{Name: "weg"}
		mussOk(t, Repo[Halter](db).Insert(ctx, weg))
		anderer := WithTenant(ctx, neuerTenant(t, db, "C"))
		dessen := &Halter{Name: "c"}
		mussOk(t, Repo[Halter](db).Insert(anderer, dessen))
		verweis := func(ctx context.Context, ziel ID) func() error {
			return func() error {
				_, err := New[Vorgang](db).Append(ctx, VorgangZugeordnet{Halter: ziel}, VorgangVertreten{Halter: ziel})
				return err
			}
		}
		errs := gemeinsam(t, db, ctx, modelVon[Vorgang](db), geo,
			func() { mussOk(t, Repo[Halter](db).Delete(ctx, weg.ID)) },
			verweis(ctx, halter), verweis(ctx, weg.ID), verweis(anderer, dessen.ID))
		if !errors.Is(errs[1], ErrInvalidReference) {
			t.Errorf("gelöschtes Ziel: %v, erwartet ErrInvalidReference", errs[1])
		}
		mussOk(t, errors.Join(errs[0], errs[2]))
		if n := vorgangEvents(t, db); n != 4 {
			t.Errorf("%d Events, erwartet 4", n)
		}
	})
}

// Das Löschen eines Ziels wartet, bis der Append geschrieben ist.
func TestAppendHaeltDasLoeschenDesZielsAuf(t *testing.T) {
	t.Parallel()
	jeAnlage(t, func(t *testing.T, db *DB, ctx context.Context, halter ID, _ string) {
		if db.dial.name() != "postgres" {
			t.Skip("braucht PostgreSQL (LOCK TABLE)")
		}
		db.appendWait = time.Minute // der Append bleibt im gemeinsamen Schreiber stehen
		var wg sync.WaitGroup
		var errAppend, errDelete error
		mussOk(t, db.Tx(ctx, func(tx Tx) error {
			// Der Append kommt bis zum Read-Model und bleibt dort stehen.
			if _, err := tx.q().ExecContext(ctx, `LOCK TABLE vorgang IN EXCLUSIVE MODE`); err != nil {
				return err
			}
			wg.Go(func() {
				_, errAppend = New[Vorgang](db).Append(ctx, VorgangZugeordnet{Halter: halter}, VorgangVertreten{Halter: halter})
			})
			wartetAufSperre(db, nil)
			geloescht := make(chan struct{})
			wg.Go(func() {
				defer close(geloescht)
				errDelete = Repo[Halter](db).Delete(ctx, halter)
			})
			wartetAufSperren(db, 2, geloescht)
			return nil
		}))
		wg.Wait()
		mussOk(t, errAppend)
		if !errors.Is(errDelete, ErrReferenceInUse) {
			t.Errorf("Delete: %v, erwartet ErrReferenceInUse", errDelete)
		}
	})
}

// Ohne neuen Verweis sperrt ein Append kein Ziel.
func TestAppendOhneNeueVerweiseSperrtNichts(t *testing.T) {
	t.Parallel()
	jeAnlage(t, func(t *testing.T, db *DB, ctx context.Context, halter ID, _ string) {
		if !db.writesInBulk() {
			t.Skip("SQLite hat nur einen Schreiber")
		}
		v := New[Vorgang](db)
		_, err := v.Append(ctx, VorgangZugeordnet{Halter: halter}, VorgangVertreten{Halter: halter})
		mussOk(t, err)
		mussOk(t, db.Tx(ctx, func(tx Tx) error {
			if _, err := Repo[Halter](tx).GetForUpdate(ctx, halter); err != nil {
				return err
			}
			kurz, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := v.Append(kurz, VorgangNotiert{})
			return err
		}))
	})
}

// Die Sperre der Ziele bleibt in der Heimatregion, siehe
// TestSperreInFremderRegionHaeltHeimatNichtAuf.
func TestAppendMitVerweisWartetNichtAufFremdeRegion(t *testing.T) {
	t.Parallel()
	db, ctx, halter, _ := vorgangDBIn(t, syncRegionen)
	if db.dial.name() != "postgres" {
		t.Skip("braucht PostgreSQL (LOCK TABLE auf eine Partition)")
	}
	sperreRegion(t, db, "na")
	for i := range 12 {
		kurz, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, err := New[Vorgang](db).Append(kurz, VorgangZugeordnet{Halter: halter}, VorgangVertreten{Halter: halter})
		cancel()
		if err != nil {
			t.Fatalf("Durchgang %d: %v", i+1, err)
		}
	}
}
