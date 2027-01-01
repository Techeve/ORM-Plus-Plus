package orm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// UpdateSet und das Leeren von Verweisen lesen die Zeilen stapelweise, nicht alle auf einmal.

// verfaelscheBeim ändert die Zeile ziel, sobald die Zeile ausloeser geschrieben
// wird: nur wer ziel erst danach liest, sieht die Änderung.
func verfaelscheBeim(t *testing.T, db *DB, table string, ausloeser, ziel ID) {
	t.Helper()
	when := fmt.Sprintf(`WHEN (OLD."id" = '%s')`, ausloeser)
	stmt := fmt.Sprintf(`UPDATE %q SET "name" = 'fremd' WHERE "id" = '%s'`, table, ziel)
	if db.dial.name() == "sqlite" {
		vonHand(t, db, fmt.Sprintf(`CREATE TRIGGER spaet AFTER UPDATE ON %q %s BEGIN %s; END`, table, when, stmt))
		return
	}
	nachJederAenderung(t, db, table, "spaet", when, stmt)
}

func kinder(t *testing.T, db *DB, ctx context.Context, n int) (*Abteilung, []*Mitarbeiter) {
	t.Helper()
	abteilung := &Abteilung{Name: "a"}
	mussEinfuegen(t, db, ctx, abteilung)
	var out []*Mitarbeiter
	for range n {
		out = append(out, &Mitarbeiter{Name: "m", Abteilung: &abteilung.ID})
	}
	mussOk(t, Repo[Mitarbeiter](db).InsertMany(ctx, out))
	// Nach dem Schlüssel wie beim Lesen: IDs derselben Millisekunde folgen einander nicht.
	slices.SortFunc(out, func(a, b *Mitarbeiter) int { return strings.Compare(a.ID.String(), b.ID.String()) })
	return abteilung, out
}

func TestSiegelUpdateSetLiestStapelweise(t *testing.T) {
	t.Parallel()
	db, ctx := setnullDB(t, false)
	_, alle := kinder(t, db, ctx, 2*sealedChunk+10)
	verfaelscheBeim(t, db, "mitarbeiter", alle[0].ID, alle[len(alle)-1].ID)
	_, err := Query[Mitarbeiter](db, ctx).UpdateSet(Set("Name", "neu"))
	mussIntegritaet(t, "UpdateSet", err)
	if n := anzahlWo(t, db, "mitarbeiter", `name = 'neu'`); n != 0 {
		t.Errorf("%d Zeilen geändert, erwartet keine", n)
	}
}

func TestSiegelSetNullLiestStapelweise(t *testing.T) {
	t.Parallel()
	db, ctx := setnullDB(t, false)
	abteilung, alle := kinder(t, db, ctx, 2*sealedChunk+10)
	verfaelscheBeim(t, db, "mitarbeiter", alle[0].ID, alle[len(alle)-1].ID)
	err := Repo[Abteilung](db).Delete(ctx, abteilung.ID)
	mussIntegritaet(t, "Delete", err)
	if n := anzahlWo(t, db, "mitarbeiter", "abteilung IS NULL"); n != 0 {
		t.Errorf("%d Verweise geleert, erwartet keine", n)
	}
}

// Über mehrere Stapel, auch nach Bytes geteilte, wird jede Zeile genau einmal geschrieben.
func TestSiegelStapelTreffenJedeZeile(t *testing.T) {
	t.Parallel()
	jeTopologie(t, func(t *testing.T, db *DB, ctx context.Context) {
		db.sealedChunk, db.sealedBytes = 10, 64<<10
		abteilung, _ := kinder(t, db, ctx, 2*db.sealedChunk+10)
		gross := strings.Repeat("x", db.sealedBytes/3)
		for range 7 {
			mussEinfuegen(t, db, ctx, &Mitarbeiter{Name: gross, Abteilung: &abteilung.ID})
		}
		n, err := Query[Mitarbeiter](db, ctx).UpdateSet(Set("Chef", nil))
		if err != nil || n != int64(2*db.sealedChunk+17) {
			t.Fatalf("UpdateSet: %d %v", n, err)
		}
		mussOk(t, Repo[Abteilung](db).Delete(ctx, abteilung.ID))
		if rest := anzahlWo(t, db, "mitarbeiter", "abteilung IS NOT NULL"); rest != 0 {
			t.Errorf("%d Verweise stehen noch", rest)
		}
		ohneFunde(t, db)
	})
}
