package orm

import (
	"context"
	"strings"
	"testing"
	"time"
)

// Fehlertexte der Umrechnung können entschlüsselte Werte zitieren.
func TestNachlaufFehlertextVerraetKeinenKlartext(t *testing.T) {
	t.Parallel()
	const geheim = "geburtstag-geheim"
	datum := func(_ context.Context, old NlGeheimV1) (NlTresor, error) {
		_, err := time.Parse(time.DateOnly, old.Pin)
		return NlTresor{Pin: old.Pin}, err
	}
	for name, start := range map[string]struct{ vorher bool }{"beim Umbau": {true}, "im Nachlauf": {false}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			alt := mussStarten(t, store, nlTresorGen1, siegelSchluessel)
			g := &NlGeheim{Name: "g", Pin: geheim}
			if start.vorher {
				mussEinfuegen(t, alt, einzeln, g)
			}
			neu := mussStarten(t, store, nlTresorGen2(datum), siegelSchluessel)
			if !start.vorher {
				mussEinfuegen(t, alt, einzeln, g)
				nlNachlauf(t, neu)
			}

			wartend := nlWartend(t, neu)
			mussOk(t, alt.Close())
			err := neu.FinalizeMigration(context.Background(), 2)

			if !strings.Contains(wartend, g.ID.String()) || !strings.Contains(wartend, "*time.ParseError") {
				t.Fatalf("Warteschlange ohne Schlüssel oder Art: %q", wartend)
			}
			if err == nil || strings.Contains(wartend+err.Error(), geheim) {
				t.Fatalf("Klartext gespeichert oder gemeldet: %q / %v", wartend, err)
			}
		})
	}
}
