package orm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

// archiviertesTicket legt ein Ticket an, dessen Anfang im Archiv liegt, und
// entfernt danach den Stand: Zum Falten bleibt nur das Log.
func archiviertesTicket(t *testing.T) (*DB, context.Context, *Ticket) {
	t.Helper()
	bg := context.Background()
	db := umzugsDB(t)
	m := db.reg.byName["Ticket"]
	ctx := inRegion(neuerTenant(t, db, "Faltet"), "eu-central")
	tk := ticketMitNotiz(t, db, ctx)
	for range 2 {
		if err := db.maybeSnapshot(bg, m, "eu-central"); err != nil {
			t.Fatal(err)
		}
		ticketMitEreignissen(t, db, ctx, tk, 2)
	}
	projiziere(t, db, "Ticket")
	if err := errors.Join(db.maybeSnapshot(bg, m, "eu-central"), db.maybeArchive(bg, m, "eu-central")); err != nil {
		t.Fatal(err)
	}
	if len(zeilen(t, db, "ticket_events_archive", "aggregate_id", tk.ID())) == 0 {
		t.Fatal("Vorlauf: nichts archiviert")
	}
	sqlAusfuehren(t, db, `DELETE FROM ticket_snapshots WHERE aggregate_id = ?`, tk.ID().String())
	return db, ctx, tk
}

// Ohne Stand reicht das Hot-Log nicht: Load liest dann auch das Archiv, statt
// das Aggregat ab der Mitte zu falten.
func TestLoadOhneStandLiestDasArchiv(t *testing.T) {
	t.Parallel()
	db, ctx, tk := archiviertesTicket(t)
	got, err := Load[Ticket](ctx, db, tk.ID())
	if err != nil {
		t.Fatal(err)
	}
	if got.Version() != tk.Version() || got.Title != tk.Title || !slices.Equal(got.Notes, tk.Notes) {
		t.Errorf("Version %d, %q, %d Notizen; erwartet %d, %q, %d",
			got.Version(), got.Title, len(got.Notes), tk.Version(), tk.Title, len(tk.Notes))
	}
}

// Fehlt ein Ereignis ganz, gibt es einen Fehler statt eines gekürzten Stands.
func TestLoadMeldetFehlendesEreignis(t *testing.T) {
	t.Parallel()
	for _, seq := range []int{1, 2} {
		db, ctx, tk := archiviertesTicket(t)
		for _, table := range []string{"ticket_events", "ticket_events_archive"} {
			sqlAusfuehren(t, db, `DELETE FROM `+table+` WHERE aggregate_id = ? AND aggregate_seq = ?`, tk.ID().String(), seq)
		}
		got, err := Load[Ticket](ctx, db, tk.ID())
		if err == nil || !strings.Contains(err.Error(), "fehlt") {
			t.Errorf("Ereignis %d entfernt: %+v, %v", seq, got, err)
		}
	}
}
