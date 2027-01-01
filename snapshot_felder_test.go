package orm

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
)

// Felder mit json:"-" gehören zum Zustand: Sie überstehen Snapshot und Export.

type Schloss struct {
	Aggregate
	Name     string
	Gesperrt bool    `json:"-"`
	Pruefer  *string `json:"-"`
	Versuche int
}

type SchlossGebaut struct{ Name string }
type SchlossGesperrt struct{ Pruefer string }
type SchlossVersucht struct{}

func (s *Schloss) Apply(e Event) error {
	switch ev := e.Payload.(type) {
	case SchlossGebaut:
		s.Name = ev.Name
	case SchlossGesperrt:
		s.Gesperrt, s.Pruefer = true, &ev.Pruefer
	case SchlossVersucht:
		s.Versuche++
	}
	return nil
}

func schlossDB(t *testing.T) (*DB, context.Context, *Schloss) {
	t.Helper()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Schloss](db, EventSourced(), SnapshotEvery(2), Events(E[SchlossGebaut]("schloss.gebaut"),
		E[SchlossGesperrt]("schloss.gesperrt"), E[SchlossVersucht]("schloss.versucht")))
	mussOk(t, db.Migrate(context.Background()))
	ctx := WithTenant(context.Background(), SingleTenant)
	s := New[Schloss](db)
	_, err = s.Append(ctx, SchlossGebaut{Name: "Tor"}, SchlossGesperrt{Pruefer: "Wart"})
	mussOk(t, err)
	mussOk(t, db.maybeSnapshot(context.Background(), modelVon[Schloss](db), ""))
	return db, ctx, s
}

func versuche(t *testing.T, db *DB, ctx context.Context, s *Schloss, n int) {
	t.Helper()
	for range n {
		_, err := s.Append(ctx, SchlossVersucht{})
		mussOk(t, err)
	}
	mussOk(t, db.maybeSnapshot(context.Background(), modelVon[Schloss](db), ""))
}

func erwarteGesperrt(t *testing.T, db *DB, ctx context.Context, id ID, versuche int) {
	t.Helper()
	s, err := Load[Schloss](ctx, db, id)
	mussOk(t, err)
	if !s.Gesperrt || s.Pruefer == nil || *s.Pruefer != "Wart" || s.Versuche != versuche || s.Name != "Tor" {
		t.Fatalf("geladen: %+v", s)
	}
}

func neuesterStand(t *testing.T, db *DB) []byte {
	t.Helper()
	var state []byte
	mussOk(t, db.q().QueryRowContext(context.Background(),
		`SELECT state FROM schloss_snapshots ORDER BY aggregate_seq DESC LIMIT 1`).Scan(&state))
	return state
}

func TestSnapshotTraegtFelderOhneJSONAusgabe(t *testing.T) {
	t.Parallel()
	db, ctx, s := schlossDB(t)
	erwarteGesperrt(t, db, ctx, s.ID(), 0)
	// Ältere Instanzen lesen den Stand weiter und übergehen den Zusatz.
	mussOk(t, json.Unmarshal(neuesterStand(t, db), new(Schloss)))
}

func TestSnapshotOhneZusatzWirdNichtVerwendet(t *testing.T) {
	t.Parallel()
	db, ctx, s := schlossDB(t)
	versuche(t, db, ctx, s, 2)
	projiziere(t, db, "Schloss")
	mussOk(t, db.maybeArchive(context.Background(), modelVon[Schloss](db), ""))
	// So schreibt eine ältere Instanz.
	_, err := db.q().ExecContext(context.Background(), `UPDATE schloss_snapshots SET state = ?`,
		[]byte(`{"Name":"Tor","Versuche":2}`))
	mussOk(t, err)

	erwarteGesperrt(t, db, ctx, s.ID(), 2)
	alt, err := s.AtVersion(ctx, 4)
	mussOk(t, err)
	if !alt.(*Schloss).Gesperrt {
		t.Fatal("AtVersion ohne Sperre")
	}
	versuche(t, db, ctx, s, 2)
	if !bytes.Contains(neuesterStand(t, db), []byte(`"Gesperrt":true`)) {
		t.Fatalf("neuer Stand ohne Zusatz: %s", neuesterStand(t, db))
	}
	erwarteGesperrt(t, db, ctx, s.ID(), 4)
}

func TestSnapshotOhneSolcheFelderBleibtReinesJSON(t *testing.T) {
	t.Parallel()
	db, ctx := esTestDB(t, ticketEvents(), SnapshotEvery(1))
	tk := New[Ticket](db)
	_, err := tk.Append(ctx, TicketOpened{Title: "A"})
	mussOk(t, err)
	mussOk(t, db.maybeSnapshot(context.Background(), modelVon[Ticket](db), ""))
	var state []byte
	mussOk(t, db.q().QueryRowContext(ctx, `SELECT state FROM ticket_snapshots`).Scan(&state))
	plain, err := json.Marshal(tk)
	mussOk(t, err)
	want := markForm(modelVon[Ticket](db).formMark(new(Ticket)), plain)
	if !bytes.Equal(state, want) {
		t.Fatalf("Stand %s, erwartet %s", state, want)
	}
}

func TestExportDesReadModelsTraegtFelderOhneJSONAusgabe(t *testing.T) {
	t.Parallel()
	db, _, _ := schlossDB(t)
	var out bytes.Buffer
	mussOk(t, db.Tenants().Export(context.Background(), SingleTenant, &out))
	for line := range strings.Lines(out.String()) {
		if strings.Contains(line, `"type":"row"`) {
			if !strings.Contains(line, `"hidden":{"Gesperrt":true,"Pruefer":"Wart"}`) {
				t.Fatalf("Zeile ohne verborgene Felder: %s", line)
			}
			return
		}
	}
	t.Fatal("keine Zeile im Export")
}
