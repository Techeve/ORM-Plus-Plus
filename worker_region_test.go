package orm

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// Hintergrundarbeit je Region: eine Region, die scheitert oder
// hängt, hält Projektion und Reaktoren der übrigen nicht auf — und nicht den
// Herzschlag. Die Fehlerinjektion ersetzt die tote Region.

var errRegionTot = errors.New("Region nicht erreichbar")

func workerRegionDB(t *testing.T, hook func(ctx context.Context, geo string) error, vorMigrate ...func(*DB)) (*DB, context.Context) {
	t.Helper()
	db, err := Open(newTestStore(t)())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Ticket](db, EventSourced(), ticketEvents())
	Topology(db, Region("aa"), Region("bb"))
	for _, stelleEin := range vorMigrate {
		stelleEin(db)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	db.faultHook = hook
	return db, WithTenant(context.Background(), SingleTenant)
}

// ereignisse legt je Region ein Ticket an — nur Regionen mit Ereignissen
// haben etwas zu verarbeiten.
func ereignisse(t *testing.T, db *DB, ctx context.Context, geos ...string) {
	t.Helper()
	for _, g := range geos {
		if _, err := New[Ticket](db).Append(WithGeo(ctx, g), TicketOpened{Title: "in " + g}); err != nil {
			t.Fatal(err)
		}
	}
}

func checkpointVon(t *testing.T, db *DB, consumer, geo string) int64 {
	t.Helper()
	cp, err := getCheckpoint(context.Background(), db.q(), consumer, geo)
	if err != nil {
		t.Fatal(err)
	}
	return cp
}

func TestProjektionUeberspringtScheiterndeRegion(t *testing.T) {
	t.Parallel()
	db, ctx := workerRegionDB(t, func(_ context.Context, geo string) error {
		if geo == "aa" {
			return errRegionTot
		}
		return nil
	})
	ereignisse(t, db, ctx, "aa", "bb")
	db.newRegionWorker("").processOnce(context.Background())
	if cp := checkpointVon(t, db, "projection:ticket", "bb"); cp != 1 {
		t.Fatalf("Checkpoint bb = %d, erwartet 1 — die tote Region aa hat bb aufgehalten", cp)
	}
}

func TestReaktorStelltGesundeRegionZuObwohlEineAusfaellt(t *testing.T) {
	t.Parallel()
	db, ctx := workerRegionDB(t, func(_ context.Context, geo string) error {
		if geo == "aa" {
			return errRegionTot
		}
		return nil
	})
	var mu sync.Mutex
	var got []string
	OnEvent[Ticket](db, "ticket.*", func(_ context.Context, ce CloudEvent, _ Tx) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, ce.Geo)
		return nil
	}, Named("region-view"))
	ereignisse(t, db, ctx, "aa", "bb")
	db.newRegionWorker("").processOnce(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0] != "bb" {
		t.Fatalf("Zustellungen = %v, erwartet das Ereignis aus bb", got)
	}
}

// Eine hängende Region (Abfrage ohne Antwort) hat ihre eigene Frist.
func TestHaengendeRegionHatEigeneFrist(t *testing.T) {
	t.Parallel()
	db, ctx := workerRegionDB(t, func(ctx context.Context, geo string) error {
		if geo == "aa" {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	db.regionTimeout = time.Second
	ereignisse(t, db, ctx, "aa", "bb")
	start := time.Now()
	db.newRegionWorker("").processOnce(context.Background())
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("Durchlauf dauerte %v — die hängende Region hält ihn fest", d)
	}
	if cp := checkpointVon(t, db, "projection:ticket", "bb"); cp != 1 {
		t.Fatalf("Checkpoint bb = %d, erwartet 1", cp)
	}
}

// Nach einem Fehler pausiert die Region kurz: der nächste Durchlauf zahlt
// ihre Frist nicht noch einmal.
func TestScheiterndeRegionPausiert(t *testing.T) {
	t.Parallel()
	var calls int
	var mu sync.Mutex
	db, ctx := workerRegionDB(t, func(_ context.Context, geo string) error {
		if geo != "aa" {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		calls++
		return errRegionTot
	})
	db.regionPause = time.Hour
	ereignisse(t, db, ctx, "aa", "bb")
	w := db.newRegionWorker("")
	w.processOnce(context.Background())
	w.processOnce(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if calls != 1 {
		t.Fatalf("Region aa wurde %d-mal versucht, erwartet 1 (Pause)", calls)
	}
}

// Der Herzschlag läuft unabhängig von der Hintergrundarbeit weiter.
func TestHerzschlagLaeuftBeiHaengenderRegionWeiter(t *testing.T) {
	t.Parallel()
	db, _ := workerRegionDB(t, func(ctx context.Context, geo string) error {
		<-ctx.Done() // jede Region hängt
		return ctx.Err()
	}, func(db *DB) { db.beatEvery = 20 * time.Millisecond })
	db.regionTimeout = time.Hour
	if err := db.StartWorkers(context.Background()); err != nil {
		t.Fatal(err)
	}
	beat := func() string {
		var s string
		if err := db.q().QueryRowContext(context.Background(),
			`SELECT last_heartbeat FROM ormpp_instances WHERE instance_id = ?`, db.instanceID.String()).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := beat()
	deadline := time.Now().Add(3 * time.Second)
	for beat() == first {
		if time.Now().After(deadline) {
			t.Fatal("Herzschlag steht, während die Arbeit hängt")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Ein Rückstand wird in Stapeln projiziert und trotzdem bis zum Ende
// abgearbeitet.
func TestProjektionArbeitetRueckstandInStapelnAb(t *testing.T) {
	t.Parallel()
	db, ctx := workerRegionDB(t, nil)
	db.work.maxBatch = 50
	notes := make([]any, 2*db.work.maxBatch+10)
	for i := range notes {
		notes[i] = NoteAdded{Note: "n"}
	}
	tk := New[Ticket](db)
	if _, err := tk.Append(WithGeo(ctx, "aa"), TicketOpened{Title: "viel"}); err != nil {
		t.Fatal(err)
	}
	if _, err := tk.Append(WithGeo(ctx, "aa"), notes...); err != nil {
		t.Fatal(err)
	}
	db.newRegionWorker("").processOnce(context.Background())
	want := int64(len(notes) + 1)
	if cp := checkpointVon(t, db, "projection:ticket", "aa"); cp != want {
		t.Fatalf("Checkpoint = %d, erwartet %d", cp, want)
	}
}
