package orm

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// Fällt eine Region aus, laufen Reaktoren, Projektion, Snapshots und Archiv der
// übrigen weiter; die ausgefallene holt danach alles nach.
func TestAusfallEinerRegionHaeltNachbarnNichtAuf(t *testing.T) {
	t.Parallel()
	db, err := Open(newTestStore(t)())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Ticket](db, EventSourced(), ticketEvents(), SnapshotEvery(2), SnapshotKeepLast(2))
	Topology(db, Region("aa"), Region("bb"))
	zugestellt := make(chan string, 100)
	OnEvent[Ticket](db, "ticket.*", func(_ context.Context, ce CloudEvent, _ Tx) error {
		zugestellt <- fmt.Sprintf("%s/%d", ce.Geo, ce.Sequence)
		return nil
	}, Named("ausfall-view"))
	bg := context.Background()
	if err := db.Migrate(bg); err != nil {
		t.Fatal(err)
	}
	if !partitioniert(db) {
		t.Skip("ohne Partitionen kann keine Region für sich ausfallen")
	}
	tn, err := db.Tenants().Create(bg, TenantInfo{Name: "Ausfall"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithTenant(bg, tn.ID)
	ereignisse(t, db, ctx, "aa")
	wieder := stummeRegion(t, db, "aa")
	if err := db.StartWorkers(bg); err != nil {
		t.Fatal(err)
	}

	tk := New[Ticket](db)
	for i := range 6 {
		var ev any = NoteAdded{Note: "n"}
		if i == 0 {
			ev = TicketOpened{Title: "in bb"}
		}
		if _, err := tk.Append(WithGeo(ctx, "bb"), ev); err != nil {
			t.Fatal(err)
		}
		erwarteZustellung(t, zugestellt, fmt.Sprintf("bb/%d", i+1))
		time.Sleep(maintainBusy) // je Runde einmal Snapshots und Archiv
	}
	if cp := checkpointVon(t, db, "projection:ticket", "bb"); cp != 6 {
		t.Errorf("Projektion bb steht bei %d, erwartet 6", cp)
	}
	for _, tbl := range []string{"ticket_snapshots", "ticket_events_archive"} {
		var n int
		if err := db.q().QueryRowContext(bg, fmt.Sprintf(`SELECT COUNT(*) FROM %q WHERE geo = 'bb'`, tbl)).Scan(&n); err != nil || n == 0 {
			t.Errorf("%s: %d Zeilen in bb (%v)", tbl, n, err)
		}
	}

	wieder()
	erwarteZustellung(t, zugestellt, "aa/1")
}

func erwarteZustellung(t *testing.T, zugestellt <-chan string, want string) {
	t.Helper()
	select {
	case got := <-zugestellt:
		if got != want {
			t.Fatalf("zugestellt: %s, erwartet %s", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s kam binnen 5 s nicht beim Reaktor an", want)
	}
}

// stummeRegion lässt jeden Zugriff der Worker auf eine Region hängen: auf
// PostgreSQL durch eine echte Sperre, sonst durch Fehlerinjektion.
func stummeRegion(t *testing.T, db *DB, region string) (wieder func()) {
	t.Helper()
	db.regionPause = 100 * time.Millisecond
	if db.dial.name() == "postgres" {
		return sperreRegion(t, db, region)
	}
	da := make(chan struct{})
	db.faultHook = func(ctx context.Context, geo string) error {
		if geo != region {
			return nil
		}
		select {
		case <-da:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return func() { close(da) }
}

// Während eines Umzugs liegen Events, Snapshots und Archiv eines Aggregats kurz in
// verschiedenen Regionen. Wer dann nur eine Region liest, darf keinen
// unvollständigen Stand sehen oder schreiben.
func TestAggregatImUmzugBleibtVollstaendig(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, _ := geoTestDB(t, newTestStore(t), Region("eu"), Region("na"))
	tn, err := db.Tenants().Create(bg, TenantInfo{Name: "Umzug"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithTenant(bg, tn.ID)
	m := db.reg.byName["Ticket"]
	workers := func() {
		for _, w := range db.regionWorkers() {
			w.processOnce(bg)
		}
	}

	tk := New[Ticket](db)
	if _, err := tk.Append(WithGeo(ctx, "eu"), TicketOpened{Title: "zieht um"}); err != nil {
		t.Fatal(err)
	}
	for range 2 { // zwei Snapshots, danach ist der Anfang archiviert
		if _, err := tk.Append(WithGeo(ctx, "eu"), NoteAdded{Note: "n"}); err != nil {
			t.Fatal(err)
		}
		if err := db.snapshotAggregate(bg, m, tk.ID().String(), tn.ID, ""); err != nil {
			t.Fatal(err)
		}
	}
	workers()

	f := geoFilter{cond: `"tenant_id" = ?`, args: []any{tn.ID.String()}}
	if err := db.moveEvents(bg, db, esEventsTable(m), f, "na"); err != nil {
		t.Fatal(err)
	}
	workers()

	got, err := Load[Ticket](WithGeo(ctx, "na"), db, tk.ID())
	if err != nil || got.Title != "zieht um" || len(got.Notes) != 2 {
		t.Errorf("Load: %+v (%v)", got, err)
	}
	rows, err := Query[Ticket](db, ctx).All()
	if err != nil || len(rows) == 0 {
		t.Fatalf("Read-Model: %d Zeilen (%v)", len(rows), err)
	}
	for _, r := range rows {
		if r.Title != "zieht um" || len(r.Notes) != 2 {
			t.Errorf("Read-Model: %+v", r)
		}
	}
}

// Die Worker belegen zusammen höchstens den halben Pool, auch bei vielen Regionen.
func TestWorkerLassenVerbindungenFrei(t *testing.T) {
	t.Parallel()
	var jetzt, meist atomic.Int32
	db, _ := workerRegionDB(t, func(context.Context, string) error {
		meist.Store(max(meist.Load(), jetzt.Add(1)))
		time.Sleep(20 * time.Millisecond)
		jetzt.Add(-1)
		return nil
	}, func(db *DB) { Topology(db, Region("cc"), Region("dd"), Region("ee")) })
	if got, want := cap(db.workSlots), max(db.dial.maxConns()/2, 1); got != want {
		t.Fatalf("%d Plätze für %d Verbindungen, erwartet %d", got, db.dial.maxConns(), want)
	}
	db.workSlots = make(chan struct{}, 2)
	if err := db.StartWorkers(context.Background()); err != nil {
		t.Fatal(err)
	}
	for frist := time.Now().Add(30 * time.Second); partitioniert(db) && meist.Load() < 2 && time.Now().Before(frist); {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(time.Second)
	if n := meist.Load(); n > 2 {
		t.Errorf("%d Aufgaben zugleich, erlaubt sind 2", n)
	}
	if n := meist.Load(); partitioniert(db) && n < 2 {
		t.Errorf("die Regionen laufen nacheinander (%d zugleich)", n)
	}
}
