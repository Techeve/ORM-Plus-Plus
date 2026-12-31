package orm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestMehrereInstanzenGleichzeitig: Start auf leerer Datenbank und Wettlauf
// um eine Lease, so wie beim Rollout mehrerer Instanzen.
func TestMehrereInstanzenGleichzeitig(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	dbs := make([]*DB, 4)
	errs := make([]error, len(dbs))
	var wg sync.WaitGroup
	for i := range dbs {
		db, err := Open(store())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		Register[Posten](db, CRUD())
		Register[Ticket](db, EventSourced(), ticketEvents())
		dbs[i] = db
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = db.Migrate(bg)
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	for _, vorher := range []string{
		`DELETE FROM ormpp_leases`, // frei
		`UPDATE ormpp_leases SET holder = 'tot', expires_at = '2020-01-01T00:00:00Z'`, // abgelaufen
	} {
		if _, err := dbs[0].q().ExecContext(bg, vorher); err != nil {
			t.Fatal(err)
		}
		var halter atomic.Int32
		for _, db := range dbs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ok, err := db.acquireLease(bg, "wettlauf", time.Minute)
				if err != nil {
					t.Errorf("acquireLease: %v", err)
				}
				if ok {
					halter.Add(1)
				}
			}()
		}
		wg.Wait()
		if n := halter.Load(); n != 1 {
			t.Errorf("%d Halter nach %q", n, vorher)
		}
	}
}

// Meldet execDDL Erfolg, muss die Instanz das Ergebnis auch sehen: Migrate
// liest gleich danach die Spalten und baut darauf auf.
func TestGleichzeitigeDDLIstSichtbar(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	dbs := make([]*DB, 4)
	for i := range dbs {
		db, err := Open(store())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		dbs[i] = db
	}
	for _, step := range []struct{ stmt, table, column string }{
		{`CREATE TABLE IF NOT EXISTS sichtbar_a (id TEXT PRIMARY KEY)`, "sichtbar_a", "id"},
		{`CREATE TABLE "sichtbar_b" (id TEXT PRIMARY KEY)`, "sichtbar_b", "id"},
		{`ALTER TABLE sichtbar_a ADD COLUMN neu TEXT NOT NULL DEFAULT ''`, "sichtbar_a", "neu"},
		{`ALTER TABLE "sichtbar_b" ADD COLUMN "neu" TEXT`, "sichtbar_b", "neu"},
	} {
		var wg sync.WaitGroup
		for _, db := range dbs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := db.execDDL(bg, db.q(), step.stmt); err != nil {
					t.Errorf("%s: %v", step.stmt, err)
					return
				}
				cols, err := db.dial.tableColumns(db.q(), step.table)
				if err != nil || !slices.Contains(cols, step.column) {
					t.Errorf("%s: Spalten %v, %v", step.stmt, cols, err)
				}
			}()
		}
		wg.Wait()
	}
}

func TestHoldLease(t *testing.T) {
	t.Parallel()
	db, _ := postenDB(t)
	bg := context.Background()
	const ttl = 600 * time.Millisecond
	if ok, err := db.acquireLease(bg, "lang", ttl); !ok || err != nil {
		t.Fatalf("acquireLease: %v, %v", ok, err)
	}
	held, release := db.holdLease(bg, "lang", ttl)
	defer release()
	time.Sleep(2 * ttl)
	if held.Err() != nil {
		t.Fatalf("Lease trotz Erneuerung verloren: %v", context.Cause(held))
	}
	if _, err := db.q().ExecContext(bg, `UPDATE ormpp_leases SET holder = 'andere', expires_at = '2999-01-01T00:00:00Z' WHERE name = 'lang'`); err != nil {
		t.Fatal(err)
	}
	select {
	case <-held.Done():
		wantErr(t, "Ursache", context.Cause(held), errLeaseLost)
	case <-time.After(10 * ttl):
		t.Error("Aufgabe läuft trotz verlorener Lease weiter")
	}
}

func TestCheckpointNurVomBekanntenStand(t *testing.T) {
	t.Parallel()
	db, _ := postenDB(t)
	bg := context.Background()
	m := db.reg.byName["Ticket"]
	_, err := db.claimCheckpoint(bg, m, "test", "local")
	mussOk(t, err)
	for _, s := range []struct {
		from checkpoint
		to   int64
		want error
	}{
		{checkpoint{}, 5, nil},
		{checkpoint{}, 3, errCheckpointMoved},
		{checkpoint{seq: 5}, 9, nil},
		{checkpoint{seq: 5}, 7, errCheckpointMoved},
	} {
		if err := advanceCheckpoint(bg, db.q(), m, "test", "local", s.from, s.to); !errors.Is(err, s.want) {
			t.Errorf("%d→%d: %v, erwartet %v", s.from.seq, s.to, err, s.want)
		}
	}
	// Events verschwinden, während ein Worker mit dem alten Stand arbeitet.
	alt, err := readCheckpoint(bg, db.q(), "test", "local")
	if alt.seq != 9 || err != nil {
		t.Errorf("Checkpoint %d, %v", alt.seq, err)
	}
	if err := db.capCheckpoints(bg, db.q(), m); err != nil {
		t.Fatal(err)
	}
	wantErr(t, "veralteter Stand", advanceCheckpoint(bg, db.q(), m, "test", "local", alt, 10), errCheckpointMoved)
	if cp, err := getCheckpoint(bg, db.q(), "test", "local"); cp != 0 || err != nil {
		t.Errorf("Checkpoint über der Log-Spitze: %d, %v", cp, err)
	}
}

func TestAppendUndUmgebendeTx(t *testing.T) {
	t.Parallel()
	db, tenant := postenDB(t)
	abbruch := errors.New("abbruch")

	t.Run("Rollback", func(t *testing.T) {
		ctx := tenant(t)
		events := Watch[Ticket](ctx, db)
		tk := New[Ticket](db)
		if _, err := tk.Append(ctx, TicketOpened{Title: "echt"}); err != nil {
			t.Fatal(err)
		}
		tid := tk.ID()
		wantErr(t, "Tx", db.Tx(ctx, func(tx Tx) error {
			in, err := Load[Ticket](ctx, tx, tid)
			if err != nil {
				return err
			}
			tk = in
			if _, err := in.Append(ctx, NoteAdded{Note: "verworfen"}); err != nil {
				return err
			}
			return abbruch
		}), abbruch)
		if tk.Version() != 1 {
			t.Errorf("Version nach Rollback: %d", tk.Version())
		}
		tk.rt.h = db // das Aggregat überlebt seine Tx
		if _, err := tk.Append(ctx, NoteAdded{Note: "gültig"}); err != nil {
			t.Fatalf("Append nach Rollback: %v", err)
		}
		if len(tk.Notes) != 1 || tk.Notes[0] != "gültig" || tk.Title != "echt" {
			t.Errorf("Zustand trägt verworfene Events: %+v", tk)
		}
		for _, want := range []int64{1, 2} {
			select {
			case ce := <-events:
				if ce.AggregateSeq != want || strings.Contains(string(ce.Data), "verworfen") {
					t.Errorf("Watch meldet %d %s, erwartet Event %d", ce.AggregateSeq, ce.Data, want)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Watch meldet nichts")
			}
		}
	})
	t.Run("neues Aggregat über Wiederholung", func(t *testing.T) {
		ctx := tenant(t)
		var tk *Ticket
		for _, want := range []error{abbruch, nil} {
			err := db.Tx(ctx, func(tx Tx) error {
				if tk == nil {
					tk = New[Ticket](tx)
				}
				tk.rt.h = tx
				if _, err := tk.Append(ctx, TicketOpened{Title: "neu"}, NoteAdded{Note: "n"}); err != nil {
					return err
				}
				return want
			})
			wantErr(t, "Tx", err, want)
		}
		got, err := Load[Ticket](ctx, db, tk.ID())
		if err != nil || got.Version() != 2 || got.Title != "neu" || len(got.Notes) != 1 {
			t.Errorf("%+v, %v", got, err)
		}
	})
	t.Run("fremder Tenant", func(t *testing.T) {
		a, b := tenant(t), tenant(t)
		tk := New[Ticket](db)
		if _, err := tk.Append(a, TicketOpened{Title: "a"}); err != nil {
			t.Fatal(err)
		}
		_, err := tk.Append(b, NoteAdded{Note: "fremd"})
		wantErr(t, "Append", err, ErrNotFound)
		for ce, err := range Stream[Ticket](b, db) {
			t.Errorf("Stream zeigt fremdes Event %+v (%v)", ce, err)
		}
	})
	t.Run("gleichzeitige Appends", func(t *testing.T) {
		ctx := tenant(t)
		tk := New[Ticket](db)
		if _, err := tk.Append(ctx, TicketOpened{Title: "x"}); err != nil {
			t.Fatal(err)
		}
		kopien := make([]*Ticket, 6)
		for i := range kopien {
			var err error
			if kopien[i], err = Load[Ticket](ctx, db, tk.ID()); err != nil {
				t.Fatal(err)
			}
		}
		var wg sync.WaitGroup
		var gewonnen atomic.Int32
		for i, kopie := range kopien {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := kopie.Append(ctx, NoteAdded{Note: fmt.Sprint(i)})
				if err == nil {
					gewonnen.Add(1)
				} else if !errors.Is(err, ErrVersionConflict) {
					t.Errorf("unerwarteter Fehler: %v", err)
				}
			}()
		}
		wg.Wait()
		if n := gewonnen.Load(); n != 1 {
			t.Errorf("%d Appends auf derselben Version gewonnen", n)
		}
	})
}

func TestWatchReihenfolge(t *testing.T) {
	t.Parallel()
	db, tenant := postenDB(t)
	ctx := tenant(t)
	id, _ := tenantFrom(ctx)
	events := Watch[Ticket](ctx, db)
	m := db.reg.byName["Ticket"]
	for _, seq := range []int64{2, 1} {
		db.publish(m, CloudEvent{Tenant: id, Geo: "local", Sequence: seq})
	}
	for range 2 {
		select {
		case <-events:
		case <-time.After(5 * time.Second):
			t.Fatal("Event verschluckt")
		}
	}
}

func TestReaktor(t *testing.T) {
	t.Parallel()
	db, tenant := postenDB(t)
	a, b := tenant(t), tenant(t)
	var mu sync.Mutex
	gesehen := map[string]int{}
	fehler := true
	OnEvent[Ticket](db, "*", func(ctx context.Context, ce CloudEvent, tx Tx) error {
		mu.Lock()
		defer mu.Unlock()
		insertPosten(t, tx, WithTenant(ctx, ce.Tenant), ce.ID)
		if fehler {
			fehler = false
			return errors.New("einmaliger Fehler")
		}
		gesehen[ce.Subject]++
		return nil
	})
	db.regionPause = 10 * time.Millisecond
	open := func(ctx context.Context) string {
		tk := New[Ticket](db)
		if _, err := tk.Append(ctx, TicketOpened{Title: "x"}); err != nil {
			t.Fatal(err)
		}
		return tk.ID().String()
	}
	wait := func(id string) {
		t.Helper()
		for range 500 {
			mu.Lock()
			n := gesehen[id]
			mu.Unlock()
			if n > 0 {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("Event kam beim Reaktor nie an")
	}
	erstes := open(a)
	open(b)
	letztes := open(b)
	if err := db.StartWorkers(context.Background()); err != nil {
		t.Fatal(err)
	}
	wait(letztes)
	// Der Fehlversuch hinterlässt nichts, das Event kam danach genau einmal an.
	// Die Wirkungen stehen erst fest, wenn die Gruppe des Reaktors abschließt.
	n, err := Repo[Posten](db).Query(a).Count()
	for i := 0; i < 500 && n == 0 && err == nil; i++ {
		time.Sleep(20 * time.Millisecond)
		n, err = Repo[Posten](db).Query(a).Count()
	}
	if n != 1 || err != nil || gesehen[erstes] != 1 {
		t.Errorf("%d Wirkungen, %d Zustellungen (%v)", n, gesehen[erstes], err)
	}

	// Purge entfernt die höchsten Sequenzen; das nächste Event erhält eine
	// davon neu und darf nicht unter dem alten Checkpoint verschwinden.
	bID, _ := tenantFrom(b)
	if err := db.Tenants().Archive(a, bID); err != nil {
		t.Fatal(err)
	}
	if err := db.Tenants().Purge(a, bID); err != nil {
		t.Fatal(err)
	}
	wait(open(a))

	db2, _ := postenDB(t)
	for range 2 {
		OnEvent[Ticket](db2, "*", func(context.Context, CloudEvent, Tx) error { return nil })
	}
	if err := db2.StartWorkers(context.Background()); err == nil {
		t.Error("zwei Konsumenten mit gleichem Namen akzeptiert")
	}
}

func TestRebuildProjectionErsetztSnapshots(t *testing.T) {
	t.Parallel()
	db, tenant := postenDB(t)
	ctx := tenant(t)
	id, _ := tenantFrom(ctx)
	m := db.reg.byName["Ticket"]
	tk := New[Ticket](db)
	if _, err := tk.Append(ctx, TicketOpened{Title: "echt"}, NoteAdded{Note: "n"}); err != nil {
		t.Fatal(err)
	}
	if err := db.snapshotAggregate(ctx, m, tk.ID().String(), id, ""); err != nil {
		t.Fatal(err)
	}
	// Snapshot und Zeile aus einer früheren, fehlerhaften Fassung von Apply.
	if _, err := db.q().ExecContext(ctx, fmt.Sprintf(`UPDATE %q SET state = ?`, esSnapsTable(m)), []byte(`{"Title":"alt"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.q().ExecContext(ctx, `UPDATE "ticket" SET title = 'alt'`); err != nil {
		t.Fatal(err)
	}
	if err := db.StartWorkers(context.Background()); err != nil {
		t.Fatal(err)
	}
	for range 5 { // neben dem laufenden Worker
		if err := RebuildProjection[Ticket](ctx, db); err != nil {
			t.Fatal(err)
		}
		if n, err := Query[Ticket](db, ctx).Where(Eq("Title", "echt")).Count(); n != 1 || err != nil {
			t.Fatalf("Read-Model nach Rebuild: %d, %v", n, err)
		}
	}
	got, err := Load[Ticket](ctx, db, tk.ID())
	if err != nil || got.Title != "echt" || len(got.Notes) != 1 {
		t.Errorf("Load nach Rebuild: %+v, %v", got, err)
	}
}

// TestMigrationWiederaufnahme: Backfill und Finalisierung brechen ab und
// werden von einer neuen Instanz fortgesetzt.
func TestMigrationWiederaufnahme(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	open := func() *DB {
		db, err := Open(store())
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	v1 := open()
	Register[Customer](v1, CRUD())
	SchemaVersion(v1, 1)
	if err := v1.Migrate(bg); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := Repo[Customer](v1).Insert(ctx, &Customer{Name: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	v1.Close()

	aufrufe, scheitern := 0, true
	v2 := func() *DB {
		db := open()
		t.Cleanup(func() { db.Close() })
		Register[Account](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, ReplaceModel[CustomerV1, Account](func(_ context.Context, old CustomerV1) (Account, error) {
			aufrufe++
			if scheitern && aufrufe == 3 {
				return Account{}, errors.New("abbruch")
			}
			return Account{Name: old.Name}, nil
		}))
		return db
	}
	if err := v2().Migrate(bg, MigrationPlan{BatchSize: 1}); err == nil {
		t.Fatal("Backfill hätte abbrechen müssen")
	}
	scheitern, aufrufe = false, 0
	db := v2()
	if err := db.Migrate(bg, MigrationPlan{BatchSize: 1}); err != nil {
		t.Fatalf("Wiederaufnahme: %v", err)
	}
	// Die Zeile am Checkpoint noch einmal: In einer anderen Region kann ihre ID fehlen.
	if aufrufe != 2 {
		t.Errorf("%d Zeilen neu übertragen, erwartet 2", aufrufe)
	}

	// Ein Absturz mitten in der Finalisierung: Phase gesetzt, Tabelle schon weg,
	// Queue-Eintrag noch da.
	st, err := db.readSchemaState(bg)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.setPhase(bg, &st, phaseFinalizing); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, changed_at) VALUES ('customer', 'x', 'update', '')`,
		`DROP TABLE "customer"`,
	} {
		if _, err := db.q().ExecContext(bg, stmt); err != nil {
			t.Fatal(err)
		}
	}
	neu := v2()
	if err := neu.Migrate(bg); err != nil {
		t.Fatalf("Neustart während der Finalisierung: %v", err)
	}
	if err := neu.FinalizeMigration(bg, 2); err != nil {
		t.Fatalf("Finalisierung fortsetzen: %v", err)
	}
	if st, err := neu.readSchemaState(bg); err != nil || st.phase != phaseIdle || st.current != 2 {
		t.Errorf("Zustand %+v, %v", st, err)
	}
	if n, err := Repo[Account](neu).Query(ctx).Count(); n != 3 || err != nil {
		t.Errorf("%d Konten, %v", n, err)
	}
}

// TestIndexNachtraeglich: ein später deklarierter Index entsteht beim Upgrade
// auch auf der bestehenden Tabelle.
func TestIndexNachtraeglich(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	migrate := func(version int, opts ...ModelOption) *DB {
		db, err := Open(store())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		Register[Note](db, CRUD(), opts...)
		SchemaVersion(db, version)
		if err := db.Migrate(bg); err != nil {
			t.Fatalf("Migrate v%d: %v", version, err)
		}
		return db
	}
	migrate(1)
	db := migrate(2, Unique("Text"))
	if err := Repo[Note](db).Insert(ctx, &Note{Text: "x"}); err != nil {
		t.Fatal(err)
	}
	wantErr(t, "zweiter gleicher Text", Repo[Note](db).Insert(ctx, &Note{Text: "x"}), ErrUniqueConflict)

	// Ein neues unique-Feld füllt erst der Backfill mit verschiedenen Werten.
	if err := Repo[Note](db).Insert(ctx, &Note{Text: "y"}); err != nil {
		t.Fatal(err)
	}
	type Note struct {
		ID     ID     `orm:"pk"`
		Text   string `orm:"required"`
		Nummer string `orm:"unique"`
	}
	v3, err := Open(store())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v3.Close() })
	Register[Note](v3, CRUD(), Unique("Text"))
	SchemaVersion(v3, 3)
	MigrationTo(v3, 3, BatchScript("nummern", func(context.Context, Batch) error {
		list, err := Repo[Note](v3).Query(ctx).All()
		if err != nil {
			return err
		}
		for _, n := range list {
			n.Nummer = n.Text
			if err := Repo[Note](v3).Update(ctx, n); err != nil {
				return err
			}
		}
		return nil
	}))
	if err := v3.Migrate(bg); err != nil {
		t.Fatalf("neues unique-Feld: %v", err)
	}
	wantErr(t, "gleiche Nummer", Repo[Note](v3).Insert(ctx, &Note{Text: "z", Nummer: "x"}), ErrUniqueConflict)
}
