package orm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type SyncKonto struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"index"`
	Code string `orm:"unique"`
}

var syncRegionen = []RegionDecl{Region("eu-central"), Region("na")}

// syncDB öffnet die Anlage; der Hintergrund versucht es hier in kurzen Abständen.
func syncDB(t *testing.T, store func() Driver, regions []RegionDecl, models ...func(*DB)) *DB {
	t.Helper()
	db := syncOpen(t, store, regions, models...)
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return db
}

func syncOpen(t *testing.T, store func() Driver, regions []RegionDecl, models ...func(*DB)) *DB {
	t.Helper()
	db, err := Open(store())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	db.indexRetry = 200 * time.Millisecond
	if len(models) == 0 {
		Register[SyncKonto](db, CRUD())
	}
	for _, register := range models {
		register(db)
	}
	if len(regions) > 0 {
		Topology(db, regions...)
	}
	return db
}

func brauchtServer(t *testing.T) {
	t.Helper()
	if b := os.Getenv("ORMPP_TEST_BACKEND"); b != "postgres" && b != "yugabyte" {
		t.Skip("braucht PostgreSQL oder YugabyteDB")
	}
}

// bis wartet, bis fertig zutrifft.
func bis(t *testing.T, was string, fertig func() bool) {
	t.Helper()
	frist := time.Now().Add(3 * time.Minute)
	for !fertig() {
		if time.Now().After(frist) {
			t.Fatalf("Frist abgelaufen: %s", was)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func indexHealth(t *testing.T, db *DB) IndexHealth {
	t.Helper()
	h, err := db.Health(context.Background())
	if err != nil {
		t.Fatalf("Health: %v", err)
	}
	return h.Indexes
}

func waitIndexes(t *testing.T, db *DB) {
	t.Helper()
	var h IndexHealth
	defer func() {
		if t.Failed() {
			t.Logf("Pending %v, Err %q", h.Pending, h.Err)
		}
	}()
	bis(t, "Indizes passen", func() bool {
		h = indexHealth(t, db)
		return len(h.Pending) == 0
	})
}

func catalog(t *testing.T, db *DB) map[string]indexState {
	t.Helper()
	have, err := db.dial.indexes(db.q())
	if err != nil {
		t.Fatalf("Katalog: %v", err)
	}
	return have
}

// neuAnlegen ersetzt einen Index durch eine abweichende Form. Der Abgleich der
// Instanz steht vorher, sonst sähe er den Zwischenstand.
func neuAnlegen(t *testing.T, db *DB, name, createSQL string) {
	t.Helper()
	db.stopIndexSync()
	aufEinerVerbindung(t, db, `DROP INDEX IF EXISTS "`+name+`"`, createSQL)
}

// aufEinerVerbindung: im Verbund kennt eine andere Verbindung eine DDL erst
// nach einem Moment — auch die Instanz, die der Test danach öffnet.
func aufEinerVerbindung(t *testing.T, db *DB, stmts ...string) {
	t.Helper()
	bg := context.Background()
	err := db.onConn(bg, func(q queryer) error {
		for _, stmt := range stmts {
			if err := db.execDDL(bg, q, stmt); err != nil {
				return fmt.Errorf("%s: %w", stmt, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	katalogVerteilen()
}

func katalogVerteilen() {
	if os.Getenv("ORMPP_TEST_BACKEND") == "yugabyte" {
		time.Sleep(3 * time.Second)
	}
}

func alterNameIndex(t *testing.T, db *DB) {
	t.Helper()
	neuAnlegen(t, db, "ix_sync_konto_name", `CREATE INDEX "ix_sync_konto_name" ON "sync_konto" ("name")`)
}

func kontenEinfuegen(t *testing.T, db *DB, namen ...string) {
	t.Helper()
	ctx := WithTenant(context.Background(), SingleTenant)
	if len(db.regions) > 0 {
		ctx = WithGeo(ctx, "eu-central")
	}
	for _, n := range namen {
		if err := Repo[SyncKonto](db).Insert(ctx, &SyncKonto{Name: n, Code: n}); err != nil {
			t.Fatalf("Insert %s: %v", n, err)
		}
	}
}

// beideFormen läuft mit normaler und, wo das Backend teilt, partitionierter Tabelle.
func beideFormen(t *testing.T, fn func(t *testing.T, regions []RegionDecl)) {
	t.Helper()
	for name, regions := range map[string][]RegionDecl{"eine Tabelle": nil, "Partitionen": syncRegionen} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fn(t, regions)
		})
	}
}

func TestIndexFrischPasst(t *testing.T) {
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		db := syncDB(t, newTestStore(t), regions,
			func(db *DB) { Register[SyncKonto](db, CRUD()) },
			func(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) })
		if os.Getenv("ORMPP_TEST_BACKEND") == "yugabyte" {
			waitIndexes(t, db) // eben angelegte Indizes kennt nicht jede Verbindung sofort
		}
		h := indexHealth(t, db)
		if h.Declared == 0 || len(h.Pending) != 0 || h.Err != "" {
			t.Fatalf("frische Datenbank: %+v", h)
		}
	})
}

func TestIndexAbgleichErsetztAlteForm(t *testing.T) {
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		store := newTestStore(t)
		db := syncDB(t, store, regions)
		kontenEinfuegen(t, db, "a", "b", "c")
		alterNameIndex(t, db)
		db.Close()

		db2 := syncDB(t, store, regions)
		waitIndexes(t, db2)
		if got := catalog(t, db2)["ix_sync_konto_name"].cols; !slices.Equal(got, []string{"tenant_id", "name"}) {
			t.Fatalf("Spalten: %v", got)
		}
		n, err := Query[SyncKonto](db2, WithTenant(context.Background(), SingleTenant)).Count()
		if err != nil || n != 3 {
			t.Fatalf("Zeilen: %d (%v)", n, err)
		}
	})
}

// Ein neues Index-Tag ändert die Schema-Prüfsumme nicht.
func TestIndexAbgleichLegtFehlendeAn(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	syncDB(t, store, nil, func(db *DB) {
		type SyncArtikel struct {
			ID    ID `orm:"pk"`
			Titel string
		}
		Register[SyncArtikel](db, CRUD())
	}).Close()

	db := syncDB(t, store, nil, func(db *DB) {
		type SyncArtikel struct {
			ID    ID     `orm:"pk"`
			Titel string `orm:"index"`
		}
		Register[SyncArtikel](db, CRUD())
	})
	waitIndexes(t, db)
	if got := catalog(t, db)["ix_sync_artikel_titel"].cols; !slices.Equal(got, []string{"tenant_id", "titel"}) {
		t.Fatalf("Spalten: %v", got)
	}
}

func TestIndexAbgleichLaesstFremdeStehen(t *testing.T) {
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		store := newTestStore(t)
		db := syncDB(t, store, regions)
		mustExec(t, db, `CREATE INDEX "mein_index" ON "sync_konto" ("name")`)
		alterNameIndex(t, db)
		db.Close()

		db2 := syncDB(t, store, regions)
		waitIndexes(t, db2)
		if got := catalog(t, db2)["mein_index"]; !slices.Equal(got.cols, []string{"name"}) {
			t.Fatalf("fremder Index: %+v", got)
		}
	})
}

// keinRest: nach einem fortgesetzten Tausch bleibt nichts Halbes zurück.
func keinRest(t *testing.T, db *DB) {
	t.Helper()
	waitIndexes(t, db)
	var rest []string
	bis(t, "keine Reste", func() bool {
		rest = nil
		for name := range catalog(t, db) {
			if strings.HasPrefix(name, "ixn_") || strings.HasPrefix(name, "waise_") {
				rest = append(rest, name)
			}
		}
		return len(rest) == 0
	})
}

func TestIndexAbgleichSetztFort(t *testing.T) {
	brauchtServer(t)
	t.Parallel()
	const name = "ix_sync_konto_name"
	tmp, hash := swapName(name), indexHash(name)
	faelle := map[string]func(*testing.T, *DB){
		"Name fehlt, neuer Index fertig": func(t *testing.T, db *DB) {
			aufEinerVerbindung(t, db, `ALTER INDEX "`+name+`" RENAME TO "`+tmp+`"`)
		},
		"Name passt, Rest liegt noch": func(t *testing.T, db *DB) {
			aufEinerVerbindung(t, db, `CREATE INDEX "`+tmp+`" ON "sync_konto" ("name")`)
		},
		"Hülle ohne Teile, Teil ohne Hülle": func(t *testing.T, db *DB) {
			if len(db.regions) == 0 {
				t.Skip("ohne Partitionen keine Hülle")
			}
			neuAnlegen(t, db, name, `CREATE INDEX "`+tmp+`" ON ONLY "sync_konto" ("tenant_id", "name")`)
			aufEinerVerbindung(t, db, `CREATE INDEX "waise_`+hash+`" ON "sync_konto_geo_na" ("tenant_id", "name")`)
		},
		"ungültiger Rest eines Aufbaus": func(t *testing.T, db *DB) {
			if len(db.regions) > 0 || os.Getenv("ORMPP_TEST_BACKEND") != "postgres" {
				t.Skip("braucht CREATE INDEX CONCURRENTLY auf einer normalen Tabelle")
			}
			kontenEinfuegen(t, db, "doppelt")
			mustExec(t, db, `INSERT INTO "sync_konto" ("id", "name", "code", "tenant_id") VALUES (?, 'doppelt', 'x', ?)`,
				NewID().String(), SingleTenant.String())
			mustExec(t, db, `DROP INDEX "`+name+`"`)
			_, err := db.sql.ExecContext(context.Background(),
				`CREATE UNIQUE INDEX CONCURRENTLY "`+tmp+`" ON "sync_konto" ("name")`)
			if err == nil {
				t.Fatal("Aufbau trotz Dublette erfolgreich")
			}
		},
	}
	for fall, abbrechen := range faelle {
		t.Run(fall, func(t *testing.T) {
			t.Parallel()
			beideFormen(t, func(t *testing.T, regions []RegionDecl) {
				store := newTestStore(t)
				db := syncDB(t, store, regions)
				db.stopIndexSync()
				abbrechen(t, db)
				db.Close()

				db2 := syncDB(t, store, regions)
				keinRest(t, db2)
				if got := catalog(t, db2)[name]; !got.fits(modelIndexes(db2.reg.ordered[0], false)[1]) {
					t.Fatalf("%s: %+v", name, got)
				}
			})
		})
	}
}

// Während des Tauschs trägt immer ein eindeutiger Index: keine Dublette kommt durch.
func TestIndexAbgleichHaeltEindeutigkeit(t *testing.T) {
	brauchtServer(t)
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		store := newTestStore(t)
		db := syncDB(t, store, regions)
		kontenEinfuegen(t, db, "einmalig")
		old := `CREATE UNIQUE INDEX "ux_sync_konto_code" ON "sync_konto" ("code")`
		if len(regions) > 0 {
			old = `CREATE UNIQUE INDEX "ux_sync_konto_code" ON "sync_konto" ("code", "geo")`
		}
		neuAnlegen(t, db, "ux_sync_konto_code", old)

		stop := make(chan struct{})
		var versuche, angenommen atomic.Int32
		var wg sync.WaitGroup
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, err := db.q().ExecContext(context.Background(),
					`INSERT INTO "sync_konto" ("id", "name", "code", "tenant_id", "geo") VALUES (?, 'x', 'einmalig', ?, 'eu-central')`,
					NewID().String(), SingleTenant.String())
				if err == nil {
					angenommen.Add(1)
				}
				versuche.Add(1)
			}
		})
		db2 := syncDB(t, store, regions)
		waitIndexes(t, db2)
		close(stop)
		wg.Wait()
		if angenommen.Load() != 0 || versuche.Load() == 0 {
			t.Fatalf("%d von %d Dubletten angenommen", angenommen.Load(), versuche.Load())
		}
		if got := catalog(t, db2)["ux_sync_konto_code"].cols; got[0] != "tenant_id" {
			t.Fatalf("Spalten: %v", got)
		}
	})
}

func TestIndexAbgleichZweiInstanzen(t *testing.T) {
	brauchtServer(t)
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		store := newTestStore(t)
		db := syncDB(t, store, regions)
		kontenEinfuegen(t, db, "a", "b")
		alterNameIndex(t, db)
		db.Close()

		dbs := []*DB{syncOpen(t, store, regions), syncOpen(t, store, regions)}
		var wg sync.WaitGroup
		for _, d := range dbs {
			wg.Go(func() {
				if err := d.Migrate(context.Background()); err != nil {
					t.Errorf("Migrate: %v", err)
				}
			})
		}
		wg.Wait()
		for _, d := range dbs {
			waitIndexes(t, d)
			if h := indexHealth(t, d); h.Err != "" {
				t.Errorf("Err: %s", h.Err)
			}
		}
		keinRest(t, dbs[0])
	})
}

// Eine offene Schreibtransaktion lässt den Aufbau warten: Close muss ihn
// abbrechen, die Lease freigeben, und der nächste Lauf räumt den Rest weg.
func TestIndexAbgleichClose(t *testing.T) {
	brauchtServer(t)
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		bg := context.Background()
		store := newTestStore(t)
		db := syncDB(t, store, regions)
		alterNameIndex(t, db)
		tx, err := db.sql.BeginTx(bg, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(bg,
			`INSERT INTO "sync_konto" ("id", "name", "code", "tenant_id", "geo") VALUES ($1, 'x', 'x', $2, 'eu-central')`,
			NewID().String(), SingleTenant.String()); err != nil {
			t.Fatal(err)
		}

		db2 := syncDB(t, store, regions)
		time.Sleep(time.Second)
		start := time.Now()
		if err := db2.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if d := time.Since(start); d > 10*time.Second {
			t.Fatalf("Close nach %v", d)
		}
		var leases int
		if err := db.q().QueryRowContext(bg, `SELECT COUNT(*) FROM ormpp_leases WHERE name = ?`, indexLease).Scan(&leases); err != nil || leases != 0 {
			t.Fatalf("Lease nach Close: %d (%v)", leases, err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		db.Close()

		keinRest(t, syncDB(t, store, regions))
	})
}

// Nach dem Tausch trägt das Ereignisprotokoll parallele Appends zweier Instanzen.
func TestIndexAbgleichAppend(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	events := func(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) }
	ctx := WithGeo(WithTenant(bg, SingleTenant), "eu-central")

	db := syncDB(t, store, syncRegionen, events)
	if _, err := New[Ticket](db).Append(ctx, TicketOpened{Title: "vorher"}); err != nil {
		t.Fatal(err)
	}
	neuAnlegen(t, db, "ux_ticket_events_geo_seq",
		`CREATE UNIQUE INDEX "ux_ticket_events_geo_seq" ON "ticket_events" ("seq", "geo")`)
	db.Close()

	dbs := []*DB{syncDB(t, store, syncRegionen, events), syncDB(t, store, syncRegionen, events)}
	for _, d := range dbs {
		waitIndexes(t, d)
	}
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			if _, err := New[Ticket](dbs[i%2]).Append(ctx, TicketOpened{Title: "parallel"}); err != nil {
				t.Errorf("Append: %v", err)
			}
		})
	}
	wg.Wait()
	var n, top int
	if err := dbs[0].q().QueryRowContext(bg,
		`SELECT COUNT(DISTINCT seq), MAX(seq) FROM ticket_events WHERE geo = 'eu-central'`).Scan(&n, &top); err != nil {
		t.Fatal(err)
	}
	if n != 51 || top != 51 {
		t.Fatalf("Sequenz: %d Werte bis %d, erwartet 1..51", n, top)
	}
}

// Eine ältere Ausgabe wiederholt keine abgebrochenen Abfragen: solange eine
// lebt, bleibt der Tausch aus.
func TestIndexAbgleichWartetAufAeltereInstanz(t *testing.T) {
	brauchtServer(t)
	t.Parallel()
	store := newTestStore(t)
	db := syncDB(t, store, nil)
	alterNameIndex(t, db)
	alt := NewID().String()
	now := nowUTC().Format(timeFormat)
	mustExec(t, db, `INSERT INTO ormpp_instances
		(instance_id, hostname, geo, migration_role, app_version, schema_version, started_at, last_heartbeat, format)
		VALUES (?, 'alt', '', 0, '', 1, ?, ?, ?)`, alt, now, now, formatRepeatsRead-1)
	db.Close()

	db2 := syncDB(t, store, nil)
	time.Sleep(time.Second)
	if h := indexHealth(t, db2); !slices.Equal(h.Pending, []string{"ix_sync_konto_name"}) || h.Err != "" {
		t.Fatalf("Health: %+v", h)
	}
	mustExec(t, db2, `DELETE FROM ormpp_instances WHERE instance_id = ?`, alt)
	waitIndexes(t, db2)
}

// Migriert gerade eine neuere Ausgabe, gehören die Indizes ihr.
func TestIndexAbgleichWartetBeiNeuererVersion(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := syncDB(t, store, nil)
	alterNameIndex(t, db)
	mustExec(t, db, `UPDATE ormpp_schema_state SET target_version = 2 WHERE id = 1`)
	db.Close()

	db2 := syncDB(t, store, nil)
	time.Sleep(time.Second)
	if h := indexHealth(t, db2); !slices.Equal(h.Pending, []string{"ix_sync_konto_name"}) || h.Err != "" {
		t.Fatalf("Health: %+v", h)
	}
}

// "user_role"."name" und "user"."role_name" ergeben denselben Indexnamen.
type SyncPaar struct {
	ID        ID     `orm:"pk"`
	RolleName string `orm:"unique"`
}

type SyncPaarRolle struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"unique"`
}

func registerPaar(db *DB) {
	Register[SyncPaar](db, CRUD())
	Register[SyncPaarRolle](db, CRUD())
}

func pruefePaar(t *testing.T, db *DB, regions []RegionDecl) {
	t.Helper()
	waitIndexes(t, db)
	if h := indexHealth(t, db); h.Err != "" {
		t.Fatalf("Abgleich: %s", h.Err)
	}
	ctx := WithTenant(context.Background(), SingleTenant)
	if len(regions) > 0 {
		ctx = WithGeo(ctx, "eu-central")
	}
	name := NewID().String()
	for i, want := range []error{nil, ErrUniqueConflict} {
		if err := Repo[SyncPaar](db).Insert(ctx, &SyncPaar{RolleName: name}); !errors.Is(err, want) {
			t.Errorf("SyncPaar, Zeile %d: %v", i+1, err)
		}
		if err := Repo[SyncPaarRolle](db).Insert(ctx, &SyncPaarRolle{Name: name}); !errors.Is(err, want) {
			t.Errorf("SyncPaarRolle, Zeile %d: %v", i+1, err)
		}
	}
	unique := map[string]int{}
	for _, st := range catalog(t, db) {
		if st.unique && strings.HasPrefix(st.table, "sync_paar") && !strings.Contains(st.table, "_geo_") && len(st.cols) > 1 && st.cols[0] == "tenant_id" {
			unique[st.table]++
		}
	}
	if unique["sync_paar"] == 0 || unique["sync_paar_rolle"] == 0 {
		t.Errorf("eindeutige Indizes: %v", unique)
	}
}

func TestIndexNameZweierTabellen(t *testing.T) {
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		store := newTestStore(t)
		for range 2 { // auch der zweite Start lässt beide stehen
			db := syncDB(t, store, regions, registerPaar)
			pruefePaar(t, db, regions)
			db.Close()
		}
	})
}

// Eine Tabelle trägt den Namen schon, den das Model der anderen zuerst bekäme.
func TestIndexNameSchonVergeben(t *testing.T) {
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		const name = "ux_sync_paar_rolle_name"
		store := newTestStore(t)
		db := syncDB(t, store, regions, registerPaar)
		waitIndexes(t, db)
		cols := `"tenant_id", "name"`
		if len(regions) > 0 {
			cols += `, "geo"`
		}
		neuAnlegen(t, db, name, `CREATE UNIQUE INDEX "`+name+`" ON "sync_paar_rolle" (`+cols+`)`)
		db.Close()

		db2 := syncDB(t, store, regions, registerPaar)
		pruefePaar(t, db2, regions)
		if got := catalog(t, db2)[name].table; got != "sync_paar_rolle" {
			t.Errorf("%s gehört jetzt %q", name, got)
		}
	})
}

// PostgreSQL kürzt lange Tabellen- und Spaltennamen; der Abgleich darf daran
// nicht endlos neu bauen.
func TestIndexAbgleichLangeNamen(t *testing.T) {
	t.Parallel()
	type SyncTabelleMitEinemNamenDerLaengerIstAlsPostgresqlIhnImKatalogAblegt struct {
		ID                                                                 ID     `orm:"pk"`
		SpalteMitEinemNamenDerLaengerIstAlsPostgresqlIhnImKatalogAblegtXyz string `orm:"index"`
	}
	db := syncDB(t, newTestStore(t), nil, func(db *DB) {
		Register[SyncTabelleMitEinemNamenDerLaengerIstAlsPostgresqlIhnImKatalogAblegt](db, CRUD())
	})
	waitIndexes(t, db)
	if h := indexHealth(t, db); h.Err != "" {
		t.Fatalf("Abgleich: %s", h.Err)
	}
}
