package orm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

// umzugMitBestand legt je eine Notiz und ein Ticket in eu-central an.
func umzugMitBestand(t *testing.T) (*DB, ID) {
	t.Helper()
	db, _ := geoTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))
	tenant := neuerTenant(t, db, "Zieht")
	schreibeAltBestand(t, db, tenant)
	return db, tenant
}

func schreibeAltBestand(t *testing.T, db *DB, tenant ID) {
	t.Helper()
	ctx := inRegion(tenant, "eu-central")
	if err := Repo[Note](db).Insert(ctx, &Note{Text: "alt"}); err != nil {
		t.Fatal(err)
	}
	ticketMitNotiz(t, db, ctx)
}

// erwarteAllesIn prüft, dass keine Zeile des Mandanten außerhalb der Region liegt.
func erwarteAllesIn(t *testing.T, db *DB, tenant ID, geo string) {
	t.Helper()
	for _, table := range []string{"note", "ticket", "ticket_events", "ticket_events_archive", "ticket_snapshots"} {
		var n int
		if err := db.q().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM `+table+
			` WHERE tenant_id = ? AND geo <> ?`, tenant.String(), geo).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Errorf("%s: %d Zeilen außerhalb von %s", table, n, geo)
		}
	}
}

func TestUmzugHoltNachzueglerNach(t *testing.T) {
	t.Parallel()
	db, tenant := umzugMitBestand(t)
	geschrieben := false
	db.afterModelMove = func(model string) {
		if model == "Note" && !geschrieben {
			geschrieben = true
			schreibeAltBestand(t, db, tenant) // beide Models sind hier schon durch
		}
	}
	if err := db.MoveTenant(context.Background(), tenant, "na"); err != nil {
		t.Fatalf("MoveTenant: %v", err)
	}
	if !geschrieben {
		t.Fatal("Vorlauf: während des Umzugs wurde nichts geschrieben")
	}
	erwarteAllesIn(t, db, tenant, "na")
}

func TestUmzugMeldetAnhaltendesSchreiben(t *testing.T) {
	t.Parallel()
	db, tenant := umzugMitBestand(t)
	db.afterModelMove = func(model string) {
		if model == "Note" {
			schreibeAltBestand(t, db, tenant)
		}
	}
	err := db.MoveTenant(context.Background(), tenant, "na")
	if !errors.Is(err, ErrRegionHasData) || !strings.Contains(err.Error(), "note") {
		t.Fatalf("MoveTenant: %v, erwartet ErrRegionHasData mit Tabellennamen", err)
	}
}

// Import, Purge und Umzug desselben Mandanten schließen sich aus.
func TestUmzugBelegtDenMandanten(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, tenant := umzugMitBestand(t)
	_, frei, err := db.tenants.claimTenant(bg, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MoveTenant(bg, tenant, "na"); !errors.Is(err, ErrTenantBusy) {
		t.Errorf("MoveTenant neben Import oder Purge: %v, erwartet ErrTenantBusy", err)
	}
	frei()
	belegt := error(nil)
	db.afterModelMove = func(string) { belegt = db.tenants.Purge(bg, tenant) }
	if err := db.MoveTenant(bg, tenant, "na"); err != nil {
		t.Fatalf("MoveTenant: %v", err)
	}
	if !errors.Is(belegt, ErrTenantBusy) {
		t.Errorf("Purge während des Umzugs: %v, erwartet ErrTenantBusy", belegt)
	}
}

// Alt-Tabellen eines offenen ReplaceModel ziehen nicht mit um, der Nachlauf
// holte die Zeilen in die alte Region zurück.
func TestUmzugWartetAufDasEndeVonReplaceModel(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	alt := oeffne(t, store, 1, func(db *DB) { Register[Customer](db, CRUD()) })
	tenant := neuerTenant(t, alt, "Zieht")
	ctx := inRegion(tenant, "eu-central")
	kunde := &Customer{Name: "Alba"}
	if err := Repo[Customer](alt).Insert(ctx, kunde); err != nil {
		t.Fatal(err)
	}
	neu := oeffne(t, store, 2, func(db *DB) {
		Register[Account](db, CRUD())
		MigrationTo(db, 2, ReplaceModel[CustomerV1, Account](func(_ context.Context, old CustomerV1) (Account, error) {
			return Account{Name: old.Name}, nil
		}))
	})

	for name, db := range map[string]*DB{"alt": alt, "neu": neu} {
		if err := db.MoveTenant(bg, tenant, "na"); !errors.Is(err, ErrMigrationPending) {
			t.Errorf("MoveTenant (%s): %v, erwartet ErrMigrationPending", name, err)
		}
	}
	konten := Repo[Account](neu)
	if err := konten.SetGeo(ctx, kunde.ID, "na"); !errors.Is(err, ErrMigrationPending) {
		t.Errorf("SetGeo: %v, erwartet ErrMigrationPending", err)
	}
	err := neu.Tx(bg, func(tx Tx) error { return Repo[Account](tx).SetGeo(ctx, kunde.ID, "eu-central") })
	if err != nil {
		t.Errorf("SetGeo ohne Umzug: %v", err)
	}

	alt.Close()
	if err := neu.FinalizeMigration(bg, 2); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if err := neu.MoveTenant(bg, tenant, "na"); err != nil {
		t.Errorf("MoveTenant nach Finalize: %v", err)
	}
}

// oeffne startet eine App-Generation mit zwei Regionen.
func oeffne(t *testing.T, store func() Driver, version int, declare func(*DB)) *DB {
	t.Helper()
	db, err := Open(store())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	declare(db)
	SchemaVersion(db, version)
	Topology(db, Region("eu-central"), Region("na"))
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate v%d: %v", version, err)
	}
	return db
}

// regionenVon nennt die Regionen, in denen Log, Archiv und Snapshots ein Aggregat führen.
func regionenVon(t *testing.T, db *DB, id ID) []string {
	t.Helper()
	geos, err := queryStrings(context.Background(), db.q(), `SELECT geo FROM ticket_events WHERE aggregate_id = ?
		UNION SELECT geo FROM ticket_events_archive WHERE aggregate_id = ?
		UNION SELECT geo FROM ticket_snapshots WHERE aggregate_id = ?`, []any{id.String(), id.String(), id.String()})
	if err != nil {
		t.Fatal(err)
	}
	return geos
}

// ticketMitEreignissen legt ein Ticket an und hängt in Stücken Notizen an.
func ticketMitEreignissen(t *testing.T, db *DB, ctx context.Context, tk *Ticket, anzahl int) {
	t.Helper()
	notizen := make([]any, anzahl)
	for i := range notizen {
		notizen[i] = NoteAdded{Note: "n"}
	}
	if _, err := tk.Append(ctx, notizen...); err != nil {
		t.Fatal(err)
	}
}

// Ein Stapel nimmt ganze Aggregate mit Archiv und Snapshots: Sonst stünde im
// Ziel ein Anfang ohne Ende, und Load lieferte dort still einen alten Stand.
func TestUmzugVerlegtGanzeAggregate(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := umzugsDB(t)
	db.moveBatch = 50
	m := db.reg.byName["Ticket"]
	tenant := neuerTenant(t, db, "Zieht")
	alt := inRegion(tenant, "eu-central")

	klein := ticketMitNotiz(t, db, alt)
	for range 2 { // zwei Snapshots, danach wandert der Anfang ins Archiv
		if err := db.maybeSnapshot(bg, m, "eu-central"); err != nil {
			t.Fatal(err)
		}
		ticketMitEreignissen(t, db, alt, klein, 2)
	}
	projiziere(t, db, "Ticket")
	if err := errors.Join(db.maybeSnapshot(bg, m, "eu-central"), db.maybeArchive(bg, m, "eu-central")); err != nil {
		t.Fatal(err)
	}
	if len(zeilen(t, db, "ticket_events_archive", "aggregate_id", klein.ID())) == 0 {
		t.Fatal("Vorlauf: nichts archiviert")
	}
	// Verschränkt, damit ein Stapel nach Sequenz jedes Aggregat zerschnitte.
	tickets := []*Ticket{klein, New[Ticket](db), New[Ticket](db), New[Ticket](db)}
	for _, menge := range []int{15, 15} {
		for _, tk := range tickets[1:] {
			ticketMitEreignissen(t, db, alt, tk, menge)
		}
	}
	ticketMitEreignissen(t, db, alt, tickets[3], 40) // größer als ein Stapel

	f := geoFilter{cond: `"tenant_id" = ?`, args: []any{tenant.String()}}
	ids, err := movingAggregates(bg, db.q(), esEventsTable(m), f, "na")
	if err != nil {
		t.Fatal(err)
	}
	for stapel := 1; len(ids) > 0; stapel++ {
		var n int
		err := db.Tx(bg, func(tx Tx) (err error) {
			n, err = db.moveEventBatch(bg, tx, m, f, "na", ids)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		ids = ids[n:]
		for i, tk := range tickets {
			erwarteGanz(t, db, tenant, tk, stapel, i)
		}
	}
	for i, tk := range tickets {
		if geos := regionenVon(t, db, tk.ID()); !slices.Equal(geos, []string{"na"}) {
			t.Errorf("Ticket %d in %v, erwartet na", i, geos)
		}
	}
}

// erwarteGanz: Das Aggregat liegt in einer Region, und jede Heimat liest
// entweder den ganzen Stand oder nichts.
func erwarteGanz(t *testing.T, db *DB, tenant ID, tk *Ticket, stapel, nr int) {
	t.Helper()
	if geos := regionenVon(t, db, tk.ID()); len(geos) != 1 {
		t.Errorf("Stapel %d: Ticket %d verteilt auf %v", stapel, nr, geos)
	}
	for _, geo := range []string{"eu-central", "na"} {
		got, err := Load[Ticket](inRegion(tenant, geo), db, tk.ID())
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if got.Version() != tk.Version() {
			t.Errorf("Stapel %d: Ticket %d aus %s in Version %d statt %d", stapel, nr, geo, got.Version(), tk.Version())
		}
	}
}

// Ein Snapshot allein gilt nicht: Liegen die Ereignisse in einer anderen Region,
// liest Load den ganzen Stand von dort.
func TestLoadErkenntZurueckgebliebenenSnapshot(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := umzugsDB(t)
	m := db.reg.byName["Ticket"]
	tenant := neuerTenant(t, db, "Zieht")
	alt := inRegion(tenant, "eu-central")
	tk := ticketMitNotiz(t, db, alt)
	if err := db.maybeSnapshot(bg, m, "eu-central"); err != nil {
		t.Fatal(err)
	}
	ticketMitEreignissen(t, db, alt, tk, 1)
	// So liest ein Load, zwischen dessen Abfragen ein Umzug festschreibt.
	if _, err := db.q().ExecContext(bg, `UPDATE ticket_events SET geo = 'na' WHERE aggregate_id = ?`,
		tk.ID().String()); err != nil {
		t.Fatal(err)
	}

	got, err := Load[Ticket](alt, db, tk.ID())
	if err != nil {
		t.Fatal(err)
	}
	if got.Version() != tk.Version() {
		t.Errorf("Version %d, erwartet %d", got.Version(), tk.Version())
	}
}
