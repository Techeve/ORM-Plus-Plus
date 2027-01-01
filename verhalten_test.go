package orm

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

type Termin struct {
	ID      ID         `orm:"pk"`
	Name    string     `orm:"required"`
	Beginn  time.Time  //
	Ende    *time.Time //
	Notiz   *string    //
	Geheim  string     `json:"-"`
	Version int        `orm:"version"`
}

func terminDB(t *testing.T, store func() Driver) *DB {
	t.Helper()
	db, err := Open(store())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Termin](db, CRUD())
	Register[Ticket](db, EventSourced(), ticketEvents())
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return db
}

func namen(t *testing.T, q QueryBuilder[Termin]) string {
	t.Helper()
	list, err := q.All()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, x := range list {
		out = append(out, x.Name)
	}
	return fmt.Sprint(out)
}

func TestArchivierterTenantNurLesbar(t *testing.T) {
	t.Parallel()
	db := terminDB(t, newTestStore(t))
	bg := context.Background()
	mandant, err := db.Tenants().Create(bg, TenantInfo{Name: "A"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithTenant(bg, mandant.ID)
	repo := Repo[Termin](db)
	x := &Termin{Name: "x"}
	if err := repo.Insert(ctx, x); err != nil {
		t.Fatal(err)
	}
	if err := db.Tenants().Archive(bg, mandant.ID); err != nil {
		t.Fatal(err)
	}
	wantErr(t, "Update", repo.Update(ctx, x), ErrUnknownTenant)
	wantErr(t, "Upsert", repo.Upsert(ctx, x), ErrUnknownTenant)
	wantErr(t, "Delete", repo.Delete(ctx, x.ID), ErrUnknownTenant)
	wantErr(t, "SetGeo", repo.SetGeo(ctx, x.ID, "local"), ErrUnknownTenant)
	_, err = repo.Query(ctx).UpdateSet(Set("Name", "y"))
	wantErr(t, "UpdateSet", err, ErrUnknownTenant)
	_, err = repo.Query(ctx).Delete()
	wantErr(t, "Query.Delete", err, ErrUnknownTenant)
	if got, err := repo.Get(ctx, x.ID); err != nil || got.Name != "x" {
		t.Errorf("Lesen: %+v, %v", got, err)
	}
	if err := db.Tenants().Purge(bg, mandant.ID); err != nil {
		t.Errorf("Purge: %v", err)
	}
}

// Events von vor dem Archivieren arbeitet ein Reaktor noch ab, sonst stünde
// er für alle Tenants still.
func TestReaktorNachArchivierung(t *testing.T) {
	t.Parallel()
	db := terminDB(t, newTestStore(t))
	bg := context.Background()
	a, err := db.Tenants().Create(bg, TenantInfo{Name: "A"})
	if err != nil {
		t.Fatal(err)
	}
	ctxA, ctxB := WithTenant(bg, a.ID), WithTenant(bg, SingleTenant)
	repo := Repo[Termin](db)
	x := &Termin{Name: "offen"}
	if err := repo.Insert(ctxA, x); err != nil {
		t.Fatal(err)
	}
	OnEvent[Ticket](db, "*", func(ctx context.Context, ce CloudEvent, tx Tx) error {
		ctx = WithTenant(ctx, ce.Tenant)
		if _, err := Repo[Termin](tx).Query(ctx).UpdateSet(Set("Name", "erledigt")); err != nil {
			return err
		}
		return Repo[Termin](tx).Insert(ctx, &Termin{Name: "neu"})
	})
	for _, ctx := range []context.Context{ctxA, ctxB} {
		if _, err := New[Ticket](db).Append(ctx, TicketOpened{Title: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Tenants().Archive(bg, a.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.newRegionWorker("").processReactor(bg, db.reactors[0]); err != nil {
		t.Fatalf("Reaktor: %v", err)
	}
	if got, err := repo.Get(ctxA, x.ID); err != nil || got.Name != "erledigt" {
		t.Errorf("Event des archivierten Tenants: %+v, %v", got, err)
	}
	if n, err := repo.Query(ctxB).Count(); n != 1 || err != nil {
		t.Errorf("Event des aktiven Tenants: %d, %v", n, err)
	}
}

func TestBedingungenAufAllenBackendsGleich(t *testing.T) {
	t.Parallel()
	db := terminDB(t, newTestStore(t))
	ctx := WithTenant(context.Background(), SingleTenant)
	text := func(s string) *string { return &s }
	for _, x := range []*Termin{
		{Name: "Ärger", Notiz: text("b")},
		{Name: "100% sicher", Notiz: text("a")},
		{Name: "100 Mal"},
	} {
		if err := Repo[Termin](db).Insert(ctx, x); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		cond Cond
		want string
	}{
		{Like("Name", "%ärger%"), "[Ärger]"},
		{Like("Name", "%MAL"), "[100 Mal]"},
		{Like("Name", `100\% %`), "[100% sicher]"},
		{Eq("Notiz", nil), "[100 Mal]"},
		{Eq("Notiz", (*string)(nil)), "[100 Mal]"},
		{Ne("Notiz", nil), "[100% sicher Ärger]"},
		{In("Notiz", "a", nil), "[100 Mal 100% sicher]"},
		{In("Notiz", nil), "[100 Mal]"},
		{Not(In("Notiz", "a", nil)), "[Ärger]"},
	} {
		list, err := Repo[Termin](db).Query(ctx).Where(c.cond).All()
		if err != nil {
			t.Errorf("%+v: %v", c.cond, err)
			continue
		}
		var got []string
		for _, x := range list {
			got = append(got, x.Name)
		}
		slices.Sort(got)
		if fmt.Sprint(got) != c.want {
			t.Errorf("%+v: %v, erwartet %s", c.cond, got, c.want)
		}
	}
	q := Repo[Termin](db).Query(ctx)
	if got := namen(t, q.OrderBy("Notiz", Asc)); got != "[100% sicher Ärger 100 Mal]" {
		t.Errorf("aufsteigend: %s", got)
	}
	q = Repo[Termin](db).Query(ctx)
	if got := namen(t, q.OrderBy("Notiz", Desc)); got != "[100 Mal Ärger 100% sicher]" {
		t.Errorf("absteigend: %s", got)
	}
}

func TestExportVerborgeneFelder(t *testing.T) {
	t.Parallel()
	db := terminDB(t, newTestStore(t))
	bg := context.Background()
	mandant, err := db.Tenants().Create(bg, TenantInfo{Name: "A"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithTenant(bg, mandant.ID)
	x := &Termin{Name: "x", Geheim: "bleibt"}
	if err := Repo[Termin](db).Insert(ctx, x); err != nil {
		t.Fatal(err)
	}
	var strom bytes.Buffer
	if err := db.Tenants().Export(bg, mandant.ID, &strom); err != nil {
		t.Fatal(err)
	}
	if err := db.Tenants().Archive(bg, mandant.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.Tenants().Import(bg, mandant.ID, &strom); err != nil {
		t.Fatal(err)
	}
	if got, err := Repo[Termin](db).Get(ctx, x.ID); err != nil || got.Geheim != "bleibt" {
		t.Errorf("nach dem Import: %+v, %v", got, err)
	}
}

// TestZeitFesterBreite: Zeiten derselben Sekunde sortieren richtig, auch wenn
// ein älterer Bibliotheksstand sie geschrieben hat.
func TestZeitFesterBreite(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := terminDB(t, store)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	voll := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	zeiten := []time.Time{voll, voll.Add(5 * time.Nanosecond), voll.Add(500 * time.Millisecond), voll.Add(time.Second)}
	altSchreiben := func(db *DB) {
		t.Helper()
		for i, z := range zeiten {
			if _, err := db.q().ExecContext(bg, `UPDATE "termin" SET beginn = ? WHERE name = ?`,
				z.Format(time.RFC3339Nano), fmt.Sprint(i)); err != nil {
				t.Fatal(err)
			}
		}
	}
	pruefen := func(db *DB) {
		t.Helper()
		if got := namen(t, Repo[Termin](db).Query(ctx).OrderBy("Beginn", Asc)); got != "[0 1 2 3]" {
			t.Errorf("Reihenfolge: %s", got)
		}
		if got := namen(t, Repo[Termin](db).Query(ctx).Where(And(Gt("Beginn", voll), Lt("Beginn", zeiten[3]))).OrderBy("Name", Asc)); got != "[1 2]" {
			t.Errorf("Bereich: %s", got)
		}
		x, err := Repo[Termin](db).Query(ctx).Where(Eq("Beginn", zeiten[2])).First()
		if err != nil || !x.Beginn.Equal(zeiten[2]) || x.Version != 0 || x.Ende != nil {
			t.Errorf("Eq: %+v, %v", x, err)
		}
	}
	for i, z := range zeiten {
		if err := Repo[Termin](db).Insert(ctx, &Termin{Name: fmt.Sprint(i), Beginn: z}); err != nil {
			t.Fatal(err)
		}
	}
	pruefen(db)

	// Bestand von vor der Umstellung, in Stapeln kleiner als die Tabelle.
	altSchreiben(db)
	if _, err := db.q().ExecContext(bg, `DELETE FROM ormpp_migration_progress`); err != nil {
		t.Fatal(err)
	}
	if err := db.reformat(bg, db.timeReformat(), 3); err != nil {
		t.Fatal(err)
	}
	pruefen(db)

	// Rollendes Upgrade: eine alte Instanz schreibt danach noch und trägt
	// sich beim Beenden aus. Der nächste Start holt es nach.
	altSchreiben(db)
	pruefen(terminDB(t, store))

	// Bleibt es ruhig, ist es nach einem Tag erledigt …
	if _, err := db.q().ExecContext(bg, `UPDATE ormpp_migration_progress SET last_key = ? WHERE version = 0`,
		nowUTC().Add(-2*reformatSettle).Format(timeFormat)); err != nil {
		t.Fatal(err)
	}
	if err := db.reformat(bg, db.timeReformat(), 3); err != nil {
		t.Fatal(err)
	}
	if due, _, err := db.reformatDue(bg, db.timeReformat()); len(due) > 0 || err != nil {
		t.Errorf("Umstellung erneut fällig: %d Modelle, %v", len(due), err)
	}
	// … bis wieder eine alte Instanz im Register steht.
	altSchreiben(db)
	if _, err := db.q().ExecContext(bg, `INSERT INTO ormpp_instances
		(instance_id, hostname, geo, migration_role, app_version, schema_version, started_at, last_heartbeat)
		VALUES ('alt', '', 'local', 0, '', 1, ?, ?)`,
		nowUTC().Format(time.RFC3339Nano), nowUTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	pruefen(terminDB(t, store))
}
