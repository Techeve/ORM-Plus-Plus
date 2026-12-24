package orm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type Posten struct {
	ID        ID        `orm:"pk"`
	Nummer    string    `orm:"unique"`
	Rang      int       `orm:"default=3"`
	Art       string    `orm:"enum=a|b,default=a"`
	Notiz     *string   //
	Meta      *Adresse  `orm:"json"`
	Eltern    *ID       `orm:"ref=Posten"`
	Faellig   time.Time //
	Geaendert time.Time `orm:"autoupdate"`
	Version   int64     `orm:"version"`
}

type Adresse struct{ Ort string }

// postenDB öffnet eine gemeinsame Datenbank; jeder Aufruf der gelieferten
// Funktion legt einen eigenen Tenant an, damit sich Unterfälle nicht stören.
func postenDB(t *testing.T) (*DB, func(t *testing.T) context.Context) {
	t.Helper()
	db, err := Open(newTestStore(t)())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Posten](db, CRUD())
	Register[Ticket](db, EventSourced(), ticketEvents())
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return db, func(t *testing.T) context.Context {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		t.Cleanup(cancel)
		info, err := db.Tenants().Create(ctx, TenantInfo{Name: t.Name()})
		if err != nil {
			t.Fatal(err)
		}
		return WithTenant(ctx, info.ID)
	}
}

func insertPosten(t *testing.T, h Handle, ctx context.Context, nummern ...string) []*Posten {
	t.Helper()
	var out []*Posten
	for _, n := range nummern {
		p := &Posten{Nummer: n}
		if err := Repo[Posten](h).Insert(ctx, p); err != nil {
			t.Fatalf("Insert %s: %v", n, err)
		}
		out = append(out, p)
	}
	return out
}

func getPosten(t *testing.T, db *DB, ctx context.Context, id ID) *Posten {
	t.Helper()
	p, err := Repo[Posten](db).Get(ctx, id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	return p
}

func wantErr(t *testing.T, was string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Errorf("%s: %v, erwartet %v", was, err, want)
	}
}

func TestRepoTenantGrenze(t *testing.T) {
	t.Parallel()
	db, tenant := postenDB(t)
	a, b := tenant(t), tenant(t)
	repo := Repo[Posten](db)
	p := insertPosten(t, db, a, "1")[0]

	wantErr(t, "Upsert mit fremder ID", repo.Upsert(b, &Posten{ID: p.ID, Nummer: "fremd"}), ErrUniqueConflict)
	fremd := *p
	fremd.Nummer = "fremd"
	wantErr(t, "Update aus fremdem Tenant", repo.Update(b, &fremd), ErrNotFound)
	wantErr(t, "Delete aus fremdem Tenant", repo.Delete(b, p.ID), ErrNotFound)
	if n, err := repo.Query(b).UpdateSet(Set("Nummer", "fremd")); n != 0 || err != nil {
		t.Errorf("UpdateSet aus fremdem Tenant: %d, %v", n, err)
	}
	if n, err := repo.Query(b).Delete(); n != 0 || err != nil {
		t.Errorf("Query.Delete aus fremdem Tenant: %d, %v", n, err)
	}
	if got := getPosten(t, db, a, p.ID); got.Nummer != "1" || got.Version != p.Version {
		t.Errorf("Zeile verändert: %+v", got)
	}

	// Eindeutigkeit gilt je Tenant, der Fehler ist auf allen Backends derselbe.
	insertPosten(t, db, b, "1")
	wantErr(t, "doppelte Nummer", repo.Insert(a, &Posten{Nummer: "1"}), ErrUniqueConflict)
}

func TestRepoVersion(t *testing.T) {
	t.Parallel()
	db, tenant := postenDB(t)
	repo := Repo[Posten](db)

	t.Run("UpdateSet zählt hoch", func(t *testing.T) {
		ctx := tenant(t)
		p := insertPosten(t, db, ctx, "1")[0]
		vorher := p.Geaendert
		if _, err := repo.Query(ctx).UpdateSet(Set("Rang", 9)); err != nil {
			t.Fatal(err)
		}
		wantErr(t, "Update mit altem Stand", repo.Update(ctx, p), ErrVersionConflict)
		got := getPosten(t, db, ctx, p.ID)
		if got.Rang != 9 || !got.Geaendert.After(vorher) {
			t.Errorf("Rang %d, Geaendert %v (vorher %v)", got.Rang, got.Geaendert, vorher)
		}
	})
	t.Run("Upsert läuft nie rückwärts", func(t *testing.T) {
		ctx := tenant(t)
		p := insertPosten(t, db, ctx, "1")[0]
		alt := *p
		for range 2 {
			if err := repo.Update(ctx, p); err != nil {
				t.Fatal(err)
			}
		}
		if err := repo.Upsert(ctx, &alt); err != nil {
			t.Fatal(err)
		}
		if got := getPosten(t, db, ctx, p.ID); got.Version != p.Version+1 || alt.Version != got.Version {
			t.Errorf("Version DB %d, Objekt %d, erwartet %d", got.Version, alt.Version, p.Version+1)
		}
	})
	t.Run("nach Fehler und Rollback unverändert", func(t *testing.T) {
		ctx := tenant(t)
		p := insertPosten(t, db, ctx, "1")[0]
		p.Art = "unbekannt"
		wantErr(t, "falscher enum-Wert", repo.Update(ctx, p), ErrInvalidValue)
		p.Art = "b"
		abbruch := errors.New("abbruch")
		wantErr(t, "Tx", db.Tx(ctx, func(tx Tx) error {
			if err := Repo[Posten](tx).Update(ctx, p); err != nil {
				return err
			}
			return abbruch
		}), abbruch)
		if err := repo.Update(ctx, p); err != nil {
			t.Errorf("erneuter Versuch: %v", err)
		}
	})
	t.Run("gleichzeitige Updates", func(t *testing.T) {
		ctx := tenant(t)
		p := insertPosten(t, db, ctx, "1")[0]
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range cap(errs) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				kopie := *p
				errs <- repo.Update(ctx, &kopie)
			}()
		}
		wg.Wait()
		close(errs)
		gewonnen := 0
		for err := range errs {
			if err == nil {
				gewonnen++
			} else if !errors.Is(err, ErrVersionConflict) {
				t.Errorf("unerwarteter Fehler: %v", err)
			}
		}
		if gewonnen != 1 {
			t.Errorf("%d Updates mit derselben Version gewonnen", gewonnen)
		}
	})
}

func TestRepoTransaktion(t *testing.T) {
	t.Parallel()
	db, tenant := postenDB(t)
	repo := Repo[Posten](db)
	leer := func(t *testing.T, ctx context.Context) {
		t.Helper()
		if n, err := repo.Query(ctx).Count(); n != 0 || err != nil {
			t.Errorf("%d Zeilen nach Rollback (%v)", n, err)
		}
	}

	t.Run("InsertMany gehört zur Tx", func(t *testing.T) {
		ctx := tenant(t)
		abbruch := errors.New("abbruch")
		wantErr(t, "Tx", db.Tx(ctx, func(tx Tx) error {
			if err := Repo[Posten](tx).InsertMany(ctx, []*Posten{{Nummer: "1"}, {Nummer: "2"}}); err != nil {
				return err
			}
			return abbruch
		}), abbruch)
		leer(t, ctx)
	})
	t.Run("Panic", func(t *testing.T) {
		ctx := tenant(t)
		func() {
			defer func() { _ = recover() }()
			_ = db.Tx(ctx, func(tx Tx) error {
				insertPosten(t, tx, ctx, "1")
				panic("test")
			})
		}()
		leer(t, ctx)
	})
	t.Run("Goexit", func(t *testing.T) {
		ctx := tenant(t)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = db.Tx(ctx, func(tx Tx) error {
				insertPosten(t, tx, ctx, "1")
				runtime.Goexit()
				return nil
			})
		}()
		<-done
		leer(t, ctx)
	})
	t.Run("Lesen neben offener Tx", func(t *testing.T) {
		ctx := tenant(t)
		err := db.Tx(ctx, func(tx Tx) error {
			insertPosten(t, tx, ctx, "1")
			leer(t, ctx) // liest über db, nicht über tx
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("Schreiben während Iter", func(t *testing.T) {
		ctx := tenant(t)
		insertPosten(t, db, ctx, "1", "2", "3")
		for p, err := range repo.Query(ctx).Iter() {
			if err != nil {
				t.Fatal(err)
			}
			p.Rang = 7
			if err := repo.Update(ctx, p); err != nil {
				t.Fatalf("Update: %v", err)
			}
		}
		if n, _ := repo.Query(ctx).Where(Eq("Rang", 7)).Count(); n != 3 {
			t.Errorf("%d von 3 geändert", n)
		}
	})
}

func TestQueryBedingungen(t *testing.T) {
	t.Parallel()
	db, tenant := postenDB(t)
	repo := Repo[Posten](db)
	ctx := tenant(t)
	posten := insertPosten(t, db, ctx, "1", "2", "3", "4")
	for i, p := range posten {
		p.Rang = i + 1
		p.Faellig = time.Date(2026, 1, 1+i, 12, 0, 0, 0, time.UTC)
		if i == 0 {
			notiz := "erste"
			p.Notiz, p.Meta = &notiz, &Adresse{Ort: "Köln"}
		}
		if err := repo.Update(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name string
		cond Cond
		want string
	}{
		{"Gt", Gt("Rang", 2), "34"},
		{"Gte", Gte("Rang", 2), "234"},
		{"Lt", Lt("Rang", 2), "1"},
		{"Lte", Lte("Rang", 2), "12"},
		{"Ne", Ne("Rang", 2), "134"},
		{"Or", Or(Eq("Rang", 1), Eq("Rang", 4)), "14"},
		{"Not", Not(In("Nummer", "1", "2")), "34"},
		{"IsNull", IsNull("Notiz"), "234"},
		{"NotNull", NotNull("Notiz"), "1"},
		{"IsNull auf json", IsNull("Meta"), "234"},
		{"Pointer auf ID", Eq("ID", &posten[2].ID), "3"},
		{"Pointer auf Zeit", Gt("Faellig", &posten[1].Faellig), "34"},
	} {
		list, err := repo.Query(ctx).Where(c.cond).OrderBy("Nummer", Asc).All()
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		got := ""
		for _, p := range list {
			got += p.Nummer
		}
		if got != c.want {
			t.Errorf("%s: %q, erwartet %q", c.name, got, c.want)
		}
	}

	seite := repo.Query(ctx).OrderBy("Rang", Desc).Limit(2).Offset(1)
	if first, err := seite.First(); err != nil || first.Rang != 3 {
		t.Errorf("First mit Offset: %+v, %v", first, err)
	}
	if list, err := seite.All(); err != nil || len(list) != 2 || list[1].Rang != 2 {
		t.Errorf("First hat die Abfrage verändert: %d Zeilen, %v", len(list), err)
	}
	if ok, err := repo.Query(ctx).Where(Eq("Rang", 99)).Exists(); ok || err != nil {
		t.Errorf("Exists: %v, %v", ok, err)
	}
}

func TestMassenaenderung(t *testing.T) {
	t.Parallel()
	db, tenant := postenDB(t)
	repo := Repo[Posten](db)
	ctx := tenant(t)
	eltern := insertPosten(t, db, ctx, "1", "2")[0]

	if _, err := repo.Query(ctx).Limit(1).Delete(); err == nil {
		t.Error("Delete ignoriert Limit")
	}
	if _, err := repo.Query(ctx).Offset(1).UpdateSet(Set("Rang", 1)); err == nil {
		t.Error("UpdateSet ignoriert Offset")
	}
	if _, err := repo.Query(ctx).UpdateSet(Set("Version", 1)); err == nil {
		t.Error("UpdateSet setzt das version-Feld")
	}
	falsch := "unbekannt"
	_, err := repo.Query(ctx).UpdateSet(Set("Art", &falsch))
	wantErr(t, "enum über Pointer", err, ErrInvalidValue)
	_, err = repo.Query(ctx).UpdateSet(Set("Eltern", NewID()))
	wantErr(t, "unbekanntes Referenzziel", err, ErrInvalidReference)
	if _, err := Query[Ticket](db, ctx).Delete(); err == nil {
		t.Error("Delete auf einem Read-Model erlaubt")
	}

	if n, err := repo.Query(ctx).Where(Eq("Nummer", "2")).UpdateSet(Set("Eltern", eltern.ID)); n != 1 || err != nil {
		t.Fatalf("UpdateSet: %d, %v", n, err)
	}
	_, err = repo.Query(ctx).Where(Eq("Nummer", "1")).Delete()
	wantErr(t, "referenzierte Zeile", err, ErrReferenceInUse)
	wantErr(t, "referenzierte Zeile aus fremdem Tenant", repo.Delete(tenant(t), eltern.ID), ErrNotFound)
	if n, err := repo.Query(ctx).UpdateSet(Set("Eltern", nil)); n != 2 || err != nil {
		t.Errorf("Referenz leeren: %d, %v", n, err)
	}
}

func TestMassenloeschenGeoReferenzen(t *testing.T) {
	t.Parallel()
	db, ctx := geoCRUDTestDB(t, newTestStore(t), Region("eu"), Region("na"))
	eu := WithGeo(ctx, "eu")
	firmen, vertraege := Repo[GeoFirma](db), Repo[GeoVertrag](db)
	f := &GeoFirma{Name: "A"}
	if err := firmen.Insert(eu, f); err != nil {
		t.Fatal(err)
	}
	if err := vertraege.Insert(eu, &GeoVertrag{FirmaID: f.ID, Nummer: "1"}); err != nil {
		t.Fatal(err)
	}
	auditor := &GeoAuditor{FirmaID: f.ID}
	if err := Repo[GeoAuditor](db).Insert(eu, auditor); err != nil {
		t.Fatal(err)
	}
	_, err := firmen.Query(eu).Delete()
	wantErr(t, "restrict", err, ErrReferenceInUse)
	if err := Repo[GeoAuditor](db).Delete(eu, auditor.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := firmen.Query(eu).Delete(); n != 1 || err != nil {
		t.Fatalf("Delete: %d, %v", n, err)
	}
	if n, err := vertraege.Query(eu).Count(); n != 0 || err != nil {
		t.Errorf("%d verwaiste Verträge (%v)", n, err)
	}
}

type Konzern struct {
	ID ID `orm:"pk"`
}

type Filiale struct {
	ID        ID `orm:"pk"`
	KonzernID ID `orm:"ref=Konzern,ondelete=cascade"`
}

type Inventar struct {
	ID        ID `orm:"pk"`
	FilialeID ID `orm:"ref=Filiale,ondelete=restrict"`
}

// Ein TenantFree-Model hat beim Löschen keinen Tenant: restrict gilt dann
// über alle, sonst blieben Enkel ohne Eltern zurück.
func TestKaskadeAusTenantFreiemModel(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, err := Open(newTestStore(t)())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Konzern](db, CRUD(), TenantFree())
	Register[Filiale](db, CRUD())
	Register[Inventar](db, CRUD())
	Topology(db, Region("eu"))
	if err := db.Migrate(bg); err != nil {
		t.Fatal(err)
	}
	ctx := WithGeo(WithTenant(bg, SingleTenant), "eu")
	k := &Konzern{}
	if err := Repo[Konzern](db).Insert(bg, k); err != nil {
		t.Fatal(err)
	}
	f := &Filiale{KonzernID: k.ID}
	if err := Repo[Filiale](db).Insert(ctx, f); err != nil {
		t.Fatal(err)
	}
	if err := Repo[Inventar](db).Insert(ctx, &Inventar{FilialeID: f.ID}); err != nil {
		t.Fatal(err)
	}
	wantErr(t, "Delete", Repo[Konzern](db).Delete(bg, k.ID), ErrReferenceInUse)
	if _, err := Repo[Filiale](db).Get(ctx, f.ID); err != nil {
		t.Errorf("Filiale trotz restrict gelöscht: %v", err)
	}
}

func TestExportGleicherStand(t *testing.T) {
	t.Parallel()
	db, ctx := testDB(t)
	mustInsertUser(t, db, ctx, "vorher@example.org")
	w := &einschub{fn: func() {
		u := mustInsertUser(t, db, ctx, "waehrend@example.org")
		if err := Repo[Document](db).Insert(ctx, &Document{Title: "neu", CreatedBy: u.ID}); err != nil {
			t.Error(err)
		}
	}}
	if err := db.Tenants().Export(ctx, SingleTenant, w); err != nil {
		t.Fatal(err)
	}
	if s := w.String(); strings.Contains(s, `"model":"Document"`) && !strings.Contains(s, "waehrend@example.org") {
		t.Error("Auszug enthält ein Dokument ohne dessen Ersteller")
	}
}

// einschub ruft fn einmal auf, sobald die erste Datenzeile geschrieben wird.
type einschub struct {
	bytes.Buffer
	fn func()
}

func (e *einschub) Write(p []byte) (int, error) {
	if e.fn != nil && bytes.Contains(p, []byte(`"type":"row"`)) {
		fn := e.fn
		e.fn = nil
		fn()
	}
	return e.Buffer.Write(p)
}

func TestImportSelbstreferenz(t *testing.T) {
	t.Parallel()
	db, tenant := postenDB(t)
	ctx := tenant(t)
	id, _ := tenantFrom(ctx)
	p := insertPosten(t, db, ctx, "kind", "eltern")
	p[0].Eltern = &p[1].ID // Ziel folgt im Auszug erst nach dem Kind
	if err := Repo[Posten](db).Update(ctx, p[0]); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := db.Tenants().Export(ctx, id, &buf); err != nil {
		t.Fatal(err)
	}
	if err := db.Tenants().Archive(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := db.Tenants().Import(ctx, id, &buf); err != nil {
		t.Fatalf("Import: %v", err)
	}
	if got := getPosten(t, db, ctx, p[0].ID); got.Eltern == nil || *got.Eltern != p[1].ID {
		t.Errorf("Eltern = %v", got.Eltern)
	}
}

func TestRegistrierungAblehnen(t *testing.T) {
	t.Parallel()
	type ZweiVersionen struct {
		ID ID    `orm:"pk"`
		A  int64 `orm:"version"`
		B  int64 `orm:"version"`
	}
	type FalscherDefault struct {
		ID ID  `orm:"pk"`
		N  int `orm:"default=drei"`
	}
	for name, register := range map[string]func(*DB){
		"zwei version-Felder": func(db *DB) { Register[ZweiVersionen](db, CRUD()) },
		"default passt nicht": func(db *DB) { Register[FalscherDefault](db, CRUD()) },
		"gleiche Tabelle": func(db *DB) {
			type Posten struct {
				ID ID `orm:"pk"`
			}
			Register[Posten](db, CRUD())
			registerGlobalPosten(db)
		},
	} {
		db, err := Open(SQLite(":memory:"))
		if err != nil {
			t.Fatal(err)
		}
		register(db)
		if err := db.Migrate(context.Background()); err == nil {
			t.Errorf("%s: Migrate akzeptiert das Model", name)
		}
		db.Close()
	}
}

func registerGlobalPosten(db *DB) { Register[Posten](db, CRUD()) }

// Optionen, die sonst kein Test einschaltet.
func TestModelOptionen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	db, err := Open(newTestStore(t)(), EventTypePrefix("de.beispiel"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Note](db, CRUD(), Index("Text"))
	Register[Ticket](db, EventSourced(), ticketEvents(), SnapshotEvery(1), SnapshotDisabled())
	if err := db.Migrate(bg); err != nil {
		t.Fatal(err)
	}
	for range 2 { // Index ist kein Unique
		if err := Repo[Note](db).Insert(ctx, &Note{Text: "gleich"}); err != nil {
			t.Fatal(err)
		}
	}
	tk := New[Ticket](db)
	if _, err := tk.Append(ctx, TicketOpened{Title: "x"}, NoteAdded{Note: "n"}); err != nil {
		t.Fatal(err)
	}
	for ce, err := range Stream[Ticket](ctx, db) {
		if err != nil || !strings.HasPrefix(ce.Type, "de.beispiel.") {
			t.Errorf("Typ %q, %v", ce.Type, err)
		}
	}
	m := db.reg.byName["Ticket"]
	if err := db.maybeSnapshot(bg, m, ""); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.q().QueryRowContext(bg, fmt.Sprintf("SELECT COUNT(*) FROM %q", esSnapsTable(m))).Scan(&n); err != nil || n != 0 {
		t.Errorf("%d Snapshots trotz SnapshotDisabled (%v)", n, err)
	}
	b, err := db.Tenants().Create(bg, TenantInfo{Name: "B"})
	if err != nil {
		t.Fatal(err)
	}
	list, err := db.Tenants().List(bg)
	if err != nil || !slices.ContainsFunc(list, func(ti TenantInfo) bool { return ti.ID == b.ID && ti.Name == "B" }) {
		t.Errorf("List: %+v, %v", list, err)
	}
}
