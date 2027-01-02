package orm

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

type PrefixDomain struct {
	ID    ID      `orm:"pk"`
	Name  string  `orm:"prefix"`
	Alias *string `orm:"prefix"`
}

type PrefixZone struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"prefix"`
}

type PrefixNotiz struct {
	Aggregate

	Titel string `orm:"prefix"`
}

type NotizAngelegt struct{ Titel string }

func (n *PrefixNotiz) Apply(e Event) error {
	ev, ok := e.Payload.(NotizAngelegt)
	if !ok {
		return fmt.Errorf("unbekanntes Event %T", e.Payload)
	}
	n.Titel = ev.Titel
	return nil
}

var prefixNamen = []string{"Müller.de", "MÜLHEIM.de", "mulde.de", "Äpfel.de",
	"apfel.de", "zone_1.de", "zoneX1.de", "100%.de"}

// prefixSortiert: nur ASCII wird gefaltet, sonst zählt die Bytefolge.
var prefixSortiert = []string{"100%.de", "apfel.de", "mulde.de", "MÜLHEIM.de",
	"Müller.de", "zone_1.de", "zoneX1.de", "Äpfel.de"}

func registerPrefix(db *DB) { Register[PrefixDomain](db, CRUD()) }

func domainNamen(t *testing.T, db *DB, ctx context.Context, c Cond) []string {
	t.Helper()
	list, err := Query[PrefixDomain](db, ctx).Where(c).OrderBy("Name", Asc).All()
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	var namen []string
	for _, d := range list {
		namen = append(namen, d.Name)
	}
	return namen
}

func insertDomains(t *testing.T, db *DB, ctx context.Context) {
	t.Helper()
	for i, name := range prefixNamen {
		d := &PrefixDomain{Name: name}
		if i%2 == 0 {
			d.Alias = &prefixNamen[i]
		}
		if err := Repo[PrefixDomain](db).Insert(ctx, d); err != nil {
			t.Fatalf("Insert %s: %v", name, err)
		}
	}
}

func TestPrefix(t *testing.T) {
	t.Parallel()
	db := syncDB(t, newTestStore(t), nil, registerPrefix)
	ctx := WithTenant(context.Background(), SingleTenant)
	insertDomains(t, db, ctx)

	cases := []struct {
		name string
		cond Cond
		want []string
	}{
		{"Umlaut in der Mitte", Prefix("Name", "mül"), []string{"MÜLHEIM.de", "Müller.de"}},
		{"Groß gesucht", Prefix("Name", "MUL"), []string{"mulde.de"}},
		{"Unterstrich ist Text", Prefix("Name", "ZONE_"), []string{"zone_1.de"}},
		{"Prozent ist Text", Prefix("Name", "100%"), []string{"100%.de"}},
		{"Umlaut vorn", Prefix("Name", "äp"), []string{"Äpfel.de"}},
		{"Platzhalter nach Umlaut", Prefix("Name", "ä%"), nil},
		{"Backslash nach Umlaut", Prefix("Name", `ä\`), nil},
		{"leer", Prefix("Name", ""), prefixSortiert},
		{"Not", Not(Prefix("Name", "m")), []string{"100%.de", "apfel.de", "zone_1.de", "zoneX1.de", "Äpfel.de"}},
		{"Oder", Or(Prefix("Name", "ap"), Prefix("Name", "äp")), []string{"apfel.de", "Äpfel.de"}},
		{"Zeiger", Prefix("Alias", "M"), []string{"mulde.de", "Müller.de"}},
		{"Zeiger leer ohne NULL", Prefix("Alias", ""), []string{"apfel.de", "mulde.de", "Müller.de", "zoneX1.de"}},
		{"Zeiger Not ohne NULL", Not(Prefix("Alias", "m")), []string{"apfel.de", "zoneX1.de"}},
	}
	for _, c := range cases {
		if got := domainNamen(t, db, ctx, c.cond); !slices.Equal(got, c.want) {
			t.Errorf("%s: %q, erwartet %q", c.name, got, c.want)
		}
	}
	desc, err := Query[PrefixDomain](db, ctx).OrderBy("Name", Desc).First()
	if err != nil || desc.Name != "Äpfel.de" {
		t.Errorf("absteigend: %+v (%v)", desc, err)
	}

	nachAlias, err := Query[PrefixDomain](db, ctx).OrderBy("Alias", Asc).All()
	if err != nil || len(nachAlias) != len(prefixNamen) || nachAlias[0].Name != "apfel.de" || nachAlias[7].Alias != nil {
		t.Errorf("Zeiger sortiert: %v", err)
	}

	other, err := db.Tenants().Create(context.Background(), TenantInfo{Name: "Zweiter"})
	if err != nil {
		t.Fatal(err)
	}
	if got := domainNamen(t, db, WithTenant(context.Background(), other.ID), Prefix("Name", "")); got != nil {
		t.Errorf("fremder Tenant sieht %q", got)
	}
}

func TestPrefixReadModel(t *testing.T) {
	t.Parallel()
	db := syncDB(t, newTestStore(t), nil, func(db *DB) {
		Register[PrefixNotiz](db, EventSourced(), Events(E[NotizAngelegt]("notiz.angelegt")))
	})
	ctx := WithTenant(context.Background(), SingleTenant)
	for _, titel := range []string{"Zebra", "alpha", "Alarm"} {
		if _, err := New[PrefixNotiz](db).Append(ctx, NotizAngelegt{Titel: titel}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	list, err := Query[PrefixNotiz](db, ctx).Where(Prefix("Titel", "aL")).OrderBy("Titel", Asc).All()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].Titel != "Alarm" || list[1].Titel != "alpha" {
		t.Fatalf("Treffer: %+v", list)
	}
}

// explain liefert den Plan der Abfrage, die der Builder ausführen würde.
func prefixPlan[T any](t *testing.T, db *DB, q QueryBuilder[T]) string {
	t.Helper()
	qb := q.(*queryBuilder[T])
	where, args, tail, err := qb.build()
	if err != nil {
		t.Fatal(err)
	}
	verb := "EXPLAIN "
	if db.dial.name() == "sqlite" {
		verb = "EXPLAIN QUERY PLAN "
	}
	rows, err := db.q().QueryContext(context.Background(), fmt.Sprintf("%sSELECT * FROM %q%s%s", verb, qb.r.m.table, where, tail), args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var plan []string
	for rows.Next() {
		cells := make([]any, len(cols))
		for i := range cells {
			cells[i] = new(any)
		}
		if err := rows.Scan(cells...); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, fmt.Sprint(*cells[len(cells)-1].(*any))) // der Text steht zuletzt
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(plan, "\n")
}

// hatBereich: auf den Servern steht der Schlüssel in der Index-Bedingung,
// SQLite schreibt die Spalte mit ihrem Vergleich.
func hatBereich(plan, marke string) bool {
	for line := range strings.SplitSeq(plan, "\n") {
		if strings.Contains(line, marke) && (marke != "Index Cond:" || strings.Contains(line, "lower(")) {
			return true
		}
	}
	return false
}

// Der Bereich muss Teil des Index-Zugriffs sein, nicht nur ein Filter danach.
func TestPrefixNutztIndex(t *testing.T) {
	t.Parallel()
	db := syncDB(t, newTestStore(t), nil, registerPrefix, func(db *DB) { Register[PrefixZone](db, CRUD(), TenantFree()) })
	ctx := WithTenant(context.Background(), SingleTenant)
	// Die Planer der Server greifen erst bei größeren Tabellen zum Index.
	anzahl := 1000
	if db.dial.name() != "sqlite" {
		anzahl = 5000
	}
	domains := make([]*PrefixDomain, anzahl)
	for i := range domains {
		domains[i] = &PrefixDomain{Name: fmt.Sprintf("Domain-%04d.de", i)}
	}
	if err := Repo[PrefixDomain](db).InsertMany(ctx, domains); err != nil {
		t.Fatal(err)
	}
	zonen := make([]*PrefixZone, len(domains))
	for i := range zonen {
		zonen[i] = &PrefixZone{Name: domains[i].Name}
	}
	if err := Repo[PrefixZone](db).InsertMany(ctx, zonen); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `ANALYZE "prefix_domain"`)
	mustExec(t, db, `ANALYZE "prefix_zone"`)

	bereich := "name>?"
	if db.dial.name() != "sqlite" {
		bereich = `Index Cond:`
	}
	q := Query[PrefixDomain](db, ctx).Where(Prefix("Name", "domain-004"))
	for name, plan := range map[string]string{
		"Suche":          prefixPlan(t, db, q),
		"Suche sortiert": prefixPlan(t, db, Query[PrefixDomain](db, ctx).Where(Prefix("Name", "domain-004")).OrderBy("Name", Asc).Limit(10)),
		"Liste sortiert": prefixPlan(t, db, Query[PrefixDomain](db, ctx).OrderBy("Name", Asc).Limit(10)),
	} {
		if !strings.Contains(plan, "px_prefix_domain_name") {
			t.Errorf("%s ohne Index:\n%s", name, plan)
		}
		if name != "Liste sortiert" && !hatBereich(plan, bereich) {
			t.Errorf("%s ohne Bereich im Index:\n%s", name, plan)
		}
	}
	frei := prefixPlan(t, db, Query[PrefixZone](db, ctx).Where(Prefix("Name", "domain-004")))
	if !strings.Contains(frei, "px_prefix_zone_name") || !hatBereich(frei, bereich) {
		t.Errorf("TenantFree ohne Bereich im Index:\n%s", frei)
	}
	if n, err := q.Count(); err != nil || n != 10 {
		t.Fatalf("Treffer: %d (%v)", n, err)
	}
}

func TestPrefixTagPruefung(t *testing.T) {
	t.Parallel()
	type mitGeheim struct {
		ID ID     `orm:"pk"`
		A  string `orm:"encrypted,prefix"`
	}
	type mitJSON struct {
		ID ID     `orm:"pk"`
		A  string `orm:"json,prefix"`
	}
	type mitZahl struct {
		ID ID  `orm:"pk"`
		A  int `orm:"prefix"`
	}
	for name, register := range map[string]func(*DB){
		"encrypted": func(db *DB) { Register[mitGeheim](db, CRUD()) },
		"json":      func(db *DB) { Register[mitJSON](db, CRUD()) },
		"int":       func(db *DB) { Register[mitZahl](db, CRUD()) },
	} {
		db := syncOpen(t, newTestStore(t), nil, register)
		if err := db.Migrate(context.Background()); err == nil || !strings.Contains(err.Error(), "prefix") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// Auf Zahlen, Zeiten und Ciphertext verhielten sich die Backends verschieden.
func TestPrefixNurAufText(t *testing.T) {
	t.Parallel()
	db, ctx := testDB(t)
	for _, field := range []string{"ID", "CreatedAt", "Version", "Labels", "Fehlt"} {
		if _, err := Query[Document](db, ctx).Where(Prefix(field, "a")).All(); err == nil {
			t.Errorf("%s: kein Fehler", field)
		}
	}
	// Ohne Tag gilt dieselbe Bedingung.
	mustInsertUser(t, db, ctx, "Anna@example.org")
	n, err := Query[User](db, ctx).Where(Prefix("Email", "anna@")).Count()
	if err != nil || n != 1 {
		t.Fatalf("ohne Tag: %d (%v)", n, err)
	}
}

// Ein eben angelegter Index gilt als passend, sonst baute der Abgleich endlos neu.
func TestPrefixIndexPasst(t *testing.T) {
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		db := syncDB(t, newTestStore(t), regions, registerPrefix, func(db *DB) {
			Register[PrefixNotiz](db, EventSourced(), Events(E[NotizAngelegt]("notiz.angelegt")))
		})
		if os.Getenv("ORMPP_TEST_BACKEND") == "yugabyte" {
			waitIndexes(t, db) // eben angelegte Indizes kennt nicht jede Verbindung sofort
		}
		if h := indexHealth(t, db); len(h.Pending) != 0 || h.Err != "" {
			t.Fatalf("frische Datenbank: %+v", h)
		}
		for name, cols := range map[string][]string{
			"px_prefix_domain_name": {"tenant_id", ""},
			"px_prefix_notiz_titel": {"tenant_id", ""},
		} {
			if got := catalog(t, db)[name]; !slices.Equal(got.cols, cols) {
				t.Errorf("%s: %+v", name, got)
			}
		}
	})
}

func TestPrefixIndexNachtraeglich(t *testing.T) {
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		store := newTestStore(t)
		syncDB(t, store, regions, func(db *DB) {
			type PrefixSpaeter struct {
				ID   ID `orm:"pk"`
				Name string
			}
			Register[PrefixSpaeter](db, CRUD())
		}).Close()

		db := syncDB(t, store, regions, func(db *DB) {
			type PrefixSpaeter struct {
				ID   ID     `orm:"pk"`
				Name string `orm:"prefix"`
			}
			Register[PrefixSpaeter](db, CRUD())
		})
		waitIndexes(t, db)
		if got := catalog(t, db)["px_prefix_spaeter_name"].cols; !slices.Equal(got, []string{"tenant_id", ""}) {
			t.Fatalf("Spalten: %q", got)
		}
		if h := indexHealth(t, db); h.Err != "" {
			t.Fatalf("Abgleich: %s", h.Err)
		}
	})
}

// Der Umbau in partitionierte Tabellen nimmt den Index mit.
func TestPrefixIndexNachUmbau(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := syncDB(t, store, nil, registerPrefix)
	insertDomains(t, db, WithTenant(context.Background(), SingleTenant))
	db.Close()

	db2 := syncDB(t, store, syncRegionen, registerPrefix)
	waitIndexes(t, db2)
	if got := catalog(t, db2)["px_prefix_domain_name"].cols; !slices.Equal(got, []string{"tenant_id", ""}) {
		t.Fatalf("Spalten: %q", got)
	}
	ctx := WithGeo(WithTenant(context.Background(), SingleTenant), "eu-central")
	if got := domainNamen(t, db2, ctx, Prefix("Name", "mül")); !slices.Equal(got, []string{"MÜLHEIM.de", "Müller.de"}) {
		t.Fatalf("Treffer: %q", got)
	}
}

func TestPrefixTenantFree(t *testing.T) {
	t.Parallel()
	beideFormen(t, func(t *testing.T, regions []RegionDecl) {
		db := syncDB(t, newTestStore(t), regions, func(db *DB) { Register[PrefixZone](db, CRUD(), TenantFree()) })
		ctx := context.Background()
		if len(regions) > 0 {
			ctx = WithGeo(ctx, "eu-central")
		}
		for _, name := range []string{"beta", "Alpha", "altona"} {
			if err := Repo[PrefixZone](db).Insert(ctx, &PrefixZone{Name: name}); err != nil {
				t.Fatalf("Insert %s: %v", name, err)
			}
		}
		list, err := Query[PrefixZone](db, ctx).Where(Prefix("Name", "AL")).OrderBy("Name", Asc).All()
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 2 || list[0].Name != "Alpha" || list[1].Name != "altona" {
			t.Fatalf("Treffer: %+v", list)
		}
		waitIndexes(t, db)
		if got := catalog(t, db)["px_prefix_zone_name"].cols; !slices.Equal(got, []string{""}) {
			t.Fatalf("Spalten: %q", got)
		}
		if h := indexHealth(t, db); h.Err != "" {
			t.Fatalf("Abgleich: %s", h.Err)
		}
	})
}
