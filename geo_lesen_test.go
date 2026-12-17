package orm

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// Lesen im Heimat-Geo: In einem Tenant-Kontext mit WithGeo
// fasst jeder Zugriff nur die Zeilen der Heimatregion an — damit eine
// fehlende Region die Abfragen der übrigen nicht blockiert. Die Tests
// legen deshalb Zeilen desselben Tenants in zwei Regionen ab und prüfen,
// dass die jeweils andere unsichtbar bleibt. Das gilt auf allen Backends
// gleich (Topologie, nicht Backend).

type GeoPlattform struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"required"`
}

type GeoFlex struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"required"`
}

func geoLesenDB(t *testing.T) (db *DB, eu, na context.Context) {
	t.Helper()
	db, err := Open(newTestStore(t)())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	Register[GeoFirma](db, CRUD())
	Register[GeoVertrag](db, CRUD())
	Register[GeoRechnung](db, CRUD())
	Register[GeoAuditor](db, CRUD())
	Register[GeoPlattform](db, CRUD(), TenantFree())
	Register[GeoFlex](db, CRUD(), GeoFlexible())
	Register[Ticket](db, EventSourced(), ticketEvents())
	Topology(db, Region("eu-central"), Region("na"))
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	tn, err := db.Tenants().Create(context.Background(), TenantInfo{Name: "Lesen"})
	if err != nil {
		t.Fatal(err)
	}
	base := WithTenant(context.Background(), tn.ID)
	return db, WithGeo(base, "eu-central"), WithGeo(base, "na")
}

func firmen(t *testing.T, db *DB, ctx context.Context, names ...string) []*GeoFirma {
	t.Helper()
	var out []*GeoFirma
	for _, n := range names {
		f := &GeoFirma{Name: n}
		if err := Repo[GeoFirma](db).Insert(ctx, f); err != nil {
			t.Fatalf("Insert %s: %v", n, err)
		}
		out = append(out, f)
	}
	return out
}

func TestLesenBeschneidetAufHeimatGeo(t *testing.T) {
	t.Parallel()
	db, eu, na := geoLesenDB(t)
	repo := Repo[GeoFirma](db)
	inEU := firmen(t, db, eu, "Eins")[0]
	inNA := firmen(t, db, na, "Zwei")[0]

	if list, err := Query[GeoFirma](db, eu).All(); err != nil || len(list) != 1 || list[0].ID != inEU.ID {
		t.Fatalf("All unter eu: %v (%v)", list, err)
	}
	if list, err := Query[GeoFirma](db, na).All(); err != nil || len(list) != 1 || list[0].ID != inNA.ID {
		t.Fatalf("All unter na: %v (%v)", list, err)
	}
	if n, err := Query[GeoFirma](db, eu).Count(); err != nil || n != 1 {
		t.Fatalf("Count unter eu = %d (%v)", n, err)
	}
	if ok, err := Query[GeoFirma](db, eu).Where(Eq("Name", "Zwei")).Exists(); err != nil || ok {
		t.Fatalf("Exists der na-Zeile unter eu = %v (%v)", ok, err)
	}
	if _, err := Query[GeoFirma](db, eu).Where(Eq("Name", "Zwei")).First(); !errors.Is(err, ErrNotFound) {
		t.Fatalf("First der na-Zeile unter eu: %v", err)
	}
	var iter int
	for _, err := range Query[GeoFirma](db, eu).Iter() {
		if err != nil {
			t.Fatal(err)
		}
		iter++
	}
	if iter != 1 {
		t.Fatalf("Iter unter eu liefert %d Zeilen", iter)
	}
	if _, err := repo.Get(eu, inNA.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get der na-Zeile unter eu: %v", err)
	}
	if got, err := repo.Get(eu, inEU.ID); err != nil || got.Name != "Eins" {
		t.Fatalf("Get der eu-Zeile unter eu: %v (%v)", got, err)
	}
	err := db.Tx(context.Background(), func(tx Tx) error {
		_, err := Repo[GeoFirma](tx).GetForUpdate(eu, inNA.ID)
		return err
	})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetForUpdate der na-Zeile unter eu: %v", err)
	}

	// Schreibzugriffe treffen ebenfalls nur die Heimat.
	if err := repo.Update(eu, &GeoFirma{ID: inNA.ID, Name: "Neu"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Update der na-Zeile unter eu: %v", err)
	}
	if err := repo.Delete(eu, inNA.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Delete der na-Zeile unter eu: %v", err)
	}
	if n, err := Query[GeoFirma](db, eu).UpdateSet(Set("Name", "Neu")); err != nil || n != 1 {
		t.Fatalf("UpdateSet unter eu: %d (%v)", n, err)
	}
	if n, err := Query[GeoFirma](db, eu).Delete(); err != nil || n != 1 {
		t.Fatalf("Delete unter eu: %d (%v)", n, err)
	}
	if got, err := repo.Get(na, inNA.ID); err != nil || got.Name != "Zwei" {
		t.Fatalf("na-Zeile nach Zugriffen unter eu: %v (%v)", got, err)
	}
}

// Ohne WithGeo (kein Heimat-Geo bekannt) bleibt alles beim Alten: der Tenant
// sieht seine Zeilen in allen Regionen.
func TestLesenOhneGeoBleibtUnbeschnitten(t *testing.T) {
	t.Parallel()
	db, eu, na := geoLesenDB(t)
	firmen(t, db, eu, "Eins")
	firmen(t, db, na, "Zwei")
	tenant, _ := tenantFrom(eu)

	if n, err := Query[GeoFirma](db, WithTenant(context.Background(), tenant)).Count(); err != nil || n != 2 {
		t.Fatalf("Count ohne Geo = %d (%v)", n, err)
	}
}

// Plattformdaten (SingleTenant) und TenantFree-Modelle können in jeder
// Region liegen — dort gibt es keine Heimat, auf die sich beschneiden ließe.
func TestLesenSingleTenantUndTenantFreiUnbeschnitten(t *testing.T) {
	t.Parallel()
	db, eu, na := geoLesenDB(t)

	single := WithTenant(context.Background(), SingleTenant)
	firmen(t, db, WithGeo(single, "eu-central"), "Plattform-EU")
	firmen(t, db, WithGeo(single, "na"), "Plattform-NA")
	if n, err := Query[GeoFirma](db, WithGeo(single, "eu-central")).Count(); err != nil || n != 2 {
		t.Fatalf("SingleTenant unter eu sieht %d Zeilen (%v)", n, err)
	}

	for _, ctx := range []context.Context{eu, na} {
		if err := Repo[GeoPlattform](db).Insert(ctx, &GeoPlattform{Name: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := Query[GeoPlattform](db, eu).Count(); err != nil || n != 2 {
		t.Fatalf("TenantFree unter eu sieht %d Zeilen (%v)", n, err)
	}
}

// GeoFlexible-Datensätze tragen ihre Heimat einzeln (SetGeo, WithGeo je
// Insert); der Kontext kennt sie nicht — also keine Beschneidung.
func TestLesenGeoFlexibleUnbeschnitten(t *testing.T) {
	t.Parallel()
	db, eu, na := geoLesenDB(t)
	for _, ctx := range []context.Context{eu, na} {
		if err := Repo[GeoFlex](db).Insert(ctx, &GeoFlex{Name: "f"}); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := Query[GeoFlex](db, eu).Count(); err != nil || n != 2 {
		t.Fatalf("GeoFlexible unter eu sieht %d Zeilen (%v)", n, err)
	}
}

// Referenzen, restrict und cascade bleiben innerhalb der Heimat wirksam,
// sehen die Zeilen anderer Regionen aber nicht.
func TestLesenReferenzenInDerHeimat(t *testing.T) {
	t.Parallel()
	db, eu, na := geoLesenDB(t)
	fEU := firmen(t, db, eu, "Eins")[0]
	fNA := firmen(t, db, na, "Zwei")[0]

	if err := Repo[GeoVertrag](db).Insert(eu, &GeoVertrag{FirmaID: fNA.ID, Nummer: "V-0"}); !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("Referenz auf eine Firma in na unter eu: %v", err)
	}
	v := &GeoVertrag{FirmaID: fEU.ID, Nummer: "V-1"}
	if err := Repo[GeoVertrag](db).Insert(eu, v); err != nil {
		t.Fatal(err)
	}
	if err := Repo[GeoRechnung](db).Insert(eu, &GeoRechnung{VertragID: v.ID}); err != nil {
		t.Fatal(err)
	}
	auditor := &GeoAuditor{FirmaID: fEU.ID}
	if err := Repo[GeoAuditor](db).Insert(eu, auditor); err != nil {
		t.Fatal(err)
	}
	if err := Repo[GeoFirma](db).Delete(eu, fEU.ID); !errors.Is(err, ErrReferenceInUse) {
		t.Fatalf("restrict unter eu: %v", err)
	}
	if err := Repo[GeoAuditor](db).Delete(eu, auditor.ID); err != nil {
		t.Fatal(err)
	}
	if err := Repo[GeoFirma](db).Delete(eu, fEU.ID); err != nil {
		t.Fatalf("cascade unter eu: %v", err)
	}
	if n, err := Query[GeoRechnung](db, eu).Count(); err != nil || n != 0 {
		t.Fatalf("Rechnungen nach cascade: %d (%v)", n, err)
	}
}

func TestLesenEventSourcedImHeimatGeo(t *testing.T) {
	t.Parallel()
	db, eu, na := geoLesenDB(t)

	tkEU := New[Ticket](db)
	if _, err := tkEU.Append(eu, TicketOpened{Title: "eu"}); err != nil {
		t.Fatal(err)
	}
	tkNA := New[Ticket](db)
	if _, err := tkNA.Append(na, TicketOpened{Title: "na"}); err != nil {
		t.Fatal(err)
	}

	if _, err := Load[Ticket](eu, db, tkNA.ID()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Load des na-Aggregats unter eu: %v", err)
	}
	loaded, err := Load[Ticket](eu, db, tkEU.ID())
	if err != nil {
		t.Fatalf("Load des eu-Aggregats unter eu: %v", err)
	}
	// Weiter anhängen: das Aggregat bleibt in seiner Heimat.
	if _, err := loaded.Append(eu, NoteAdded{Note: "mehr"}); err != nil {
		t.Fatalf("Append am geladenen Aggregat: %v", err)
	}
	if err := loaded.Refresh(eu); err != nil || loaded.Version() != 2 {
		t.Fatalf("Refresh: v=%d (%v)", loaded.Version(), err)
	}
	if _, err := tkNA.AtVersion(eu, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("AtVersion des na-Aggregats unter eu: %v", err)
	}
	for ev, err := range tkNA.History(eu) {
		t.Fatalf("History des na-Aggregats unter eu liefert %v (%v)", ev, err)
	}

	var seen int
	for ce, err := range Stream[Ticket](eu, db) {
		if err != nil {
			t.Fatal(err)
		}
		if ce.Geo != "eu-central" {
			t.Fatalf("Stream unter eu liefert ein Event aus %s", ce.Geo)
		}
		seen++
	}
	if seen != 2 {
		t.Fatalf("Stream unter eu: %d Events, erwartet 2", seen)
	}
	if n, err := Query[Ticket](db, eu).Count(); err != nil || n != 1 {
		t.Fatalf("Read-Model unter eu: %d Zeilen (%v)", n, err)
	}
}

// Auf partitionierten Backends zeigt EXPLAIN, dass nur die Partition der
// Heimat angefasst wird — Beweis, dass eine fehlende Region die Abfrage
// nicht erreichen kann (Partition Pruning).
func TestLesenFasstNurDiePartitionDerHeimatAn(t *testing.T) {
	t.Parallel()
	db, eu, _ := geoLesenDB(t)
	if !partitioniert(db) {
		t.Skip("nur auf partitionierten Backends prüfbar")
	}
	f := firmen(t, db, eu, "Eins")[0]
	tenant, _ := tenantFrom(eu)

	where, args, _, err := Query[GeoFirma](db, eu).(*queryBuilder[GeoFirma]).build()
	if err != nil {
		t.Fatal(err)
	}
	m := db.reg.models[reflect.TypeFor[GeoFirma]()]
	getQuery, getArgs := db.scopeToHome(eu, m, m.sqlc.getByPK, []any{f.ID.String(), tenant.String()})
	for name, q := range map[string]struct {
		sql  string
		args []any
	}{
		"Query": {"SELECT * FROM geo_firma" + where, args},
		"Get":   {getQuery, getArgs},
	} {
		plan := explain(t, db, q.sql, q.args)
		if !strings.Contains(plan, "geo_firma_geo_eu-central") {
			t.Errorf("%s: Plan nennt die Heimat-Partition nicht:\n%s", name, plan)
		}
		for _, fremd := range []string{"geo_firma_geo_na", "geo_firma_geo_default"} {
			if strings.Contains(plan, fremd) {
				t.Errorf("%s: Plan fasst %s an:\n%s", name, fremd, plan)
			}
		}
	}
}

func explain(t *testing.T, db *DB, query string, args []any) string {
	t.Helper()
	rows, err := db.q().QueryContext(context.Background(), "EXPLAIN "+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line + "\n")
	}
	return plan.String()
}
