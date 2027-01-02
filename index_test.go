package orm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

type IdxZiel struct {
	ID ID `orm:"pk"`
}

type IdxAlles struct {
	ID     ID     `orm:"pk"`
	Suche  string `orm:"index"`
	ZielID ID     `orm:"ref=IdxZiel"`
	AltID  ID     `orm:"ref=IdxZiel,index"`
	Code   string `orm:"unique"`
	Ort    string
	Art    string
}

type IdxLeer struct {
	ID   ID `orm:"pk"`
	Name string
}

type IdxEins struct {
	ID     ID `orm:"pk"`
	ZielID ID `orm:"ref=IdxZiel,unique"`
}

type IdxVorn struct {
	ID     ID `orm:"pk"`
	ZielID ID `orm:"ref=IdxZiel"`
	Name   string
}

type IdxSchluessel struct {
	ID ID `orm:"pk,ref=IdxZiel"`
}

type IdxGeheim struct {
	ID    ID     `orm:"pk"`
	Mail  string `orm:"encrypted,lookup"`
	Login string `orm:"encrypted,lookup,unique"`
}

// Die Spalten passen in einen Bezeichner, ihre Indexnamen nicht.
type IdxLang struct {
	ID                                                    ID     `orm:"pk"`
	EinFeldnameDessenIndexnameDieGrenzeUeberschreitetEins string `orm:"index"`
	EinFeldnameDessenIndexnameDieGrenzeUeberschreitetZwei string `orm:"index"`
}

// compiled liefert den Model-Plan von T samt Verweisziel, ohne Datenbank.
func compiled[T any](t *testing.T, mode ModelMode, opts ...ModelOption) *model {
	t.Helper()
	var target []ModelOption
	probe := modelOptions{}
	for _, o := range opts {
		o(&probe)
	}
	if probe.tenantFree {
		target = append(target, TenantFree())
	}
	r := newRegistry()
	register(r, reflect.TypeFor[IdxZiel](), CRUD(), target...)
	register(r, reflect.TypeFor[T](), mode, opts...)
	if err := r.resolve(); err != nil {
		t.Fatal(err)
	}
	return r.models[reflect.TypeFor[T]()]
}

// shapes schreibt Indizes als "name(spalte,…)"; ux_ und Eindeutigkeit gehören zusammen.
func shapes(t *testing.T, specs []indexSpec) []string {
	t.Helper()
	var out []string
	for _, s := range specs {
		if s.unique != strings.HasPrefix(s.name, "ux_") {
			t.Errorf("%s: unique = %t", s.name, s.unique)
		}
		out = append(out, s.name+"("+strings.Join(s.cols, ",")+")")
	}
	return out
}

func TestModelIndexes(t *testing.T) {
	t.Parallel()
	sets := []ModelOption{Unique("Ort", "Art"), Index("Art", "Ort")}
	cases := []struct {
		name string
		m    *model
		part bool
		want []string
	}{
		{"alle Deklarationen", compiled[IdxAlles](t, CRUD(), sets...), false, []string{
			"ux_idx_alles_code(tenant_id,code)",
			"ux_idx_alles_ort_art(tenant_id,ort,art)",
			"ix_idx_alles_suche(tenant_id,suche)",
			"ix_idx_alles_ziel_id(ziel_id)",
			"ix_idx_alles_alt_id(alt_id)",
			"ix_idx_alles_art_ort(tenant_id,art,ort)",
		}},
		{"TenantFree", compiled[IdxAlles](t, CRUD(), append(slices.Clone(sets), TenantFree())...), false, []string{
			"ux_idx_alles_code(code)",
			"ux_idx_alles_ort_art(ort,art)",
			"ix_idx_alles_suche(suche)",
			"ix_idx_alles_ziel_id(ziel_id)",
			"ix_idx_alles_alt_id(alt_id)",
			"ix_idx_alles_art_ort(art,ort)",
		}},
		{"partitioniert: geo nur an den eindeutigen", compiled[IdxAlles](t, CRUD(), sets...), true, []string{
			"ux_idx_alles_code(tenant_id,code,geo)",
			"ux_idx_alles_ort_art(tenant_id,ort,art,geo)",
			"ix_idx_alles_suche(tenant_id,suche)",
			"ix_idx_alles_ziel_id(ziel_id)",
			"ix_idx_alles_alt_id(alt_id)",
			"ix_idx_alles_art_ort(tenant_id,art,ort)",
		}},
		{"ohne jeden Index", compiled[IdxLeer](t, CRUD()), false, []string{
			"ix_idx_leer_tenant_id(tenant_id,id)",
		}},
		{"ohne jeden Index, TenantFree", compiled[IdxLeer](t, CRUD(), TenantFree()), false, nil},
		{"ref,unique", compiled[IdxEins](t, CRUD()), false, []string{
			"ux_idx_eins_ziel_id(tenant_id,ziel_id)",
			"ix_idx_eins_ziel_id(ziel_id)",
		}},
		{"ref,unique, TenantFree", compiled[IdxEins](t, CRUD(), TenantFree()), false, []string{
			"ux_idx_eins_ziel_id(ziel_id)",
		}},
		{"orm.Index beginnt mit dem Verweis", compiled[IdxVorn](t, CRUD(), TenantFree(), Index("ZielID", "Name")), false, []string{
			"ix_idx_vorn_ziel_id_name(ziel_id,name)",
		}},
		{"Verweis im Primärschlüssel", compiled[IdxSchluessel](t, CRUD()), false, []string{
			"ix_idx_schluessel_tenant_id(tenant_id,id)",
		}},
		{"lookup", compiled[IdxGeheim](t, CRUD()), false, []string{
			"ux_idx_geheim_login_lookup(tenant_id,login_lookup)",
			"ix_idx_geheim_mail_lookup(tenant_id,mail_lookup)",
		}},
		{"Read-Model ohne eindeutige", compiled[Ticket](t, EventSourced(), ticketEvents()), true, []string{
			"ix_ticket_title(tenant_id,title)",
			"ix_ticket_status(tenant_id,status)",
		}},
	}
	for _, c := range cases {
		if got := shapes(t, modelIndexes(c.m, c.part)); !slices.Equal(got, c.want) {
			t.Errorf("%s:\n got  %v\n want %v", c.name, got, c.want)
		}
	}
}

// PostgreSQL schneidet Namen über 63 Zeichen ab — zwei dürfen dabei nicht
// zu einem werden.
func TestModelIndexesLangeNamen(t *testing.T) {
	t.Parallel()
	m := compiled[IdxLang](t, CRUD(), TenantFree())
	got := modelIndexes(m, false)
	if len(got) != 2 {
		t.Fatalf("Indizes: %v", got)
	}
	first := "ix_idx_lang_" + m.fields[1].column
	second := "ix_idx_lang_" + m.fields[2].column
	sum := sha256.Sum256([]byte(second))
	if want := first[:63]; got[0].name != want {
		t.Errorf("erster Name %q, erwartet %q", got[0].name, want)
	}
	if want := second[:54] + "_" + hex.EncodeToString(sum[:4]); got[1].name != want {
		t.Errorf("zweiter Name %q, erwartet %q", got[1].name, want)
	}
}

func TestEventIndexes(t *testing.T) {
	t.Parallel()
	got := shapes(t, eventIndexes(compiled[Ticket](t, EventSourced(), ticketEvents())))
	want := []string{"ux_ticket_events_geo_seq(geo,seq)", "ix_ticket_events_archive_geo_seq(geo,seq)"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func regionTestDB(t *testing.T, store func() Driver, regions ...RegionDecl) (*DB, context.Context) {
	t.Helper()
	db, err := Open(store())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	db.indexRetry = 200 * time.Millisecond
	Register[Ticket](db, EventSourced(), ticketEvents())
	Register[GeoFirma](db, CRUD())
	Register[GeoVertrag](db, CRUD())
	if len(regions) > 0 {
		Topology(db, regions...)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return db, WithTenant(context.Background(), SingleTenant)
}

// checkIndexPlacement prüft am Katalog: jeder Index einer Partition liegt in
// deren Tablespace.
func checkIndexPlacement(t *testing.T, db *DB) {
	t.Helper()
	rows, err := db.q().QueryContext(context.Background(), `
		SELECT t.relname, i.relname, COALESCE(tts.spcname, ''), COALESCE(its.spcname, '')
		FROM pg_class t
		JOIN pg_inherits h ON h.inhrelid = t.oid
		JOIN pg_index x ON x.indrelid = t.oid
		JOIN pg_class i ON i.oid = x.indexrelid
		LEFT JOIN pg_tablespace tts ON tts.oid = t.reltablespace
		LEFT JOIN pg_tablespace its ON its.oid = i.reltablespace
		WHERE t.relnamespace = current_schema()::regnamespace AND t.relkind = 'r'
		ORDER BY t.relname, i.relname`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	placed := 0
	for rows.Next() {
		var table, index, want, got string
		if err := rows.Scan(&table, &index, &want, &got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%s: Index %s liegt in %q, die Partition in %q", table, index, got, want)
		}
		if want != "" {
			placed++
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if placed == 0 {
		t.Fatal("kein Index in einer regionsgebundenen Partition gefunden")
	}
}

// Ein Index außerhalb der Region seiner Zeilen kostet bei jedem Schreiben den
// Weg dorthin und hält die indizierten Werte außer Landes.
func TestIndexInDerRegion(t *testing.T) {
	t.Parallel()
	regions := placementRegions(t)
	fresh, _ := regionTestDB(t, newTestStore(t), regions...)
	if !partitioniert(fresh) {
		t.Skip("Backend partitioniert nicht")
	}
	checkIndexPlacement(t, fresh)

	store := newTestStore(t)
	db, ctx := regionTestDB(t, store) // ohne Topologie: alles nach "local"
	firma := &GeoFirma{Name: "Vorher"}
	if err := Repo[GeoFirma](db).Insert(ctx, firma); err != nil {
		t.Fatal(err)
	}
	if err := Repo[GeoVertrag](db).Insert(ctx, &GeoVertrag{FirmaID: firma.ID, Nummer: "V-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := New[Ticket](db).Append(ctx, TicketOpened{Title: "Vorher"}); err != nil {
		t.Fatal(err)
	}
	db.Close()

	// Umbau zur ersten Region: die "local"-Zeilen landen in der DEFAULT-Partition.
	db1, _ := regionTestDB(t, store, regions[0])
	checkIndexPlacement(t, db1)
	db1.Close()

	// Eine zusätzliche Region und eine, die Zeilen aus der DEFAULT-Partition übernimmt.
	db2, _ := regionTestDB(t, store, regions[0], regions[1], Region("local", Placement(regions[1].placement)))
	for _, table := range []string{"geo_firma", "geo_vertrag", "ticket_events"} {
		if n, err := db2.countGeoRows(context.Background(), db2.q(), geoPartName(table, "local"), "local"); err != nil || n != 1 {
			t.Fatalf("%s: %d Zeilen in der local-Partition (%v)", table, n, err)
		}
	}
	checkIndexPlacement(t, db2)
	indexeVerlegen(t, db2, store, regions[0], regions[1], Region("local", Placement(regions[1].placement)))
}

// indexeVerlegen: liegen Partitions-Indizes in der Vorgabe, holt der Abgleich
// sie zurück, auch ein zweites Mal für denselben Index.
func indexeVerlegen(t *testing.T, db *DB, store func() Driver, regions ...RegionDecl) {
	t.Helper()
	const events = "ux_ticket_events_geo_seq"
	neuAnlegen(t, db, "ux_geo_firma_name",
		`CREATE UNIQUE INDEX "ux_geo_firma_name" ON "geo_firma" ("tenant_id", "name", "geo")`)
	neuAnlegen(t, db, events, `CREATE UNIQUE INDEX "`+events+`" ON "ticket_events" ("geo", "seq")`)
	got := indexHealth(t, db).Pending
	if !slices.Equal(slices.Sorted(slices.Values(got)), []string{"ux_geo_firma_name", "ux_ticket_events_geo_seq"}) {
		t.Fatalf("Pending: %v", got)
	}
	db.Close()

	db2, _ := regionTestDB(t, store, regions...)
	waitIndexes(t, db2)
	checkIndexPlacement(t, db2)

	var child string
	if err := db2.q().QueryRowContext(context.Background(), `
		SELECT c.relname FROM pg_inherits h
		JOIN pg_class c ON c.oid = h.inhrelid JOIN pg_class p ON p.oid = h.inhparent
		WHERE p.relname = ? AND p.relnamespace = current_schema()::regnamespace AND c.reltablespace <> 0
		LIMIT 1`, events).Scan(&child); err != nil {
		t.Fatalf("Teil von %s: %v", events, err)
	}
	mustExec(t, db2, `ALTER INDEX "`+child+`" SET TABLESPACE pg_default`)
	db2.Close()

	db3, _ := regionTestDB(t, store, regions...)
	waitIndexes(t, db3)
	checkIndexPlacement(t, db3)
}

// Die Teile eines Tauschs tragen den Hash des Index; ein zweiter Tausch weicht
// den Namen des ersten aus, lange Namen behalten Tabelle und Spalten.
func TestPartIndexName(t *testing.T) {
	t.Parallel()
	s := indexSpec{name: "ux_x_events_geo_seq", cols: []string{"geo", "seq"}}
	tail := "_" + indexHash(s.name)
	first := partIndexName("x_events_geo_na", s, map[string]indexState{})
	if first != "x_events_geo_na_geo_seq"+tail {
		t.Errorf("erster Name %q", first)
	}
	second := partIndexName("x_events_geo_na", s, map[string]indexState{first: {}})
	if second == first || !strings.HasSuffix(second, tail) {
		t.Errorf("zweiter Name %q", second)
	}
	long := strings.Repeat("l", 25) + "_events_geo_eu-"
	seen := map[string]bool{}
	for _, partition := range []string{long + "central", long + "southwest"} {
		got := partIndexName(partition, s, map[string]indexState{})
		if len(got) > pgMaxName || !strings.HasPrefix(got, partition[:20]) ||
			!strings.HasSuffix(got, "_geo_seq"+tail) || seen[got] {
			t.Errorf("%s: %q", partition, got)
		}
		seen[got] = true
	}
}
