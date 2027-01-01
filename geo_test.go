package orm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Die Tests laufen unverändert auf allen drei Backends: SQLite kollabiert
// die Regionen (die Deklaration bleibt gültig, nur ohne physische
// Wirkung), PG/YB partitionieren nativ. Was nur mit Partitionen prüfbar
// ist, hängt an partitioniert(db) — nicht am Backend-Namen.

func partitioniert(db *DB) bool { return db.dial.partitionClause() != "" }

// geoTestDB öffnet denselben Speicher mehrfach — so lässt sich eine
// zweite App-Generation mit erweiterter Topologie starten.
func geoTestDB(t *testing.T, store func() Driver, regions ...RegionDecl) (*DB, context.Context) {
	t.Helper()
	db, err := Open(store())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Ticket](db, EventSourced(), ticketEvents())
	Register[Note](db, CRUD())
	if len(regions) > 0 {
		Topology(db, regions...)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return db, WithTenant(context.Background(), SingleTenant)
}

type Note struct {
	ID   ID     `orm:"pk"`
	Text string `orm:"required"`
}

// TestGeoPartitionenWerdenNachgezogen bildet den gemeldeten Fall ab: eine
// Anlage läuft erst ohne Topologie, die Ereignisse landen in der
// DEFAULT-Partition. Danach werden Regionen deklariert — Migrate muss die
// Partitionen nachlegen UND die liegengebliebenen Zeilen mitnehmen.
func TestGeoPartitionenWerdenNachgezogen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)

	db, ctx := geoTestDB(t, store) // keine Topologie ⇒ alles nach 'local'
	tk := New[Ticket](db)
	if _, err := tk.Append(ctx, TicketOpened{Title: "vor der Topologie"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if _, err := tk.Append(ctx, NoteAdded{Note: "noch ohne Region"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if partitioniert(db) {
		parts, err := db.dial.geoPartitions(db.q(), "ticket_events")
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := parts[geoDefaultRegion]; !ok || len(parts) != 1 {
			t.Fatalf("vor der Topologie erwartet: nur die DEFAULT-Partition, ist: %v", parts)
		}
		if n, err := db.countGeoRows(bg, db.q(), "ticket_events_geo_default", "local"); err != nil || n != 2 {
			t.Fatalf("Zeilen in der DEFAULT-Partition = %d (%v)", n, err)
		}
	}
	db.Close()

	// Zweite Generation: dieselbe Anlage, jetzt mit drei Regionen. Die
	// Schema-Version bleibt gleich — der Abgleich darf davon nicht abhängen.
	db2, ctx2 := geoTestDB(t, store,
		Region("eu-central"), Region("eu-southwest"), Region("na"), Region("local"))

	if partitioniert(db2) {
		parts, err := db2.dial.geoPartitions(db2.q(), "ticket_events")
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range []string{"eu-central", "eu-southwest", "na", "local"} {
			if _, ok := parts[r]; !ok {
				t.Fatalf("Partition für Region %s fehlt nach Migrate: %v", r, parts)
			}
		}
		// Die zwei Altzeilen tragen geo='local' und müssen aus der
		// DEFAULT-Partition in die local-Partition umgezogen sein.
		if n, err := db2.countGeoRows(bg, db2.q(), "ticket_events_geo_default", "local"); err != nil || n != 0 {
			t.Fatalf("DEFAULT-Partition hält noch %d local-Zeilen (%v)", n, err)
		}
		if n, err := db2.countGeoRows(bg, db2.q(), "ticket_events_geo_local", "local"); err != nil || n != 2 {
			t.Fatalf("local-Partition hält %d Zeilen, erwartet 2 (%v)", n, err)
		}
	}

	// Entscheidend: die Ereignisse sind über den Umzug hinweg vollständig.
	loaded, err := Load[Ticket](ctx2, db2, tk.ID())
	if err != nil {
		t.Fatalf("Load nach Partitionsabgleich: %v", err)
	}
	if loaded.Title != "vor der Topologie" || len(loaded.Notes) != 1 {
		t.Fatalf("Aggregat nach Umzug: %+v", loaded)
	}
	if loaded.Version() != 2 {
		t.Fatalf("Version nach Umzug = %d, erwartet 2", loaded.Version())
	}
	// Und neue Regionen nehmen Schreibvorgänge an.
	tk2 := New[Ticket](db2)
	if _, err := tk2.Append(WithGeo(ctx2, "na"), TicketOpened{Title: "in na"}); err != nil {
		t.Fatalf("Append in neuer Region: %v", err)
	}
}

// TestMoveTenant prüft den Umzug eines Mandanten über alle Modelle:
// CRUD-Zeilen, Read-Model und Event-Log wandern mit, das Aggregat bleibt
// vollständig und die Geo-Sequenz der Zielregion bleibt kollisionsfrei.
func TestMoveTenant(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, _ := geoTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))

	umzugstenant, err := db.Tenants().Create(bg, TenantInfo{Name: "Umzug"})
	if err != nil {
		t.Fatal(err)
	}
	bleibt, err := db.Tenants().Create(bg, TenantInfo{Name: "Bleibt"})
	if err != nil {
		t.Fatal(err)
	}
	eu := WithGeo(WithTenant(bg, umzugstenant.ID), "eu-central")
	fremd := WithGeo(WithTenant(bg, bleibt.ID), "eu-central")

	// Der bleibende Mandant belegt in 'na' schon Geo-Sequenzen — der Umzug
	// darf nicht auf sie draufschreiben.
	vorbelegt := New[Ticket](db)
	if _, err := vorbelegt.Append(WithGeo(WithTenant(bg, bleibt.ID), "na"),
		TicketOpened{Title: "schon in na"}, NoteAdded{Note: "belegt seq 1+2"}); err != nil {
		t.Fatal(err)
	}

	tk := New[Ticket](db)
	if _, err := tk.Append(eu, TicketOpened{Title: "zieht um"}, NoteAdded{Note: "Kiste 1"}); err != nil {
		t.Fatal(err)
	}
	n := &Note{Text: "CRUD-Zeile"}
	if err := Repo[Note](db).Insert(eu, n); err != nil {
		t.Fatal(err)
	}
	nFremd := &Note{Text: "fremd"}
	if err := Repo[Note](db).Insert(fremd, nFremd); err != nil {
		t.Fatal(err)
	}
	if err := db.newRegionWorker("").processProjection(bg, db.reg.byName["Ticket"]); err != nil {
		t.Fatal(err)
	}

	if err := db.MoveTenant(bg, umzugstenant.ID, "na"); err != nil {
		t.Fatalf("MoveTenant: %v", err)
	}

	// Alles des Mandanten liegt jetzt in 'na' …
	for _, q := range []struct {
		tabelle  string
		erwartet int
	}{{"ticket_events", 2}, {"ticket", 1}, {"note", 1}} {
		var got int
		if err := db.q().QueryRowContext(bg, fmt.Sprintf(
			`SELECT COUNT(*) FROM %q WHERE tenant_id = ? AND geo = ?`, q.tabelle),
			umzugstenant.ID.String(), "na").Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != q.erwartet {
			t.Fatalf("%s: %d Zeilen in na, erwartet %d", q.tabelle, got, q.erwartet)
		}
		var rest int
		if err := db.q().QueryRowContext(bg, fmt.Sprintf(
			`SELECT COUNT(*) FROM %q WHERE tenant_id = ? AND geo <> ?`, q.tabelle),
			umzugstenant.ID.String(), "na").Scan(&rest); err != nil {
			t.Fatal(err)
		}
		if rest != 0 {
			t.Fatalf("%s: %d Zeilen sind in der Altregion liegengeblieben", q.tabelle, rest)
		}
	}
	// … der fremde Mandant nicht.
	var fremdGeo string
	if err := db.q().QueryRowContext(bg, `SELECT geo FROM note WHERE id = ?`, nFremd.ID.String()).Scan(&fremdGeo); err != nil {
		t.Fatal(err)
	}
	if fremdGeo != "eu-central" {
		t.Fatalf("fremder Mandant wurde mitgezogen: geo=%q", fremdGeo)
	}

	// Das Aggregat ist vollständig und weiter fortschreibbar.
	nach := WithTenant(bg, umzugstenant.ID)
	loaded, err := Load[Ticket](nach, db, tk.ID())
	if err != nil {
		t.Fatalf("Load nach MoveTenant: %v", err)
	}
	if loaded.Title != "zieht um" || len(loaded.Notes) != 1 {
		t.Fatalf("Aggregat nach MoveTenant: %+v", loaded)
	}
	// Das Geo im Context bleibt Pflicht (fail-closed); das Pinning schreibt
	// die Ereignisse anschließend ohnehin in die Heimat 'na'.
	if _, err := loaded.Append(WithGeo(nach, "eu-central"), NoteAdded{Note: "nach dem Umzug"}); err != nil {
		t.Fatalf("Append nach MoveTenant: %v", err)
	}

	// Geo-Sequenz in 'na' bleibt eindeutig und lückenlos.
	rows, err := db.q().QueryContext(bg, `SELECT seq FROM ticket_events WHERE geo = ? ORDER BY seq`, "na")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var seqs []int64
	for rows.Next() {
		var s int64
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, s)
	}
	if len(seqs) != 5 {
		t.Fatalf("seqs in na: %v, erwartet 5 Ereignisse", seqs)
	}
	for i, s := range seqs {
		if s != int64(i+1) {
			t.Fatalf("Geo-Sequenz in na nicht lückenlos: %v", seqs)
		}
	}

	// Wiederholbar: der zweite Aufruf findet nichts mehr zu tun.
	if err := db.MoveTenant(bg, umzugstenant.ID, "na"); err != nil {
		t.Fatalf("MoveTenant erneut: %v", err)
	}

	// Guards.
	if err := db.MoveTenant(bg, umzugstenant.ID, "mars"); !errors.Is(err, ErrRegionNotActive) {
		t.Fatalf("MoveTenant mars: %v", err)
	}
	if err := db.MoveTenant(bg, ID{}, "na"); !errors.Is(err, ErrNoTenant) {
		t.Fatalf("MoveTenant ohne Tenant: %v", err)
	}
}

// TestSetGeoAggregat: der Umzug eines einzelnen Datensatzes nimmt beim
// event-sourced Model den ganzen Event-Log mit — sonst risse das
// Geo-Pinning.
func TestSetGeoAggregat(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, ctx := geoTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))

	tk := New[Ticket](db)
	if _, err := tk.Append(WithGeo(ctx, "eu-central"),
		TicketOpened{Title: "Einzelumzug"}, NoteAdded{Note: "mitnehmen"}); err != nil {
		t.Fatal(err)
	}
	bleibt := New[Ticket](db)
	if _, err := bleibt.Append(WithGeo(ctx, "eu-central"), TicketOpened{Title: "bleibt"}); err != nil {
		t.Fatal(err)
	}
	if err := db.newRegionWorker("").processProjection(bg, db.reg.byName["Ticket"]); err != nil {
		t.Fatal(err)
	}

	if err := Repo[Ticket](db).SetGeo(ctx, tk.ID(), "na"); err != nil {
		t.Fatalf("SetGeo auf Aggregat: %v", err)
	}
	var geo string
	if err := db.q().QueryRowContext(bg, `SELECT geo FROM ticket WHERE id = ?`, tk.ID().String()).Scan(&geo); err != nil {
		t.Fatal(err)
	}
	if geo != "na" {
		t.Fatalf("Read-Model geo=%q", geo)
	}
	var inNa, inEu int
	if err := db.q().QueryRowContext(bg,
		`SELECT COUNT(*) FROM ticket_events WHERE aggregate_id = ? AND geo = ?`, tk.ID().String(), "na").Scan(&inNa); err != nil {
		t.Fatal(err)
	}
	if err := db.q().QueryRowContext(bg,
		`SELECT COUNT(*) FROM ticket_events WHERE aggregate_id = ? AND geo = ?`, tk.ID().String(), "eu-central").Scan(&inEu); err != nil {
		t.Fatal(err)
	}
	if inNa != 2 || inEu != 0 {
		t.Fatalf("Event-Log nach SetGeo: na=%d eu=%d", inNa, inEu)
	}

	// Das andere Aggregat bleibt, wo es war.
	if err := db.q().QueryRowContext(bg, `SELECT geo FROM ticket WHERE id = ?`, bleibt.ID().String()).Scan(&geo); err != nil {
		t.Fatal(err)
	}
	if geo != "eu-central" {
		t.Fatalf("fremdes Aggregat mitgezogen: geo=%q", geo)
	}

	// Geo-Pinning greift danach auf die neue Heimat: ein Append mit
	// abweichendem Context-Geo landet trotzdem in 'na'.
	loaded, err := Load[Ticket](ctx, db, tk.ID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := loaded.Append(WithGeo(ctx, "eu-central"), NoteAdded{Note: "folgt der Heimat"}); err != nil {
		t.Fatal(err)
	}
	if err := db.q().QueryRowContext(bg,
		`SELECT COUNT(*) FROM ticket_events WHERE aggregate_id = ? AND geo = ?`, tk.ID().String(), "na").Scan(&inNa); err != nil {
		t.Fatal(err)
	}
	if inNa != 3 {
		t.Fatalf("Geo-Pinning nach SetGeo: %d Ereignisse in na, erwartet 3", inNa)
	}
}

// TestSetGeoInTransaktion: der Umzug muss die laufende Transaktion
// benutzen. Eine eigene aufzumachen wäre auf SQLite (eine einzige
// Schreibverbindung) ein Deadlock und anderswo ein Schreibzugriff am
// Aufrufer vorbei — der Rollback unten würde ihn nicht zurücknehmen.
func TestSetGeoInTransaktion(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, ctx := geoTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))

	tk := New[Ticket](db)
	if _, err := tk.Append(WithGeo(ctx, "eu-central"), TicketOpened{Title: "in Tx"}); err != nil {
		t.Fatal(err)
	}

	gewollt := errors.New("Abbruch mit Absicht")
	err := db.Tx(ctx, func(tx Tx) error {
		if err := Repo[Ticket](tx).SetGeo(ctx, tk.ID(), "na"); err != nil {
			return err
		}
		return gewollt
	})
	if !errors.Is(err, gewollt) {
		t.Fatalf("Tx: %v", err)
	}
	// Rollback muss auch den Event-Log zurückgenommen haben.
	var geo string
	if err := db.q().QueryRowContext(bg,
		`SELECT geo FROM ticket_events WHERE aggregate_id = ?`, tk.ID().String()).Scan(&geo); err != nil {
		t.Fatal(err)
	}
	if geo != "eu-central" {
		t.Fatalf("Rollback hat den Umzug nicht zurückgenommen: geo=%q", geo)
	}
}

// TestPlacementMussExistieren: ORM++ legt keine Tablespaces an — ein
// deklariertes Placement, das es nicht gibt, muss Migrate stoppen statt
// stillschweigend ohne physische Wirkung durchzulaufen.
func TestPlacementMussExistieren(t *testing.T) {
	t.Parallel()
	db, err := Open(newTestStore(t)())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Ticket](db, EventSourced(), ticketEvents())
	Topology(db, Region("eu-central", Placement("ts_gibt_es_nicht")))

	err = db.Migrate(context.Background())
	if !partitioniert(db) {
		// SQLite kollabiert: die Deklaration bleibt gültig, ohne Wirkung.
		if err != nil {
			t.Fatalf("kollabiertes Backend darf am Placement nicht scheitern: %v", err)
		}
		return
	}
	if !errors.Is(err, ErrPlacementNotFound) {
		t.Fatalf("Migrate mit unbekanntem Placement: %v", err)
	}
	if !strings.Contains(err.Error(), "ts_gibt_es_nicht") {
		t.Fatalf("Fehler nennt den Tablespace nicht: %v", err)
	}
}

// TestRemoveRegion: eine Region verschwindet nicht stillschweigend,
// solange sie Daten hält.
func TestRemoveRegion(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	db, ctx := geoTestDB(t, store, Region("eu-central"), Region("na"))

	tk := New[Ticket](db)
	if _, err := tk.Append(WithGeo(ctx, "na"), TicketOpened{Title: "in na"}); err != nil {
		t.Fatal(err)
	}
	// Solange die Region deklariert ist, ist RemoveRegion die falsche
	// Reihenfolge — sonst legte der nächste Migrate sie sofort wieder an.
	if err := db.RemoveRegion(bg, "na"); err == nil || !strings.Contains(err.Error(), "Topology") {
		t.Fatalf("RemoveRegion bei deklarierter Region: %v", err)
	}
	db.Close()

	// Neue Generation ohne 'na': jetzt greift der Datenschutz.
	db2, _ := geoTestDB(t, store, Region("eu-central"))
	err := db2.RemoveRegion(bg, "na")
	if !errors.Is(err, ErrRegionHasData) {
		t.Fatalf("RemoveRegion mit Daten: %v", err)
	}
	if !strings.Contains(err.Error(), "ticket_events") {
		t.Fatalf("Fehler nennt die Tabelle nicht: %v", err)
	}

	// Nach dem Umzug der Daten geht es.
	if err := Repo[Ticket](db2).SetGeo(WithTenant(bg, SingleTenant), tk.ID(), "eu-central"); err != nil {
		t.Fatal(err)
	}
	if err := db2.RemoveRegion(bg, "na"); err != nil {
		t.Fatalf("RemoveRegion nach Umzug: %v", err)
	}
	var status string
	if err := db2.q().QueryRowContext(bg,
		`SELECT status FROM ormpp_geo_regions WHERE name = ?`, "na").Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "removed" {
		t.Fatalf("Registerstatus nach RemoveRegion: %q", status)
	}
	if partitioniert(db2) {
		parts, err := db2.dial.geoPartitions(db2.q(), "ticket_events")
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := parts["na"]; ok {
			t.Fatalf("Partition der Region na besteht weiter: %v", parts)
		}
	}
	db2.Close()

	// Wieder deklariert ist die Region wieder aktiv.
	db3, _ := geoTestDB(t, store, Region("eu-central"), Region("na"))
	if err := db3.q().QueryRowContext(bg,
		`SELECT status FROM ormpp_geo_regions WHERE name = ?`, "na").Scan(&status); err != nil || status != "active" {
		t.Fatalf("Registerstatus nach erneuter Deklaration: %q, %v", status, err)
	}
}

// placementRegions liest die Regionen samt Tablespace aus ORMPP_TEST_PLACEMENTS.
func placementRegions(t *testing.T) []RegionDecl {
	t.Helper()
	spec := os.Getenv("ORMPP_TEST_PLACEMENTS")
	if spec == "" {
		t.Skip("ORMPP_TEST_PLACEMENTS nicht gesetzt — braucht einen Cluster mit mehreren Platzierungen")
	}
	var regionen []RegionDecl
	for _, teil := range strings.Split(spec, ",") {
		r, ts, ok := strings.Cut(strings.TrimSpace(teil), "=")
		if !ok {
			t.Fatalf("ORMPP_TEST_PLACEMENTS: %q ist kein region=tablespace", teil)
		}
		regionen = append(regionen, Region(r, Placement(ts)))
	}
	if len(regionen) < 2 {
		t.Fatalf("mindestens zwei Platzierungen nötig, bekommen: %d", len(regionen))
	}
	return regionen
}

// TestGeoResidenzPhysisch ist der eigentliche Nachweis: er misst nicht den
// Spaltenwert, sondern wo die Tablets liegen. Er braucht einen echten
// Mehr-Knoten-Cluster mit mindestens zwei Platzierungen und zwei
// vorbereitete Tablespaces; die DSN nennt möglichst alle Knoten:
//
//	ORMPP_TEST_BACKEND=yugabyte ORMPP_TEST_DSN=… \
//	ORMPP_TEST_PLACEMENTS="eu-central=ts_eu_central,na=ts_na" go test -run TestGeoResidenzPhysisch
//
// Aufbau des Clusters und der Tablespaces: docker-compose.geo.yml.
func TestGeoResidenzPhysisch(t *testing.T) {
	t.Parallel()
	regionen := placementRegions(t)
	var namen []string
	for _, r := range regionen {
		namen = append(namen, r.name)
	}
	db, ctx := geoTestDB(t, newTestStore(t), regionen...)
	if !partitioniert(db) {
		t.Skip("Backend partitioniert nicht")
	}

	for _, r := range namen {
		tk := New[Ticket](db)
		if _, err := tk.Append(WithGeo(ctx, r), TicketOpened{Title: "residiert in " + r}); err != nil {
			t.Fatalf("Append in %s: %v", r, err)
		}
		// CRUD-Zeilen residieren genauso — Kernfähigkeit, nicht ES-Sonderfall.
		if err := Repo[Note](db).Insert(WithGeo(ctx, r), &Note{Text: "residiert in " + r}); err != nil {
			t.Fatalf("Insert in %s: %v", r, err)
		}
	}

	// 1. Die Partitionen hängen am deklarierten Tablespace — Event-Log
	// UND CRUD-Tabelle.
	for _, tbl := range []string{"ticket_events", "note"} {
		parts, err := db.dial.geoPartitions(db.q(), tbl)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range regionen {
			if parts[r.name] != r.placement {
				t.Fatalf("%s: Partition der Region %s liegt in %q, deklariert war %q", tbl, r.name, parts[r.name], r.placement)
			}
		}
	}

	// 2. Und der Tablespace hält die Tablets tatsächlich nur in seiner
	// Platzierung: Jeder Knoten zeigt in yb_local_tablets nur die Partitionen
	// der eigenen Region.
	gefunden, knoten := lokalePartitionen(t, db)
	for _, tbl := range []string{"ticket_events", "note"} {
		for _, r := range regionen {
			part, soll := geoPartName(tbl, r.name), tablespaceRegion(t, db, r.placement)
			for ist := range gefunden[part] {
				if ist != soll {
					t.Errorf("%s liegt auf einem Knoten in %s, erwartet %s", part, ist, soll)
				}
			}
			if knoten[soll] > 0 && !gefunden[part][soll] {
				t.Errorf("%s liegt auf keinem der %d Knoten in %s — nennt die DSN alle?", part, knoten[soll], soll)
			}
		}
	}
	t.Logf("Knoten je Region: %v, Partitionen: %v", knoten, gefunden)
}

// lokalePartitionen fragt jeden Knoten der DSN nach den Partitionen, die er im
// Schema des Tests hält: Partition → Regionen der Knoten, dazu Knoten je Region.
func lokalePartitionen(t *testing.T, db *DB) (gefunden map[string]map[string]bool, knoten map[string]int) {
	t.Helper()
	bg := context.Background()
	var schema string
	if err := db.q().QueryRowContext(bg, `SELECT current_schema()`).Scan(&schema); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgx.ParseConfig(os.Getenv("ORMPP_TEST_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	adressen := map[string]uint16{cfg.Host: cfg.Port}
	for _, f := range cfg.Fallbacks {
		adressen[f.Host] = f.Port
	}
	gefunden, knoten = map[string]map[string]bool{}, map[string]int{}
	for host, port := range adressen {
		einer := cfg.Copy()
		einer.Host, einer.Port = host, port
		einer.Fallbacks = slices.DeleteFunc(einer.Fallbacks, func(f *pgconn.FallbackConfig) bool { return f.Host != host })
		conn, err := pgx.ConnectConfig(bg, einer)
		if err != nil {
			t.Fatalf("%s: %v", host, err)
		}
		var region string
		var parts []string
		// Der Katalog führt auch gelöschte Tablets (TOMBSTONED) und fremde Schemata;
		// YugabyteDB 2024.2 kennt die Spalte state noch nicht.
		err = conn.QueryRow(bg, `SELECT yb_server_region(), COALESCE(array_agg(DISTINCT table_name)
				FILTER (WHERE namespace_name = current_database() AND ysql_schema_name = $1
					AND COALESCE(to_jsonb(t)->>'state', 'TABLET_DATA_READY') = 'TABLET_DATA_READY'), '{}')
			FROM yb_local_tablets t`, schema).Scan(&region, &parts)
		_ = conn.Close(bg)
		if err != nil {
			t.Fatalf("yb_local_tablets auf %s: %v", host, err)
		}
		knoten[region]++
		for _, p := range parts {
			if gefunden[p] == nil {
				gefunden[p] = map[string]bool{}
			}
			gefunden[p][region] = true
		}
	}
	return gefunden, knoten
}

// tablespaceRegion liest die Region aus der Platzierung eines Tablespace.
func tablespaceRegion(t *testing.T, db *DB, name string) string {
	t.Helper()
	var opt string
	if err := db.q().QueryRowContext(context.Background(),
		`SELECT array_to_string(spcoptions, ',') FROM pg_tablespace WHERE spcname = ?`, name).Scan(&opt); err != nil {
		t.Fatalf("Tablespace %s: %v", name, err)
	}
	m := regexp.MustCompile(`"region"\s*:\s*"([^"]+)"`).FindStringSubmatch(opt)
	if m == nil {
		t.Fatalf("Tablespace %s nennt keine Region: %s", name, opt)
	}
	return m[1]
}

// --- Geo-Residenz als Kernfähigkeit: CRUD-Tabellen ---

type GeoFirma struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"unique,required"`
}

type GeoVertrag struct {
	ID      ID     `orm:"pk"`
	FirmaID ID     `orm:"ref=GeoFirma,ondelete=cascade,required"`
	Nummer  string `orm:"required"`
}

type GeoRechnung struct {
	ID        ID `orm:"pk"`
	VertragID ID `orm:"ref=GeoVertrag,ondelete=cascade,required"`
}

type GeoKontakt struct {
	ID      ID  `orm:"pk"`
	FirmaID *ID `orm:"ref=GeoFirma,ondelete=setnull"`
}

type GeoAuditor struct {
	ID      ID `orm:"pk"`
	FirmaID ID `orm:"ref=GeoFirma"` // ondelete-Default: restrict
}

func geoCRUDTestDB(t *testing.T, store func() Driver, regions ...RegionDecl) (*DB, context.Context) {
	t.Helper()
	db, err := Open(store())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	Register[GeoFirma](db, CRUD())
	Register[GeoVertrag](db, CRUD())
	Register[GeoRechnung](db, CRUD())
	Register[GeoKontakt](db, CRUD())
	Register[GeoAuditor](db, CRUD())
	Register[Ticket](db, EventSourced(), ticketEvents())
	if len(regions) > 0 {
		Topology(db, regions...)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return db, WithTenant(context.Background(), SingleTenant)
}

// TestCRUDGeoPartitioniert: die Kernfähigkeit — CRUD-Zeilen liegen in der
// Partition ihrer Region, und die Constraint-Semantik (unique, ref,
// ondelete) bleibt über Partitionsgrenzen hinweg identisch zu vorher.
func TestCRUDGeoPartitioniert(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, ctx := geoCRUDTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))
	eu, na := WithGeo(ctx, "eu-central"), WithGeo(ctx, "na")

	fEU := &GeoFirma{Name: "ACME"}
	if err := Repo[GeoFirma](db).Insert(eu, fEU); err != nil {
		t.Fatal(err)
	}
	fNA := &GeoFirma{Name: "Globex"}
	if err := Repo[GeoFirma](db).Insert(na, fNA); err != nil {
		t.Fatal(err)
	}

	if partitioniert(db) {
		// Die Zeilen liegen physisch in den Partitionen ihrer Region.
		if n, err := db.countGeoRows(bg, db.q(), "geo_firma_geo_eu-central", "eu-central"); err != nil || n != 1 {
			t.Fatalf("eu-Partition: %d Zeilen (%v)", n, err)
		}
		if n, err := db.countGeoRows(bg, db.q(), "geo_firma_geo_na", "na"); err != nil || n != 1 {
			t.Fatalf("na-Partition: %d Zeilen (%v)", n, err)
		}
	}

	// Ohne Heimatregion (SingleTenant) prüft die Engine über alle Regionen.
	if err := Repo[GeoFirma](db).Insert(na, &GeoFirma{Name: "ACME"}); !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("Cross-Geo-Unique: %v", err)
	}
	dup := &GeoFirma{Name: "Globex"}
	dup.ID = NewID()
	if err := Repo[GeoFirma](db).Update(eu, &GeoFirma{ID: fEU.ID, Name: "Globex"}); !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("Cross-Geo-Unique bei Update: %v", err)
	}

	// Referenz auf eine partitionierte Tabelle: engine-geprüft.
	v := &GeoVertrag{FirmaID: fEU.ID, Nummer: "V-1"}
	if err := Repo[GeoVertrag](db).Insert(eu, v); err != nil {
		t.Fatal(err)
	}
	if err := Repo[GeoVertrag](db).Insert(eu, &GeoVertrag{FirmaID: NewID(), Nummer: "V-2"}); !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("Referenz auf fehlende Firma: %v", err)
	}

	// restrict blockiert, solange ein Auditor auf die Firma zeigt.
	a := &GeoAuditor{FirmaID: fEU.ID}
	if err := Repo[GeoAuditor](db).Insert(eu, a); err != nil {
		t.Fatal(err)
	}
	if err := Repo[GeoFirma](db).Delete(ctx, fEU.ID); !errors.Is(err, ErrReferenceInUse) {
		t.Fatalf("restrict: %v", err)
	}
	if err := Repo[GeoAuditor](db).Delete(ctx, a.ID); err != nil {
		t.Fatal(err)
	}

	// setnull + zweistufige Kaskade (Firma -> Vertrag -> Rechnung).
	k := &GeoKontakt{FirmaID: &fEU.ID}
	if err := Repo[GeoKontakt](db).Insert(eu, k); err != nil {
		t.Fatal(err)
	}
	re := &GeoRechnung{VertragID: v.ID}
	if err := Repo[GeoRechnung](db).Insert(eu, re); err != nil {
		t.Fatal(err)
	}
	if err := Repo[GeoFirma](db).Delete(ctx, fEU.ID); err != nil {
		t.Fatalf("Delete mit Emulation: %v", err)
	}
	if _, err := Repo[GeoVertrag](db).Get(ctx, v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Kaskade Stufe 1: %v", err)
	}
	if _, err := Repo[GeoRechnung](db).Get(ctx, re.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Kaskade Stufe 2: %v", err)
	}
	kNach, err := Repo[GeoKontakt](db).Get(ctx, k.ID)
	if err != nil {
		t.Fatalf("setnull-Kontakt weg: %v", err)
	}
	if kNach.FirmaID != nil {
		t.Fatalf("setnull: FirmaID = %v, erwartet nil", kNach.FirmaID)
	}
}

// TestUpsertNachUmzug: der Upsert findet einen umgezogenen Datensatz in
// seiner neuen Region — ein ON CONFLICT träfe nur das Context-Geo und
// legte ihn doppelt an.
func TestUpsertNachUmzug(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, ctx := geoCRUDTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))
	eu := WithGeo(ctx, "eu-central")

	f := &GeoFirma{Name: "Initech"}
	if err := Repo[GeoFirma](db).Upsert(eu, f); err != nil { // Insert-Zweig
		t.Fatal(err)
	}
	if err := Repo[GeoFirma](db).SetGeo(ctx, f.ID, "na"); err != nil {
		t.Fatal(err)
	}
	f.Name = "Initech GmbH"
	if err := Repo[GeoFirma](db).Upsert(eu, f); err != nil { // Update-Zweig, Context zeigt auf die ALTE Region
		t.Fatal(err)
	}
	var n int
	if err := db.q().QueryRowContext(bg, `SELECT COUNT(*) FROM geo_firma WHERE id = ?`, f.ID.String()).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("Upsert nach Umzug: %d Zeilen, erwartet 1", n)
	}
	var geo, name string
	if err := db.q().QueryRowContext(bg, `SELECT geo, name FROM geo_firma WHERE id = ?`, f.ID.String()).Scan(&geo, &name); err != nil {
		t.Fatal(err)
	}
	if geo != "na" || name != "Initech GmbH" {
		t.Fatalf("Upsert nach Umzug: geo=%q name=%q", geo, name)
	}
}

// TestBestandsUmbau bildet das Upgrade einer echten Anlage ab: die Tabellen
// entstanden vor der Topologie (bzw. vor dieser Version) unpartitioniert,
// Migrate überführt sie in die partitionierte Form — ohne Datenverlust,
// mit intakter Constraint-Semantik und wiederhergestellter Snapshot-Geo.
func TestBestandsUmbau(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)

	// Generation 1: ohne Topologie — auf PG/YB entstehen normale Tabellen.
	db1, ctx1 := geoCRUDTestDB(t, store)
	f := &GeoFirma{Name: "Legacy AG"}
	if err := Repo[GeoFirma](db1).Insert(ctx1, f); err != nil {
		t.Fatal(err)
	}
	v := &GeoVertrag{FirmaID: f.ID, Nummer: "V-alt"}
	if err := Repo[GeoVertrag](db1).Insert(ctx1, v); err != nil {
		t.Fatal(err)
	}
	tk := New[Ticket](db1)
	if _, err := tk.Append(ctx1, TicketOpened{Title: "Altbestand"}, NoteAdded{Note: "vor dem Umbau"}); err != nil {
		t.Fatal(err)
	}
	if err := db1.snapshotAggregate(bg, db1.reg.byName["Ticket"], tk.ID().String(), SingleTenant, ""); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	// Bestands-Form simulieren: Snapshots älterer Versionen hatten keine
	// geo-Spalte — Migrate muss sie ergänzen und aus dem Log füllen.
	if _, err := db1.q().ExecContext(bg, `ALTER TABLE "ticket_snapshots" DROP COLUMN "geo"`); err != nil {
		t.Fatalf("geo-Spalte entfernen: %v", err)
	}
	db1.Close()

	// Generation 2: Topologie deklariert — Migrate baut um.
	db2, ctx2 := geoCRUDTestDB(t, store, Region("local"), Region("na"))

	if partitioniert(db2) {
		for _, tbl := range []string{"geo_firma", "geo_vertrag", "ticket", "ticket_events_archive", "ticket_snapshots"} {
			kind, err := db2.dial.tableKind(db2.q(), tbl)
			if err != nil {
				t.Fatal(err)
			}
			if kind != 'p' {
				t.Fatalf("%s: relkind %q, erwartet 'p'", tbl, kind)
			}
		}
		// Keine Umbau-Reste.
		for _, tbl := range []string{"geo_firma_vorgeo", "ticket_snapshots_vorgeo"} {
			if kind, _ := db2.dial.tableKind(db2.q(), tbl); kind != 0 {
				t.Fatalf("Umbau-Rest %s existiert noch", tbl)
			}
		}
	}

	// Daten vollständig, Semantik intakt.
	fNach, err := Repo[GeoFirma](db2).Get(ctx2, f.ID)
	if err != nil || fNach.Name != "Legacy AG" {
		t.Fatalf("Firma nach Umbau: %+v (%v)", fNach, err)
	}
	if err := Repo[GeoFirma](db2).Insert(WithGeo(ctx2, "na"), &GeoFirma{Name: "Legacy AG"}); !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("Unique nach Umbau: %v", err)
	}
	loaded, err := Load[Ticket](ctx2, db2, tk.ID())
	if err != nil || loaded.Title != "Altbestand" || len(loaded.Notes) != 1 {
		t.Fatalf("Aggregat nach Umbau: %+v (%v)", loaded, err)
	}
	// Snapshot-Geo ergänzt und aus dem Event-Log gefüllt.
	var snGeo string
	if err := db2.q().QueryRowContext(bg,
		`SELECT geo FROM ticket_snapshots WHERE aggregate_id = ?`, tk.ID().String()).Scan(&snGeo); err != nil {
		t.Fatalf("Snapshot-Geo: %v", err)
	}
	if snGeo != "local" {
		t.Fatalf("Snapshot-Geo = %q, erwartet local", snGeo)
	}
	// Kaskade über die umgebauten (FK-freien) Tabellen.
	if err := Repo[GeoFirma](db2).Delete(ctx2, f.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := Repo[GeoVertrag](db2).Get(ctx2, v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Kaskade nach Umbau: %v", err)
	}
	// Und die neue Region nimmt Schreibvorgänge an.
	if err := Repo[GeoFirma](db2).Insert(WithGeo(ctx2, "na"), &GeoFirma{Name: "Neu GmbH"}); err != nil {
		t.Fatal(err)
	}
}

// TestSnapshotResidiertBeimAggregat: der Snapshot ist derselbe Zustand wie
// das Read-Model und trägt dessen Region — auch nach einem Umzug.
func TestSnapshotResidiertBeimAggregat(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, ctx := geoTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))

	tk := New[Ticket](db)
	if _, err := tk.Append(WithGeo(ctx, "eu-central"), TicketOpened{Title: "Snap"}); err != nil {
		t.Fatal(err)
	}
	m := db.reg.byName["Ticket"]
	if err := db.snapshotAggregate(bg, m, tk.ID().String(), SingleTenant, ""); err != nil {
		t.Fatal(err)
	}
	var geo string
	if err := db.q().QueryRowContext(bg,
		`SELECT geo FROM ticket_snapshots WHERE aggregate_id = ?`, tk.ID().String()).Scan(&geo); err != nil {
		t.Fatal(err)
	}
	if geo != "eu-central" {
		t.Fatalf("Snapshot-Geo = %q", geo)
	}

	if err := Repo[Ticket](db).SetGeo(ctx, tk.ID(), "na"); err != nil {
		t.Fatal(err)
	}
	if err := db.q().QueryRowContext(bg,
		`SELECT geo FROM ticket_snapshots WHERE aggregate_id = ?`, tk.ID().String()).Scan(&geo); err != nil {
		t.Fatal(err)
	}
	if geo != "na" {
		t.Fatalf("Snapshot-Geo nach SetGeo = %q, erwartet na", geo)
	}
	// Und der Snapshot bleibt nutzbar: Load läuft über Snapshot + Log.
	loaded, err := Load[Ticket](ctx, db, tk.ID())
	if err != nil || loaded.Title != "Snap" {
		t.Fatalf("Load nach Snapshot-Umzug: %+v (%v)", loaded, err)
	}
}

// TestUmzugVerliertKeineEreignisse sichert die Zusage, deren Bruch am
// teuersten wäre: ein Verbraucher, der die Ereignisse zum Zeitpunkt des
// Umzugs noch nicht gesehen hat, muss sie danach bekommen. Behielten die
// Ereignisse ihre seq, lägen sie in der Zielregion hinter einem Lesezeiger,
// der dort längst weiter ist — sie fielen lautlos aus jeder Projektion.
// Deshalb vergibt der Umzug am Ziel-Ende neue Nummern.
func TestUmzugVerliertKeineEreignisse(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, _ := geoTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))

	var mu sync.Mutex
	gesehen := map[string]bool{}
	OnEvent[Ticket](db, "ticket.*", func(_ context.Context, ce CloudEvent, _ Tx) error {
		mu.Lock()
		defer mu.Unlock()
		gesehen[ce.ID] = true
		return nil
	}, Named("umzug-view"))

	bleibt, err := db.Tenants().Create(bg, TenantInfo{Name: "Bleibt"})
	if err != nil {
		t.Fatal(err)
	}
	zieht, err := db.Tenants().Create(bg, TenantInfo{Name: "Zieht"})
	if err != nil {
		t.Fatal(err)
	}

	// Die Zielregion ist bereits belegt UND abgearbeitet: der Lesezeiger
	// dort steht am Ende.
	if _, err := New[Ticket](db).Append(WithGeo(WithTenant(bg, bleibt.ID), "na"),
		TicketOpened{Title: "schon da"}, NoteAdded{Note: "belegt seq 1+2"}); err != nil {
		t.Fatal(err)
	}
	db.newRegionWorker("").processOnce(bg)
	mu.Lock()
	vorher := len(gesehen)
	mu.Unlock()
	if vorher != 2 {
		t.Fatalf("Vorlauf: %d Zustellungen, erwartet 2", vorher)
	}

	// Diese beiden sieht der Verbraucher bewusst noch nicht.
	if _, err := New[Ticket](db).Append(WithGeo(WithTenant(bg, zieht.ID), "eu-central"),
		TicketOpened{Title: "zieht um"}, NoteAdded{Note: "ungelesen"}); err != nil {
		t.Fatal(err)
	}
	if err := db.MoveTenant(bg, zieht.ID, "na"); err != nil {
		t.Fatalf("MoveTenant: %v", err)
	}

	db.newRegionWorker("").processOnce(bg)
	mu.Lock()
	defer mu.Unlock()
	if len(gesehen) != 4 {
		t.Fatalf("nach dem Umzug %d verschiedene Ereignisse zugestellt, erwartet 4 — "+
			"umgezogene Ereignisse sind aus der Projektion gefallen", len(gesehen))
	}
}

// Lieferung ist ein Aggregat, dessen Apply sich anhalten lässt: So kommt ein
// Umzug genau zwischen Lesen und Schreiben eines Workers oder Appends.
type Lieferung struct {
	Aggregate

	Stationen int
}

type StationErreicht struct{ Ort string }

var lieferungBremse sync.Map // Aggregat-ID → func()

func (l *Lieferung) Apply(Event) error {
	if bremse, ok := lieferungBremse.LoadAndDelete(l.ID()); ok {
		bremse.(func())()
	}
	l.Stationen++
	return nil
}

// bremse hält das nächste Apply des Aggregats an, bis weiter gerufen wird.
func bremse(id ID) (angehalten <-chan struct{}, weiter func()) {
	da, los := make(chan struct{}), make(chan struct{})
	lieferungBremse.Store(id, func() {
		close(da)
		<-los
	})
	return da, sync.OnceFunc(func() { close(los) })
}

// umzugsDB führt Ticket (mit Snapshots) und Lieferung in zwei Regionen.
func umzugsDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(newTestStore(t)())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Ticket](db, EventSourced(), ticketEvents(), SnapshotEvery(2))
	Register[Lieferung](db, EventSourced(), Events(E[StationErreicht]("lieferung.station")))
	Topology(db, Region("eu-central"), Region("na"))
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return db
}

func neuerTenant(t *testing.T, db *DB, name string) ID {
	t.Helper()
	info, err := db.Tenants().Create(context.Background(), TenantInfo{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	return info.ID
}

func inRegion(tenant ID, geo string) context.Context {
	return WithGeo(WithTenant(context.Background(), tenant), geo)
}

// ticketMitNotiz legt ein Aggregat mit zwei Events an.
func ticketMitNotiz(t *testing.T, db *DB, ctx context.Context) *Ticket {
	t.Helper()
	tk := New[Ticket](db)
	if _, err := tk.Append(ctx, TicketOpened{Title: "zieht um"}, NoteAdded{Note: "Kiste 1"}); err != nil {
		t.Fatal(err)
	}
	return tk
}

// verlegeEreignisse führt nur den ersten Schritt eines Umzugs aus: So steht
// der Bestand da, wenn ein Umzug abbricht oder noch läuft.
func verlegeEreignisse(t *testing.T, db *DB, tenant ID, to string) {
	t.Helper()
	f := geoFilter{cond: `"tenant_id" = ?`, args: []any{tenant.String()}}
	if err := db.moveEvents(context.Background(), db, db.reg.byName["Ticket"], f, to); err != nil {
		t.Fatal(err)
	}
}

func projiziere(t *testing.T, db *DB, model string) {
	t.Helper()
	if err := db.newRegionWorker("").processProjection(context.Background(), db.reg.byName[model]); err != nil {
		t.Fatal(err)
	}
}

// zeilen liefert geo und aggregate_seq aller Zeilen, die eine Tabelle zu
// einem Aggregat führt.
func zeilen(t *testing.T, db *DB, table, column string, id ID) []string {
	t.Helper()
	rows, err := db.q().QueryContext(context.Background(), fmt.Sprintf(
		`SELECT geo, aggregate_seq FROM %q WHERE %q = ? ORDER BY geo, aggregate_seq`, table, column), id.String())
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var geo string
		var seq int64
		if err := rows.Scan(&geo, &seq); err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%s/%d", geo, seq))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func erwarteZeilen(t *testing.T, db *DB, table, column string, id ID, erwartet ...string) {
	t.Helper()
	if ist := zeilen(t, db, table, column, id); !slices.Equal(ist, erwartet) {
		t.Errorf("%s: %v, erwartet %v", table, ist, erwartet)
	}
}

// TestUmzugNebenProjektionImZiel: Sobald Events am Ziel liegen, projiziert
// der Worker dort, und Append schreibt dort. Der Umzug trifft dann beim
// Read-Model auf eine vorhandene Zeile; übrig bleibt die neuere.
func TestUmzugNebenProjektionImZiel(t *testing.T) {
	t.Parallel()
	staende := []struct {
		name    string
		version int64
		vorher  func(t *testing.T, db *DB, tenant ID, tk *Ticket)
	}{
		{"Ziel gleich alt", 2, func(t *testing.T, db *DB, tenant ID, _ *Ticket) {
			verlegeEreignisse(t, db, tenant, "na")
			projiziere(t, db, "Ticket")
		}},
		{"Ziel älter", 2, func(t *testing.T, db *DB, _ ID, tk *Ticket) {
			// Nur das erste Event ist schon drüben.
			if _, err := db.q().ExecContext(context.Background(),
				`UPDATE ticket_events SET geo = 'na' WHERE aggregate_id = ? AND aggregate_seq = 1`, tk.ID().String()); err != nil {
				t.Fatal(err)
			}
			projiziere(t, db, "Ticket")
		}},
		{"Ziel neuer", 3, func(t *testing.T, db *DB, tenant ID, tk *Ticket) {
			verlegeEreignisse(t, db, tenant, "na")
			if _, err := tk.Append(inRegion(tenant, "eu-central"), NoteAdded{Note: "schon drüben"}); err != nil {
				t.Fatal(err)
			}
		}},
	}
	wege := []struct {
		name  string
		umzug func(db *DB, tenant ID, tk *Ticket) error
	}{
		{"MoveTenant", func(db *DB, tenant ID, _ *Ticket) error {
			return db.MoveTenant(context.Background(), tenant, "na")
		}},
		{"SetGeo", func(db *DB, tenant ID, tk *Ticket) error {
			return Repo[Ticket](db).SetGeo(WithTenant(context.Background(), tenant), tk.ID(), "na")
		}},
	}
	for _, stand := range staende {
		for _, weg := range wege {
			t.Run(stand.name+"/"+weg.name, func(t *testing.T) {
				t.Parallel()
				db := umzugsDB(t)
				tenant := neuerTenant(t, db, "Zieht")
				tk := ticketMitNotiz(t, db, inRegion(tenant, "eu-central"))
				stand.vorher(t, db, tenant, tk)

				if err := weg.umzug(db, tenant, tk); err != nil {
					t.Fatalf("Umzug: %v", err)
				}

				erwarteZeilen(t, db, "ticket", "id", tk.ID(), fmt.Sprintf("na/%d", stand.version))
				geladen, err := Load[Ticket](inRegion(tenant, "na"), db, tk.ID())
				if err != nil {
					t.Fatal(err)
				}
				if geladen.Version() != stand.version || len(geladen.Notes) != int(stand.version)-1 {
					t.Errorf("Aggregat nach Umzug: Version %d, Notizen %v", geladen.Version(), geladen.Notes)
				}
			})
		}
	}
}

// TestUmzugNebenSnapshotImZiel: Auch Snapshots entstehen am Ziel, bevor der
// Umzug die alten verlegt.
func TestUmzugNebenSnapshotImZiel(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := umzugsDB(t)
	tenant := neuerTenant(t, db, "Zieht")
	tk := ticketMitNotiz(t, db, inRegion(tenant, "eu-central"))
	m := db.reg.byName["Ticket"]
	if err := db.maybeSnapshot(bg, m, "eu-central"); err != nil {
		t.Fatal(err)
	}
	verlegeEreignisse(t, db, tenant, "na")
	if err := db.maybeSnapshot(bg, m, "na"); err != nil {
		t.Fatal(err)
	}

	if err := db.MoveTenant(bg, tenant, "na"); err != nil {
		t.Fatalf("MoveTenant: %v", err)
	}
	erwarteZeilen(t, db, "ticket_snapshots", "aggregate_id", tk.ID(), "na/2")
}

// TestUmzugWartetAufZeileAmZiel: Die Zeile am Ziel entsteht in einer noch
// offenen Transaktion — das Aufräumen sieht sie nicht, das Verlegen trifft sie.
func TestUmzugWartetAufZeileAmZiel(t *testing.T) {
	t.Parallel()
	db := umzugsDB(t)
	if !partitioniert(db) {
		t.Skip("braucht Partitionen: nur dort kann es zwei Zeilen je Aggregat geben")
	}
	tenant := neuerTenant(t, db, "Zieht")
	tk := ticketMitNotiz(t, db, inRegion(tenant, "eu-central"))
	verlegeEreignisse(t, db, tenant, "na")

	worker, err := db.sql.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = worker.Rollback() }()
	if _, err := worker.Exec(`INSERT INTO ticket (id, title, status, notes, tenant_id, geo, aggregate_seq)
		SELECT id, title, status, notes, tenant_id, 'na', 1 FROM ticket WHERE id = $1`, tk.ID().String()); err != nil {
		t.Fatal(err)
	}
	fertig := make(chan error, 1)
	go func() { fertig <- db.MoveTenant(context.Background(), tenant, "na") }()
	time.Sleep(500 * time.Millisecond)
	if err := worker.Commit(); err != nil {
		t.Fatal(err)
	}

	if err := <-fertig; err != nil {
		t.Fatalf("MoveTenant: %v", err)
	}
	erwarteZeilen(t, db, "ticket", "id", tk.ID(), "na/2")
}

// TestUmzugZwischenLesenUndSchreiben: Worker und Append haben ihre Region
// schon bestimmt, wenn der Umzug durchläuft. Keiner darf danach in die alte
// Region schreiben.
func TestUmzugZwischenLesenUndSchreiben(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	schreiber := []struct {
		name     string
		version  int
		schreibe func(db *DB, ctx context.Context, l *Lieferung) error
	}{
		{"Worker", 1, func(db *DB, _ context.Context, l *Lieferung) error {
			// Aktuelle Zeilen faltet der Worker nicht: erst veralten lassen.
			if _, err := db.q().ExecContext(bg,
				`UPDATE lieferung SET aggregate_seq = 0 WHERE id = ?`, l.ID().String()); err != nil {
				return err
			}
			return db.newRegionWorker("").processProjection(bg, db.reg.byName["Lieferung"])
		}},
		{"Append", 2, func(_ *DB, ctx context.Context, l *Lieferung) error {
			_, err := l.Append(ctx, StationErreicht{Ort: "Hafen"})
			return err
		}},
	}
	for _, s := range schreiber {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			db := umzugsDB(t)
			if !partitioniert(db) {
				t.Skip("braucht Partitionen: SQLite hat nur einen Schreiber")
			}
			tenant := neuerTenant(t, db, "Zieht")
			eu := inRegion(tenant, "eu-central")
			l := New[Lieferung](db)
			if _, err := l.Append(eu, StationErreicht{Ort: "Lager"}); err != nil {
				t.Fatal(err)
			}

			angehalten, weiter := bremse(l.ID())
			defer weiter()
			fertig := make(chan error, 1)
			go func() { fertig <- s.schreibe(db, eu, l) }()
			<-angehalten
			if err := db.MoveTenant(bg, tenant, "na"); err != nil {
				t.Fatalf("MoveTenant: %v", err)
			}
			weiter()
			if err := <-fertig; err != nil {
				t.Fatalf("%s: %v", s.name, err)
			}

			var alt int
			if err := db.q().QueryRowContext(bg, `SELECT COUNT(*) FROM lieferung_events WHERE geo = 'eu-central'`).Scan(&alt); err != nil {
				t.Fatal(err)
			}
			if alt != 0 {
				t.Errorf("%d Events in der alten Region", alt)
			}
			erwarteZeilen(t, db, "lieferung", "id", l.ID(), fmt.Sprintf("na/%d", s.version))
		})
	}
}

// TestUmzugSenktLesezeiger: Zieht der Mandant mit den jüngsten Events weg,
// vergibt die alte Region deren Nummern neu. Ein Lesezeiger darüber
// übersprünge die nächsten Events der Bleibenden.
func TestUmzugSenktLesezeiger(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	wege := []struct {
		name  string
		umzug func(db *DB, tenant ID, tk *Ticket) error
	}{
		{"MoveTenant", func(db *DB, tenant ID, _ *Ticket) error { return db.MoveTenant(bg, tenant, "na") }},
		{"SetGeo", func(db *DB, tenant ID, tk *Ticket) error {
			return Repo[Ticket](db).SetGeo(WithTenant(bg, tenant), tk.ID(), "na")
		}},
	}
	for _, weg := range wege {
		t.Run(weg.name, func(t *testing.T) {
			t.Parallel()
			db := umzugsDB(t)
			var gesehen sync.Map
			OnEvent[Ticket](db, "ticket.*", func(_ context.Context, ce CloudEvent, _ Tx) error {
				gesehen.Store(ce.Subject, true)
				return nil
			}, Named("zeiger-view"))
			bleibt := inRegion(neuerTenant(t, db, "Bleibt"), "eu-central")
			zieht := neuerTenant(t, db, "Zieht")
			ticketMitNotiz(t, db, bleibt)
			tk := ticketMitNotiz(t, db, inRegion(zieht, "eu-central"))
			db.newRegionWorker("").processOnce(bg)

			if err := weg.umzug(db, zieht, tk); err != nil {
				t.Fatalf("Umzug: %v", err)
			}
			neu := ticketMitNotiz(t, db, bleibt)
			db.newRegionWorker("").processOnce(bg)

			if _, ok := gesehen.Load(neu.ID().String()); !ok {
				t.Error("der Reaktor hat das neue Aggregat der alten Region übersprungen")
			}
		})
	}
}

// bestand ist ein Aggregat, das während der Umzüge weiter beschrieben wird.
type bestand struct {
	tenant ID
	id     ID
	table  string
	events int64
}

// anhaengenInTx lädt und schreibt in einer eigenen Transaktion. Die Region
// des Aggregats kennt der Aufrufer während eines Umzugs nicht.
func anhaengenInTx(db *DB, tenant, id ID) error {
	return db.Tx(context.Background(), func(tx Tx) error {
		for _, geo := range []string{"eu-central", "na"} {
			ctx := inRegion(tenant, geo)
			tk, err := Load[Ticket](ctx, tx, id)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			_, err = tk.Append(ctx, NoteAdded{Note: "in Tx"})
			return err
		}
		return ErrNotFound
	})
}

// appender liefert für ein neues Aggregat eine Funktion, die je Aufruf ein
// Event anhängt.
func appender(t *testing.T, db *DB, tenant ID, nr int) (*bestand, func() error) {
	t.Helper()
	ctx := inRegion(tenant, "eu-central")
	if nr%3 == 0 {
		l := New[Lieferung](db)
		if _, err := l.Append(ctx, StationErreicht{Ort: "Lager"}); err != nil {
			t.Fatal(err)
		}
		return &bestand{tenant, l.ID(), "lieferung", 1}, func() error {
			_, err := l.Append(ctx, StationErreicht{Ort: "Hafen"})
			return err
		}
	}
	tk := ticketMitNotiz(t, db, ctx)
	b := &bestand{tenant, tk.ID(), "ticket", 2}
	if nr%3 == 1 {
		return b, func() error { return anhaengenInTx(db, tenant, tk.ID()) }
	}
	return b, func() error {
		_, err := tk.Append(ctx, NoteAdded{Note: "direkt"})
		return err
	}
}

// TestUmzugNebenWorkernUndAppends: Mandanten ziehen mehrfach gegenläufig um,
// während Worker laufen und weiter geschrieben wird.
func TestUmzugNebenWorkernUndAppends(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := umzugsDB(t)
	db.aggregateTimeout = time.Minute // hier geht es um Umzüge, nicht um das Tempo des Rechners
	db.moveBatch = 5                  // die Tickets jedes Mandanten ziehen in mehreren Stapeln um
	var gesehen sync.Map
	merke := func(_ context.Context, ce CloudEvent, _ Tx) error {
		gesehen.Store(ce.ID, true)
		return nil
	}
	OnEvent[Ticket](db, "ticket.*", merke, Named("ticket-view"))
	OnEvent[Lieferung](db, "lieferung.*", merke, Named("lieferung-view"))
	zieht, gegen, bleibt := neuerTenant(t, db, "Zieht"), neuerTenant(t, db, "Gegen"), neuerTenant(t, db, "Bleibt")

	var bestaende []*bestand
	var schreiber []func() error
	for _, tenant := range []ID{zieht, gegen, bleibt} {
		for nr := range 3 {
			b, schreibe := appender(t, db, tenant, nr)
			bestaende, schreiber = append(bestaende, b), append(schreiber, schreibe)
		}
	}
	if err := db.StartWorkers(bg); err != nil {
		t.Fatal(err)
	}

	// Je Runde schreibt jedes Aggregat gleich oft, nebenbei laufen die Umzüge.
	// So wächst der Bestand nicht mit der Dauer eines Umzugs.
	runde := func(wg *sync.WaitGroup) {
		for i, schreibe := range schreiber {
			b := bestaende[i]
			wg.Go(func() {
				for range 2 {
					time.Sleep(10 * time.Millisecond) // der Umzug hat dann begonnen
					switch err := schreibe(); {
					case err == nil:
						b.events++
					case errors.Is(err, ErrVersionConflict), errors.Is(err, ErrNotFound):
						// In der eigenen Tx zwischen Laden und Schreiben umgezogen.
					default:
						t.Errorf("Append: %v", err)
						return
					}
				}
			})
		}
	}
	stopp := make(chan struct{})
	var wg, wartung sync.WaitGroup
	// Snapshots und Archiv ohne die Drossel der Worker.
	wartung.Go(func() {
		for {
			for _, region := range []string{"eu-central", "na"} {
				select {
				case <-stopp:
					return
				default:
				}
				m := db.reg.byName["Ticket"]
				if err := errors.Join(db.maybeSnapshot(bg, m, region), db.maybeArchive(bg, m, region)); err != nil && !isRetryable(err) {
					t.Errorf("Snapshot/Archiv: %v", err)
					return
				}
			}
			time.Sleep(10 * time.Millisecond) // SQLite hat nur einen Schreiber
		}
	})

	ziele := []string{"na", "eu-central", "na", "eu-central", "na"}
	var andersherum string
	runde(&wg) // Vorlauf
	wg.Wait()
	for i, ziel := range ziele {
		andersherum = []string{"eu-central", "na"}[i%2]
		runde(&wg)
		for tenant, nach := range map[ID]string{zieht: ziel, gegen: andersherum} {
			wg.Go(func() {
				if err := db.MoveTenant(bg, tenant, nach); err != nil {
					t.Errorf("MoveTenant nach %s: %v", nach, err)
				}
			})
		}
		wg.Wait()
	}
	runde(&wg) // Nachlauf: Was nach dem letzten Umzug entsteht, liegt am Ziel.
	wg.Wait()
	close(stopp)
	wartung.Wait()

	regionen := map[ID]string{zieht: ziele[len(ziele)-1], gegen: andersherum, bleibt: "eu-central"}
	for _, b := range bestaende {
		geo := regionen[b.tenant]
		erwarteZeilen(t, db, b.table, "id", b.id, fmt.Sprintf("%s/%d", geo, b.events))
		for _, table := range []string{b.table + "_events", b.table + "_events_archive", b.table + "_snapshots"} {
			for _, z := range zeilen(t, db, table, "aggregate_id", b.id) {
				if !strings.HasPrefix(z, geo+"/") {
					t.Errorf("%s: Zeile %s außerhalb von %s", table, z, geo)
				}
			}
		}
		var events, verschieden int64
		if err := db.q().QueryRowContext(bg, fmt.Sprintf(`SELECT COUNT(*), COUNT(DISTINCT aggregate_seq) FROM
			(SELECT aggregate_seq FROM %[1]s_events WHERE aggregate_id = ?
			 UNION ALL SELECT aggregate_seq FROM %[1]s_events_archive WHERE aggregate_id = ?) e`, b.table),
			b.id.String(), b.id.String()).Scan(&events, &verschieden); err != nil {
			t.Fatal(err)
		}
		if events != b.events || verschieden != b.events {
			t.Errorf("%s: %d Events, %d verschiedene, erwartet %d", b.table, events, verschieden, b.events)
		}
	}
	erwarteZugestellt(t, db, &gesehen)
}

// erwarteZugestellt wartet, bis die Reaktoren jedes Event der Logs kennen.
func erwarteZugestellt(t *testing.T, db *DB, gesehen *sync.Map) {
	t.Helper()
	ids, err := queryStrings(context.Background(), db.q(),
		`SELECT event_id FROM ticket_events UNION ALL SELECT event_id FROM lieferung_events`, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Die Frist gilt je Fortschritt: Unter Last braucht das Zustellen länger.
	fehlten, frist := len(ids)+1, time.Time{}
	for {
		fehlen := 0
		for _, id := range ids {
			if _, ok := gesehen.Load(id); !ok {
				fehlen++
			}
		}
		if fehlen == 0 {
			return
		}
		if fehlen < fehlten {
			fehlten, frist = fehlen, time.Now().Add(45*time.Second)
		}
		if time.Now().After(frist) {
			t.Errorf("%d von %d Events nie zugestellt", fehlen, len(ids))
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestUmzugWaehrendDesErstenStapels: Ein Reaktor, der in der Region noch nie
// etwas verarbeitet hat, führt dort noch keinen Lesezeiger. Auch er darf
// seinen Stand nach dem Umzug nicht über das Ende des Logs setzen.
func TestUmzugWaehrendDesErstenStapels(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := umzugsDB(t)
	if !partitioniert(db) {
		t.Skip("braucht Partitionen: SQLite hat nur einen Schreiber")
	}
	var gesehen sync.Map
	angehalten, los := make(chan struct{}), make(chan struct{})
	halt := sync.OnceFunc(func() {
		close(angehalten)
		<-los
	})
	OnEvent[Ticket](db, "ticket.*", func(_ context.Context, ce CloudEvent, _ Tx) error {
		halt()
		gesehen.Store(ce.ID, true)
		return nil
	}, Named("erster-stapel"))
	zieht := neuerTenant(t, db, "Zieht")
	bleibt := inRegion(neuerTenant(t, db, "Bleibt"), "eu-central")
	ticketMitNotiz(t, db, inRegion(zieht, "eu-central"))

	fertig := make(chan struct{})
	go func() {
		defer close(fertig)
		db.newRegionWorker("").processOnce(bg)
	}()
	<-angehalten
	if err := db.MoveTenant(bg, zieht, "na"); err != nil {
		t.Errorf("MoveTenant: %v", err)
	}
	close(los)
	<-fertig

	neu := ticketMitNotiz(t, db, bleibt)
	db.newRegionWorker("").processOnce(bg)
	var erstes string
	if err := db.q().QueryRowContext(bg,
		`SELECT event_id FROM ticket_events WHERE aggregate_id = ? AND aggregate_seq = 1`, neu.ID().String()).Scan(&erstes); err != nil {
		t.Fatal(err)
	}
	if _, ok := gesehen.Load(erstes); !ok {
		t.Error("der Reaktor hat das erste neue Event der alten Region übersprungen")
	}
}

// TestUmzugNummeriertDasArchivNeu: Reaktoren lesen Hot-Log und Archiv
// gemeinsam. Behielten archivierte Events ihre alte seq, spränge der
// Lesezeiger der Zielregion über die Events mit kleinerer Nummer.
func TestUmzugNummeriertDasArchivNeu(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := umzugsDB(t)
	var gesehen sync.Map
	OnEvent[Ticket](db, "ticket.*", func(_ context.Context, ce CloudEvent, _ Tx) error {
		gesehen.Store(ce.ID, true)
		return nil
	}, Named("archiv-view"))
	m := db.reg.byName["Ticket"]
	bleibt := inRegion(neuerTenant(t, db, "Bleibt"), "eu-central")
	zieht := neuerTenant(t, db, "Zieht")
	// Die Events des Ziehenden bekommen in der alten Region hohe Nummern.
	for range 3 {
		ticketMitNotiz(t, db, bleibt)
	}
	tk := ticketMitNotiz(t, db, inRegion(zieht, "eu-central"))
	for range 2 { // zwei Snapshots, danach wandert der Anfang ins Archiv
		if err := db.maybeSnapshot(bg, m, "eu-central"); err != nil {
			t.Fatal(err)
		}
		if _, err := tk.Append(inRegion(zieht, "eu-central"), NoteAdded{Note: "n"}, NoteAdded{Note: "m"}); err != nil {
			t.Fatal(err)
		}
	}
	projiziere(t, db, "Ticket")
	if err := errors.Join(db.maybeSnapshot(bg, m, "eu-central"), db.maybeArchive(bg, m, "eu-central")); err != nil {
		t.Fatal(err)
	}
	if len(zeilen(t, db, "ticket_events_archive", "aggregate_id", tk.ID())) == 0 {
		t.Fatal("Vorlauf: nichts archiviert")
	}

	if err := db.MoveTenant(bg, zieht, "na"); err != nil {
		t.Fatalf("MoveTenant: %v", err)
	}
	db.newRegionWorker("").processOnce(bg) // der Reaktor liest die neue Region
	if _, err := tk.Append(inRegion(zieht, "na"), NoteAdded{Note: "in na"}); err != nil {
		t.Fatal(err)
	}
	db.newRegionWorker("").processOnce(bg)

	ids, err := queryStrings(bg, db.q(), `SELECT event_id FROM ticket_events WHERE aggregate_id = ?
		UNION ALL SELECT event_id FROM ticket_events_archive WHERE aggregate_id = ?`,
		[]any{tk.ID().String(), tk.ID().String()})
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 7 {
		t.Fatalf("%d Events, erwartet 7", len(ids))
	}
	for _, id := range ids {
		if _, ok := gesehen.Load(id); !ok {
			t.Errorf("Event %s nie zugestellt", id)
		}
	}
}
