package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// Übernimmt eine Region ihre Zeilen aus der DEFAULT-Partition, warten die
// Schreibzugriffe, und keine Zeile geht dabei verloren.

var nurEuCentral = []RegionDecl{Region("eu-central")}

// vorRegionNa: "na" ist noch nicht deklariert, ihre Zeilen liegen in DEFAULT.
func vorRegionNa(t *testing.T, store func() Driver) (*DB, context.Context, *GeoFirma, *Ticket) {
	t.Helper()
	db, ctx := regionTestDB(t, store, nurEuCentral...)
	if !partitioniert(db) {
		t.Skip("braucht Partitionen")
	}
	db.regions["na"] = true // wie eine Instanz, die die Region schon kennt
	f := &GeoFirma{Name: "Ankunft"}
	mussOk(t, Repo[GeoFirma](db).Insert(WithGeo(ctx, "na"), f))
	tk := New[Ticket](db)
	_, err := tk.Append(WithGeo(ctx, "na"), TicketOpened{Title: "schon da"}, NoteAdded{Note: "eins"})
	mussOk(t, err)
	return db, ctx, f, tk
}

func TestUebernahmeLaesstSchreibzugriffeWarten(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	alt, ctx, f, tk := vorRegionNa(t, store)
	na := WithGeo(ctx, "na")

	db := umbauDB(t, store)
	geschrieben := make(chan error, 2)
	fertig := make(chan struct{})
	schreibt := map[string]bool{}
	angeschlossen := func(table string) bool {
		have, err := alt.dial.geoPartitions(alt.q(), table)
		mussOk(t, err)
		_, ok := have["na"]
		return ok
	}
	db.afterCopyBatch = func() error {
		// Reihenfolge der Übernahme: ticket, ticket_events, geo_firma.
		var welche string
		var op func() error
		switch {
		case !schreibt["ticket"] && angeschlossen("ticket_snapshots") && !angeschlossen("ticket_events"):
			welche, op = "ticket", func() error {
				_, err := tk.Append(na, NoteAdded{Note: "während der Übernahme"})
				return err
			}
		case !schreibt["firma"] && angeschlossen("ticket_events") && !angeschlossen("geo_firma"):
			welche, op = "firma", func() error { return Repo[GeoFirma](alt).Delete(na, f.ID) }
		default:
			return nil
		}
		schreibt[welche] = true
		versucht := make(chan struct{})
		go func() { geschrieben <- bisDurch(t, db, fertig, versucht, op) }()
		wartetAufSperre(alt, versucht)
		return nil
	}
	mussOk(t, db.Migrate(bg))
	close(fertig)
	if len(schreibt) != 2 {
		t.Fatalf("nicht während beider Übernahmen geschrieben: %v", schreibt)
	}
	for range len(schreibt) {
		mussOk(t, <-geschrieben)
	}

	if _, err := Repo[GeoFirma](db).Get(na, f.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("das Löschen während der Übernahme ging ins Leere: %v", err)
	}
	geladen, err := Load[Ticket](na, db, tk.ID())
	mussOk(t, err)
	if geladen.Version() != 3 || len(geladen.Notes) != 2 {
		t.Errorf("Aggregat: Version %d, Notizen %v", geladen.Version(), geladen.Notes)
	}
}

func TestUebernahmeAbbruchLaesstDieZeilenStehen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	alt, ctx, f, _ := vorRegionNa(t, store)

	db := umbauDB(t, store)
	db.afterCopyBatch = func() error { return errors.New("Abbruch beim Umhängen") }
	if err := db.Migrate(bg); err == nil {
		t.Fatal("Migrate trotz Abbruch erfolgreich")
	}
	if _, err := Repo[GeoFirma](alt).Get(WithGeo(ctx, "na"), f.ID); err != nil {
		t.Fatalf("Zeile nach dem Abbruch nicht da: %v", err)
	}
	neu := umbauDB(t, store)
	mussOk(t, neu.Migrate(bg))
	if _, err := Repo[GeoFirma](neu).Get(WithGeo(ctx, "na"), f.ID); err != nil {
		t.Fatalf("Zeile nach der Übernahme: %v", err)
	}
}

// Ältere Versionen ließen nach einem Abbruch eine nicht angeschlossene Partition
// mit den schon umgehängten Zeilen zurück.
func liegengeblieben(t *testing.T, db *DB) {
	t.Helper()
	mustExec(t, db, `CREATE TABLE geo_firma_geo_na (LIKE geo_firma INCLUDING DEFAULTS)`)
	mustExec(t, db, `WITH moved AS (DELETE FROM geo_firma_geo_default WHERE geo = 'na' RETURNING *)
		INSERT INTO geo_firma_geo_na SELECT * FROM moved`)
}

func TestLiegengebliebenePartitionKommtZurueck(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt, ctx, f, _ := vorRegionNa(t, store)
	liegengeblieben(t, alt)
	alt.Close()

	db := umbauDB(t, store)
	mussOk(t, db.Migrate(context.Background()))
	if _, err := Repo[GeoFirma](db).Get(WithGeo(ctx, "na"), f.ID); err != nil {
		t.Fatalf("Zeile aus der liegengebliebenen Partition: %v", err)
	}
}

func TestLiegengebliebeneZeileEinesFremdenBleibt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt, _, f, _ := vorRegionNa(t, store)
	liegengeblieben(t, alt)
	fremd := neuerTenant(t, alt, "Fremd")
	mustExec(t, alt, `INSERT INTO geo_firma (id, name, tenant_id, geo) VALUES (?, 'Andere', ?, 'na')`,
		f.ID.String(), fremd.String())

	err := umbauDB(t, store).Migrate(context.Background())
	if err == nil || !strings.Contains(err.Error(), f.ID.String()) {
		t.Fatalf("Migrate: %v, erwartet Fehler mit Schlüssel", err)
	}
	if n := anzahl(t, alt, "geo_firma_geo_na"); n != 1 {
		t.Errorf("die liegengebliebene Zeile ist weg (%d)", n)
	}
}

func TestRemoveRegionZaehltLiegengebliebeneZeilen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	db, _ := regionTestDB(t, store, umbauRegionen...)
	if !partitioniert(db) {
		t.Skip("braucht Partitionen")
	}
	mustExec(t, db, `ALTER TABLE geo_firma DETACH PARTITION geo_firma_geo_na`)
	mustExec(t, db, `INSERT INTO geo_firma_geo_na (id, name, tenant_id, geo) VALUES ('einzig', 'Einzige Kopie', ?, 'na')`,
		SingleTenant.String())
	// Erst ohne "na" öffnen, ohne Migrate: das führte die Zeilen zurück.
	db.regions = map[string]bool{"eu-central": true}
	if err := db.RemoveRegion(bg, "na"); !errors.Is(err, ErrRegionHasData) {
		t.Fatalf("RemoveRegion: %v, erwartet ErrRegionHasData", err)
	}
	if n := anzahl(t, db, "geo_firma_geo_na"); n != 1 {
		t.Errorf("die Zeile ist weg (%d)", n)
	}
}

type GeoEintragMitEinemAusgesprochenLangenNamenFuerAll struct {
	ID   ID `orm:"pk"`
	Name string
}

func TestUebernahmeMitLangemTabellennamen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	oeffnen := func(regionen ...RegionDecl) *DB {
		db, err := Open(store())
		mussOk(t, err)
		t.Cleanup(func() { db.Close() })
		Register[GeoEintragMitEinemAusgesprochenLangenNamenFuerAll](db, CRUD())
		Topology(db, regionen...)
		mussOk(t, db.Migrate(bg))
		return db
	}
	alt := oeffnen(nurEuCentral...)
	if !partitioniert(alt) {
		t.Skip("braucht Partitionen")
	}
	alt.regions["na"] = true
	ctx := inRegion(SingleTenant, "na")
	e := &GeoEintragMitEinemAusgesprochenLangenNamenFuerAll{Name: "da"}
	mussOk(t, Repo[GeoEintragMitEinemAusgesprochenLangenNamenFuerAll](alt).Insert(ctx, e))

	db := oeffnen(umbauRegionen...)
	if _, err := Repo[GeoEintragMitEinemAusgesprochenLangenNamenFuerAll](db).Get(ctx, e.ID); err != nil {
		t.Fatalf("Get nach der Übernahme: %v", err)
	}
	table := db.reg.ordered[0].table
	have, err := db.dial.geoPartitions(db.q(), table)
	mussOk(t, err)
	if _, ok := have["na"]; !ok {
		t.Fatalf("Partition nicht angeschlossen: %v", have)
	}
}
