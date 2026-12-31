package orm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// Unter ihrem echten Namen ist eine Tabelle während eines Umbaus und nach seinem
// Abbruch vollständig, und kein Schreibzugriff geht daneben.

// bisDurch wiederholt einen Schreibzugriff, bis er durchgeht. PostgreSQL lässt
// ihn warten. YugabyteDB weist ihn ab, und was er vorher liest, kann während der
// Schritte fehlen: Dann meldet er das als Fehler, statt ins Leere zu schreiben.
func bisDurch(t *testing.T, db *DB, fertig <-chan struct{}, versucht chan<- struct{}, op func() error) error {
	for first := true; ; first = false {
		zuEnde := false
		select {
		case <-fertig:
			zuEnde = true
		default:
		}
		err := op()
		if first && versucht != nil {
			close(versucht)
		}
		if err == nil || !isRetryable(err) && (db.transactionalDDL() || zuEnde) {
			return err
		}
		if first {
			t.Logf("während des Umbaus abgewiesen: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func anzahl(t *testing.T, db *DB, table string) int {
	t.Helper()
	var n int
	if err := db.q().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM `+table).Scan(&n); err != nil {
		t.Fatalf("%s zählen: %v", table, err)
	}
	return n
}

// firmenBestand legt eine Anlage ohne Regionen an und liefert die zuletzt
// angelegten Firmen: Die Kopie erreicht sie zuletzt.
func firmenBestand(t *testing.T, store func() Driver, n int) (*DB, context.Context, []*GeoFirma) {
	t.Helper()
	alt, ctx := regionTestDB(t, store)
	if !partitioniert(alt) {
		t.Skip("ohne Partitionen gibt es nichts umzubauen")
	}
	var firmen []*GeoFirma
	for i := range n {
		f := &GeoFirma{Name: fmt.Sprintf("Firma %03d", i)}
		mussOk(t, Repo[GeoFirma](alt).Insert(ctx, f))
		firmen = append(firmen, f)
	}
	return alt, ctx, firmen
}

func TestUmbauBleibtFuerSchreiberVollstaendig(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	alt, ctx, firmen := firmenBestand(t, store, 30)
	repo := Repo[GeoFirma](alt)

	db := umbauDB(t, store)
	db.copyBatch = 10
	geschrieben := make(chan error, 1)
	fertig := make(chan struct{})
	gesehen := 0
	db.afterCopyBatch = func() error {
		if gesehen > 0 {
			return nil
		}
		gesehen = anzahl(t, alt, "geo_firma")
		versucht := make(chan struct{})
		go func() {
			err := bisDurch(t, db, fertig, versucht, func() error { return repo.Delete(ctx, firmen[29].ID) })
			if err == nil {
				err = bisDurch(t, db, fertig, nil, func() error { return repo.Insert(ctx, &GeoFirma{Name: "Neu"}) })
			}
			if err == nil {
				err = bisDurch(t, db, fertig, nil, func() error { return repo.Insert(ctx, &GeoFirma{Name: "Firma 028"}) })
				if errors.Is(err, ErrUniqueConflict) {
					err = nil
				} else {
					err = fmt.Errorf("vergebener Name angenommen: %v", err)
				}
			}
			geschrieben <- err
		}()
		wartetAufSperre(alt, versucht)
		return nil
	}
	mussOk(t, db.Migrate(bg))
	close(fertig)
	mussOk(t, <-geschrieben)

	if gesehen != 30 {
		t.Errorf("während des Umbaus %d von 30 Zeilen lesbar", gesehen)
	}
	if n := anzahl(t, db, "geo_firma"); n != 30 {
		t.Errorf("nach dem Umbau %d Zeilen, erwartet 30", n)
	}
	if _, err := Repo[GeoFirma](db).Get(ctx, firmen[29].ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("Gelöschtes ist zurück: %v", err)
	}
}

func TestUmbauAbbruchLaesstDenAltenStandInBetrieb(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	alt, ctx, firmen := firmenBestand(t, store, 30)

	db := umbauDB(t, store)
	db.copyBatch = 10
	batches := 0
	db.afterCopyBatch = func() error {
		if batches++; batches == 2 {
			return errors.New("Abbruch mitten im Kopieren")
		}
		return nil
	}
	if err := db.Migrate(bg); err == nil {
		t.Fatal("Migrate trotz Abbruch erfolgreich")
	}
	if n := anzahl(t, alt, "geo_firma"); n != 30 {
		t.Fatalf("nach dem Abbruch %d von 30 Zeilen", n)
	}
	mussOk(t, Repo[GeoFirma](alt).Delete(ctx, firmen[0].ID)) // schon kopiert gewesen

	neu := umbauDB(t, store)
	mussOk(t, neu.Migrate(bg))
	if n := anzahl(t, neu, "geo_firma"); n != 29 {
		t.Fatalf("nach dem zweiten Lauf %d Zeilen, erwartet 29", n)
	}
}

func TestZweiteInstanzWartetAufDenUmbau(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	firmenBestand(t, store, 30)

	erste, zweite := umbauDB(t, store), umbauDB(t, store)
	erste.copyBatch = 10
	fertig := make(chan struct{})
	var errZweite error
	gesehen, gestartet := 30, false
	erste.afterCopyBatch = func() error {
		if gestartet {
			return nil
		}
		gestartet = true
		go func() {
			defer close(fertig)
			if errZweite = zweite.Migrate(bg); errZweite == nil {
				gesehen = anzahl(t, zweite, "geo_firma")
				if kind, _ := zweite.dial.tableKind(zweite.q(), "geo_firma"); kind != 'p' {
					errZweite = errors.New("vor dem Ende des Umbaus in Betrieb gegangen")
				}
			}
		}()
		select { // die zweite darf hier nicht fertig werden
		case <-fertig:
		case <-time.After(3 * time.Second):
		}
		return nil
	}
	mussOk(t, erste.Migrate(bg))
	<-fertig
	mussOk(t, errZweite)
	if gesehen != 30 {
		t.Errorf("zweite Instanz sah %d von 30 Zeilen", gesehen)
	}
}

// Ein Stand älterer Versionen: Zeilen in _vorgeo, die neue Tabelle daneben.
func altRest(t *testing.T, store func() Driver) (*DB, context.Context, []*GeoFirma) {
	t.Helper()
	alt, ctx, firmen := firmenBestand(t, store, 3)
	abbruchNachWegbenennen(t, alt, store)
	Topology(alt, umbauRegionen...)
	alt.regions = map[string]bool{"eu-central": true, "na": true}
	for _, stmt := range createTableSQL(alt, alt.reg.byName["GeoFirma"]) {
		mustExec(t, alt, stmt)
	}
	return alt, ctx, firmen
}

func TestUmbauRestEinesFremdenMandantenBleibt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt, _, firmen := altRest(t, store)
	fremd := neuerTenant(t, alt, "Fremd")
	mustExec(t, alt, `INSERT INTO geo_firma (id, name, tenant_id, geo) VALUES (?, 'Andere', ?, 'local')`,
		firmen[0].ID.String(), fremd.String())

	err := umbauDB(t, store).Migrate(context.Background())
	if err == nil || !strings.Contains(err.Error(), "geo_firma") || !strings.Contains(err.Error(), firmen[0].ID.String()) {
		t.Fatalf("Migrate: %v, erwartet Fehler mit Tabelle und Schlüssel", err)
	}
	if n := anzahl(t, alt, "geo_firma_vorgeo"); n != 3 {
		t.Errorf("Alt-Tabelle hält %d von 3 Zeilen", n)
	}
}

func TestUmbauNimmtDenNachlaufMit(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	alt, ctx, _ := firmenBestand(t, store, 3)
	mustExec(t, alt, `CREATE TABLE nachlauf (name text)`)
	mustExec(t, alt, `CREATE FUNCTION ormpp_dw_geo_firma() RETURNS trigger LANGUAGE plpgsql AS
		'BEGIN INSERT INTO nachlauf VALUES (NEW.name); RETURN NULL; END'`)
	mustExec(t, alt, `CREATE TRIGGER ormpp_dw_geo_firma_t AFTER INSERT ON geo_firma
		FOR EACH ROW EXECUTE FUNCTION ormpp_dw_geo_firma()`)

	db := umbauDB(t, store)
	mussOk(t, db.Migrate(bg))
	if n := anzahl(t, db, "nachlauf"); n != 0 {
		t.Fatalf("die Kopie hat %d Änderungen vermerkt", n)
	}
	mussOk(t, Repo[GeoFirma](db).Insert(WithGeo(ctx, "na"), &GeoFirma{Name: "Nach dem Umbau"}))
	if n := anzahl(t, db, "nachlauf"); n != 1 {
		t.Fatalf("nach dem Umbau %d vermerkte Änderungen, erwartet 1", n)
	}
}

func TestAeltereInstanzAendertDenAufbauNicht(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db1, _ := globalTestDB(t, store, false, 1)
	if !partitioniert(db1) {
		t.Skip("ohne Partitionen gibt es nichts umzubauen")
	}
	globalTestDB(t, store, true, 2)
	alt, ctx := globalTestDB(t, store, false, 1)
	if kind, err := alt.dial.tableKind(alt.q(), "geo_firma"); err != nil || kind != 'r' {
		t.Fatalf("die ältere Ausgabe hat die Tabelle wieder umgebaut: %q (%v)", kind, err)
	}
	mussOk(t, Repo[GeoFirma](alt).Insert(WithGeo(ctx, "na"), &GeoFirma{Name: "von der älteren"}))
}

func TestAbgebrochenerTauschWirdZuEndeGefuehrt(t *testing.T) {
	t.Parallel()
	faelle := map[string][]string{
		"nur die alte steht beiseite": {`ALTER TABLE geo_firma RENAME TO geo_firma_ormppweg`},
		"getauscht, Indexname noch vorläufig": {
			`ALTER INDEX ux_geo_firma_name RENAME TO ux_geo_firma_name_ormppneu`,
			`CREATE TABLE geo_firma_ormppweg (id text)`,
		},
		"neue noch nicht umbenannt": {
			`ALTER TABLE geo_firma RENAME TO geo_firma_ormppneu`,
			`CREATE TABLE geo_firma_ormppweg (id text)`,
		},
		"inzwischen neu angelegt": {
			`ALTER TABLE geo_firma RENAME TO geo_firma_ormppneu`,
			`CREATE TABLE geo_firma_ormppweg (id text)`,
			`CREATE TABLE geo_firma (LIKE geo_firma_ormppneu INCLUDING DEFAULTS)`,
			`INSERT INTO geo_firma (id, name, tenant_id, geo)
				SELECT 'nachgekommen', 'Nachgekommen', tenant_id, 'local' FROM geo_firma_ormppneu LIMIT 1`,
		},
	}
	for name, stmts := range faelle {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			db0, _ := regionTestDB(t, store, umbauRegionen...)
			if !partitioniert(db0) {
				t.Skip("ohne Partitionen gibt es nichts umzubauen")
			}
			firmenEinfuegen(t, db0, 20)
			for _, s := range stmts {
				mustExec(t, db0, s)
			}
			db0.Close()

			db, _ := regionTestDB(t, store, umbauRegionen...)
			want := 20
			if len(stmts) > 2 {
				want++
			}
			if n := anzahl(t, db, "geo_firma"); n != want {
				t.Fatalf("%d Zeilen, erwartet %d", n, want)
			}
			for _, rest := range []string{"geo_firma_ormppneu", "geo_firma_ormppweg"} {
				if kind, _ := db.dial.tableKind(db.q(), rest); kind != 0 {
					t.Errorf("Rest %s existiert noch", rest)
				}
			}
			for name := range catalog(t, db) {
				if strings.HasSuffix(name, asideNew) {
					t.Errorf("Index %s behielt den vorläufigen Namen", name)
				}
			}
		})
	}
}

// Transaktionen, die erst lesen und dann schreiben, halten den Tausch nicht dauerhaft auf.
func TestUmbauKommtUnterLesendenSchreibernAnsEnde(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	alt, ctx, firmen := firmenBestand(t, store, 30)
	if !alt.transactionalDDL() {
		t.Skip("ohne Tabellensperren gibt es keine Verklemmung")
	}
	db := umbauDB(t, store)
	db.copyBatch, db.lockPatience = 15, 15*time.Second
	stopp := make(chan struct{})
	var schreiber sync.WaitGroup
	for i := range 3 {
		schreiber.Go(func() {
			for n := 0; ; n++ {
				select {
				case <-stopp:
					return
				default:
				}
				_ = alt.Tx(ctx, func(tx Tx) error {
					f, err := Repo[GeoFirma](tx).Get(ctx, firmen[i].ID)
					if err != nil {
						return err
					}
					f.Name = fmt.Sprintf("Firma %d/%d", i, n)
					return Repo[GeoFirma](tx).Update(ctx, f)
				})
			}
		})
	}
	// Länger als deadlock_timeout (1 s): Dann trifft der Abbruch den Umbau, nicht den Wartenden.
	db.afterCopyBatch = func() error { time.Sleep(700 * time.Millisecond); return nil }

	err := db.Migrate(bg)
	close(stopp)
	schreiber.Wait()

	mussOk(t, err)
	if n := anzahl(t, db, "geo_firma"); n != 30 {
		t.Errorf("nach dem Umbau %d Zeilen, erwartet 30", n)
	}
}

// beimErsten führt fn beim ersten Schreiben aus.
type beimErsten struct {
	io.Writer
	fn func()
}

func (w *beimErsten) Write(p []byte) (int, error) {
	if fn := w.fn; fn != nil {
		w.fn = nil
		fn()
	}
	return w.Writer.Write(p)
}

// Ein Export, während dessen eine Tabelle umgebaut wird, gilt nie als vollständig ohne ihre Zeilen.
func TestExportWaehrendDesUmbaus(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	alt, ctx, _ := firmenBestand(t, store, 1)
	for range 5 {
		_, err := New[Ticket](alt).Append(ctx, TicketOpened{Title: "x"})
		mussOk(t, err)
	}
	tenant, _ := tenantFrom(ctx)
	db := umbauDB(t, store)
	var strom bytes.Buffer
	umbau := make(chan error, 1)
	// Die erste umgebaute Tabelle: Danach wartet der Umbau selbst auf den Export.
	getauscht := func() {
		// Nebenher: Das Löschen der abgelösten Tabelle wartet auf das Ende des Exports.
		go func() { umbau <- db.Migrate(bg) }()
		for ende := time.Now().Add(2 * time.Minute); time.Now().Before(ende); time.Sleep(50 * time.Millisecond) {
			if kind, _ := db.dial.tableKind(db.q(), "ticket"); kind == 'p' {
				return
			}
		}
	}

	err := alt.Tenants().Export(bg, tenant, &beimErsten{&strom, getauscht})

	mussOk(t, <-umbau)
	if n := strings.Count(strom.String(), `"model":"Ticket","type":"row"`); err == nil && n != 5 {
		t.Fatalf("Export ohne Fehler mit %d von 5 Zeilen", n)
	}
	strom.Reset()
	mussOk(t, db.Tenants().Export(bg, tenant, &strom))
	if n := strings.Count(strom.String(), `"model":"Ticket","type":"row"`); n != 5 {
		t.Fatalf("Export nach dem Umbau mit %d von 5 Zeilen", n)
	}
}
