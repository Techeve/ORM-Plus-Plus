package orm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// schemaAbdruck ändert sich mit jeder DDL an Spalten und Regeln.
func schemaAbdruck(t *testing.T, db *DB) string {
	t.Helper()
	query := `PRAGMA schema_version`
	if db.dial.name() != "sqlite" {
		stand := "%s.xmin::text" // wechselt auch bei einer DDL ohne Wirkung
		if db.dial.name() == "yugabyte" {
			stand = "'-'" // kennt xmin nicht
		}
		query = fmt.Sprintf(`SELECT md5(string_agg(x, ',' ORDER BY x)) FROM (
			SELECT concat_ws(':', 'a', a.attrelid, a.attnum, a.atttypid, a.attnotnull, %s) AS x
			FROM pg_attribute a JOIN pg_class t ON t.oid = a.attrelid
			WHERE t.relnamespace = current_schema()::regnamespace AND t.relkind IN ('r', 'p') AND a.attnum > 0
			UNION ALL SELECT concat_ws(':', 'c', c.oid, pg_get_constraintdef(c.oid), %s) FROM pg_constraint c
			WHERE c.connamespace = current_schema()::regnamespace) s`,
			strings.ReplaceAll(stand, "%s", "a"), strings.ReplaceAll(stand, "%s", "c"))
	}
	var abdruck string
	mussOk(t, db.q().QueryRowContext(context.Background(), query).Scan(&abdruck))
	return abdruck
}

// Auftrag in drei Ausgaben: ohne, mit nachträglich ergänztem enum, gelockert.
func auftragAnfang(db *DB) {
	type Kunde struct {
		ID ID `orm:"pk"`
	}
	type Auftrag struct {
		ID      ID     `orm:"pk"`
		Nummer  string `orm:"unique"`
		Notiz   string `orm:"index"`
		Menge   int
		Status  string `orm:"enum=an|aus,default=an"`
		Zeichen string `orm:"enum=|it's"`
		KundeID ID     `orm:"ref=Kunde"`
	}
	type Zeile struct {
		ID        ID `orm:"pk"`
		AuftragID ID `orm:"ref=Auftrag,ondelete=cascade"`
	}
	Register[Kunde](db, CRUD())
	Register[Auftrag](db, CRUD(), Verified())
	Register[Zeile](db, CRUD())
}

type Kunde struct {
	ID ID `orm:"pk"`
}

type Auftrag struct {
	ID      ID      `orm:"pk"`
	Nummer  string  `orm:"unique"`
	Notiz   *string `orm:"index"`
	Menge   *int
	Status  string `orm:"enum=an|aus|weg,default=an"`
	Zeichen string `orm:"enum=|it's|b"`
	KundeID *ID    `orm:"ref=Kunde"`
	Art     string `orm:"enum=neu|alt,default=neu"`
}

type Zeile struct {
	ID        ID `orm:"pk"`
	AuftragID ID `orm:"ref=Auftrag,ondelete=cascade"`
}

func auftragGelockert(db *DB) {
	Register[Kunde](db, CRUD())
	Register[Auftrag](db, CRUD(), Verified())
	Register[Zeile](db, CRUD())
	SchemaVersion(db, 3)
}

// auftragBestand legt beide Ausgaben an und liefert, was das Lockern behalten muss.
func auftragBestand(t *testing.T, store func() Driver) (auftrag, kunde ID, soll string) {
	t.Helper()
	mussOk(t, mussStarten(t, store, auftragAnfang, siegelSchluessel).Close())
	type Kunde struct {
		ID ID `orm:"pk"`
	}
	type Auftrag struct {
		ID      ID     `orm:"pk"`
		Nummer  string `orm:"unique"`
		Notiz   string `orm:"index"`
		Menge   int
		Status  string `orm:"enum=an|aus,default=an"`
		Zeichen string `orm:"enum=|it's"`
		KundeID ID     `orm:"ref=Kunde"`
		Art     string `orm:"enum=neu,default=neu"`
	}
	type Zeile struct {
		ID        ID `orm:"pk"`
		AuftragID ID `orm:"ref=Auftrag,ondelete=cascade"`
	}
	db := mussStarten(t, store, func(db *DB) {
		Register[Kunde](db, CRUD())
		Register[Auftrag](db, CRUD(), Verified())
		Register[Zeile](db, CRUD())
		SchemaVersion(db, 2)
	}, siegelSchluessel)
	k := &Kunde{}
	mussEinfuegen(t, db, einzelTenant, k)
	a := &Auftrag{Nummer: "A-1", Notiz: "n", Menge: 3, Status: "aus", Zeichen: "it's", KundeID: k.ID, Art: "neu"}
	mussEinfuegen(t, db, einzelTenant, a)
	mussEinfuegen(t, db, einzelTenant, &Zeile{AuftragID: a.ID})
	if db.dial.name() == "sqlite" {
		mussEinfuegenRoh(t, db, `CREATE TRIGGER merke AFTER DELETE ON auftrag BEGIN SELECT 1; END`)
		mussEinfuegenRoh(t, db, `CREATE VIEW offene AS SELECT nummer FROM auftrag WHERE status = 'an'`)
	}
	soll = katalog(t, db)
	mussOk(t, db.Close())
	return a.ID, k.ID, soll
}

func mussEinfuegenRoh(t *testing.T, db *DB, query string, args ...any) {
	t.Helper()
	_, err := db.q().ExecContext(context.Background(), query, args...)
	mussOk(t, err)
}

// katalog beschreibt Indizes, Fremdschlüssel und Prüfwerte, die das Lockern behalten muss.
func katalog(t *testing.T, db *DB) string {
	t.Helper()
	indizes, err := db.dial.indexes(db.q())
	mussOk(t, err)
	var out []string
	for name, ix := range indizes {
		out = append(out, "index "+name+" "+ix.table)
	}
	fks, err := db.dial.foreignKeys(context.Background(), db.q())
	mussOk(t, err)
	for _, fk := range fks {
		out = append(out, "fk "+fk.table+"."+fk.column+" "+fk.target+" "+fk.onDelete)
	}
	if db.dial.name() == "sqlite" {
		objekte, err := queryStrings(context.Background(), db.q(), `SELECT sql FROM sqlite_master
			WHERE type IN ('index', 'trigger', 'view') AND sql IS NOT NULL`, nil)
		mussOk(t, err)
		out = append(out, objekte...)
	}
	var mac []byte
	mussOk(t, db.q().QueryRowContext(context.Background(), `SELECT row_mac FROM auftrag WHERE nummer = 'A-1'`).Scan(&mac))
	slices.Sort(out)
	return strings.Join(out, "\n") + "\n" + string(mac)
}

func TestMigrateLockertVorhandeneSpalten(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	auftrag, kunde, soll := auftragBestand(t, store)

	db := mussStarten(t, store, auftragGelockert, siegelSchluessel)
	if ist := katalog(t, db); ist != soll {
		t.Fatalf("Indizes, Fremdschlüssel oder Prüfwert geändert:\n%q\n%q", soll, ist)
	}
	repo := Repo[Auftrag](db)
	alt, err := repo.Get(einzelTenant, auftrag)
	mussOk(t, err)
	if alt.Notiz == nil || *alt.Notiz != "n" || alt.Status != "aus" || alt.KundeID == nil || *alt.KundeID != kunde {
		t.Fatalf("Bestandszeile: %+v", alt)
	}
	mussEinfuegen(t, db, einzelTenant, &Auftrag{Nummer: "A-2", Status: "weg", Zeichen: "b", Art: "alt"})
	mussEinfuegen(t, db, einzelTenant, &Auftrag{Nummer: "A-3", Status: "an", Zeichen: "it's", Art: "neu"})
	if err := repo.Insert(einzelTenant, &Auftrag{Nummer: "A-1", Status: "an", Art: "neu"}); !errors.Is(err, ErrUniqueConflict) {
		t.Fatalf("doppelte Nummer: %v", err)
	}
	if err := repo.Insert(einzelTenant, &Auftrag{Nummer: "A-4", Status: "nie", Art: "neu"}); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("unbekannter Status: %v", err)
	}
	fremd := NewID()
	if err := repo.Insert(einzelTenant, &Auftrag{Nummer: "A-5", Status: "an", Art: "neu", KundeID: &fremd}); !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("Verweis ohne Ziel: %v", err)
	}
	befunde, err := db.VerifyIntegrity(context.Background())
	mussOk(t, err)
	if len(befunde) != 0 {
		t.Fatalf("Prüfwerte: %v", befunde)
	}
	mussOk(t, repo.Delete(einzelTenant, auftrag))
	if n := anzahl(t, db, "zeile"); n != 0 {
		t.Fatalf("Kaskade: %d Zeilen bleiben", n)
	}
}

// Ohne Abweichung läuft keine DDL, auch nicht beim zweiten Start nach dem Lockern.
func TestMigrateOhneAbweichungAendertNichts(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	auftragBestand(t, store)
	db := mussStarten(t, store, auftragGelockert, siegelSchluessel)
	soll := schemaAbdruck(t, db)
	mussOk(t, db.Close())
	db = mussStarten(t, store, auftragGelockert, siegelSchluessel)
	if ist := schemaAbdruck(t, db); ist != soll {
		t.Fatal("erneutes Migrate hat das Schema geändert")
	}
}

func notizStreng(db *DB) {
	type Merker struct {
		ID    ID `orm:"pk"`
		Notiz string
		Farbe string `orm:"enum=rot"`
		Stand string `orm:"enum=a|b"`
	}
	Register[Merker](db, CRUD())
}

type Merker struct {
	ID    ID `orm:"pk"`
	Notiz *string
	Farbe string
	Stand string `orm:"enum=a|b|c"`
}

func notizLocker(db *DB) { Register[Merker](db, CRUD()); SchemaVersion(db, 2) }

// Eine Datenbank, die schon auf der Version steht, wird beim nächsten Start gelockert.
func TestMigrateLockertAuchFertigeVersion(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	mussOk(t, mussStarten(t, store, notizStreng).Close())
	probe, err := Open(store())
	mussOk(t, err)
	notizLocker(probe)
	mussOk(t, probe.reg.resolve())
	mussEinfuegenRoh(t, probe, `UPDATE ormpp_schema_state SET schema_version = 2, models_checksum = ?`, probe.reg.checksum())
	mussOk(t, probe.Close())

	db := mussStarten(t, store, notizLocker)
	mussEinfuegen(t, db, einzelTenant, &Merker{Farbe: "blau", Stand: "c"})
}

func TestMigrateVerschaerftNie(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	mussOk(t, mussStarten(t, store, notizLocker).Close())
	db := mussStarten(t, store, func(db *DB) { notizStreng(db); SchemaVersion(db, 3) })
	mussEinfuegenRoh(t, db, `INSERT INTO merker (id, notiz, farbe, stand, tenant_id, geo) VALUES (?, NULL, 'gelb', 'c', ?, 'local')`,
		NewID().String(), SingleTenant.String())
}

// Eine Instanz mit älterer SchemaVersion lässt den neueren Aufbau stehen.
func TestAeltereInstanzAendertDasSchemaNicht(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	mussOk(t, mussStarten(t, store, notizStreng).Close())
	neu := mussStarten(t, store, notizLocker)
	soll := schemaAbdruck(t, neu)
	alt := mussStarten(t, store, notizStreng)
	if ist := schemaAbdruck(t, alt); ist != soll {
		t.Fatal("die ältere Instanz hat das Schema geändert")
	}
	mussEinfuegen(t, neu, einzelTenant, &Merker{Farbe: "blau", Stand: "c"})
}

func TestAbgebrochenesLockernWirdFortgesetzt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := mussStarten(t, store, notizStreng)
	alt := &Merker{Farbe: "rot", Stand: "a"}
	mussEinfuegenRoh(t, db, `INSERT INTO merker (id, notiz, farbe, stand, tenant_id, geo) VALUES (?, 'n', 'rot', 'a', ?, 'local')`,
		NewID().String(), SingleTenant.String())
	soll := schemaAbdruck(t, db)
	if db.dial.name() != "sqlite" {
		// Abbruch zwischen neuer und alter Regel: beide stehen nebeneinander.
		mussEinfuegenRoh(t, db, `ALTER TABLE merker ADD CHECK (stand IN ('a', 'b', 'c'))`)
	}
	mussOk(t, db.Close())

	if db.dial.name() == "sqlite" {
		halb, err := Open(store())
		mussOk(t, err)
		notizLocker(halb)
		abbruch := errors.New("abbruch")
		halb.afterCopyBatch = func() error { return abbruch }
		if err := halb.Migrate(context.Background()); !errors.Is(err, abbruch) {
			t.Fatalf("Migrate: %v", err)
		}
		if ist := schemaAbdruck(t, halb); ist != soll || anzahl(t, halb, "merker") != 1 {
			t.Fatal("nach dem Abbruch steht nicht der alte Stand")
		}
		var fk int
		mussOk(t, halb.q().QueryRowContext(context.Background(), `PRAGMA foreign_keys`).Scan(&fk))
		if fk != 1 {
			t.Fatal("Fremdschlüssel bleiben ausgeschaltet")
		}
		mussOk(t, halb.Close())
	}

	db = mussStarten(t, store, notizLocker)
	mussEinfuegen(t, db, einzelTenant, alt)
	mussEinfuegen(t, db, einzelTenant, &Merker{Farbe: "blau", Stand: "c"})
	rules, err := db.dial.columnRules(db.q(), "merker")
	mussOk(t, err)
	if n := len(rules["stand"].enums); n != 1 {
		t.Fatalf("%d Regeln auf stand, erwartet 1", n)
	}
}

type Depot struct {
	ID    ID `orm:"pk"`
	Notiz *string
	Stand string `orm:"enum=a|b"`
}

func depot(version int, global bool, regionen ...RegionDecl) func(*DB) {
	return func(db *DB) {
		if version == 1 {
			Register[Depot](db, CRUD())
		} else {
			type Depot struct {
				ID    ID `orm:"pk"`
				Notiz string
				Stand string `orm:"enum=a|c"`
			}
			if global {
				Register[Depot](db, CRUD(), GeoGlobal())
			} else {
				Register[Depot](db, CRUD())
			}
		}
		if len(regionen) > 0 {
			Topology(db, regionen...)
		}
		SchemaVersion(db, version)
	}
}

func depotEintragen(t *testing.T, db *DB, geo string, stand string) {
	t.Helper()
	mussEinfuegenRoh(t, db, `INSERT INTO depot (id, notiz, stand, tenant_id, geo) VALUES (?, NULL, ?, ?, ?)`,
		NewID().String(), stand, SingleTenant.String(), geo)
}

// Auch der Umbau auf Partitionen und zurück verschärft nichts.
func TestGeoUmbauBehaeltGelockerteSpalten(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := mussStarten(t, store, depot(1, false))
	depotEintragen(t, db, "local", "b")
	mussOk(t, db.Close())

	db = mussStarten(t, store, depot(2, false, Region("local"), Region("na")))
	for _, geo := range []string{"local", "na"} {
		depotEintragen(t, db, geo, "b")
		depotEintragen(t, db, geo, "c")
	}
	mussOk(t, db.Close())

	db = mussStarten(t, store, depot(3, true, Region("local"), Region("na")))
	depotEintragen(t, db, "na", "b")
	if n := anzahl(t, db, "depot"); n != 6 {
		t.Fatalf("%d Zeilen, erwartet 6", n)
	}
}

// Partitionierte Tabellen werden samt ihren Partitionen gelockert.
func TestMigrateLockertPartitionierteTabellen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	regionen := func(register func(*DB)) func(*DB) {
		return func(db *DB) { register(db); Topology(db, Region("eu"), Region("na")) }
	}
	db := mussStarten(t, store, regionen(notizStreng))
	mussOk(t, db.Close())
	db = mussStarten(t, store, regionen(notizLocker))
	for _, geo := range []string{"eu", "na"} {
		mussEinfuegen(t, db, WithGeo(einzelTenant, geo), &Merker{Farbe: "blau", Stand: "c"})
	}
}

// Eine nach dem Versiegeln ergänzte Spalte trägt in alten Zeilen den Leerwert,
// auch wenn ihr Feld inzwischen NULL erlaubt.
func TestVersiegelteZeileNachErgaenztemUndGelockertemFeld(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	start := func(version int, register func(*DB)) *DB {
		return mussStarten(t, store, func(db *DB) {
			register(db)
			SchemaVersion(db, version)
		}, siegelSchluessel)
	}
	zeilen := func() (erste, zweite ID) {
		type Karteikarte struct {
			ID   ID `orm:"pk"`
			Text string
		}
		db := start(1, func(db *DB) { Register[Karteikarte](db, CRUD(), Verified()) })
		a, b := &Karteikarte{Text: "a"}, &Karteikarte{Text: "b"}
		mussEinfuegen(t, db, einzelTenant, a, b)
		mussOk(t, db.Close())
		return a.ID, b.ID
	}
	erste, zweite := zeilen()
	func() {
		type Karteikarte struct {
			ID    ID `orm:"pk"`
			Text  string
			Notiz string
		}
		mussOk(t, start(2, func(db *DB) { Register[Karteikarte](db, CRUD(), Verified()) }).Close())
	}()
	type Karteikarte struct {
		ID    ID `orm:"pk"`
		Text  string
		Notiz *string
	}
	db := start(3, func(db *DB) { Register[Karteikarte](db, CRUD(), Verified()) })
	if got := mussLesen[Karteikarte](t, db, einzelTenant, erste); got.Notiz == nil || *got.Notiz != "" {
		t.Errorf("Notiz = %v, gespeichert ist der Leerwert", got.Notiz)
	}
	setzeSpalte(t, db, "karteikarte", "notiz", zweite, "x")
	_, err := Repo[Karteikarte](db).Get(einzelTenant, zweite)
	mussIntegritaet(t, "geänderter Wert", err)
}
