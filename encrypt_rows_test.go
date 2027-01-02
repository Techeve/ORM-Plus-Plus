package orm

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// Umstellungen treffen jede Zeile einzeln, auch wenn zwei Regionen denselben
// Primärschlüssel führen.

type zwilling struct {
	tenant ID
	geo    string
	inhalt string
}

func (z zwilling) ctx() context.Context { return inRegion(z.tenant, z.geo) }

// frist: eine Umstellung, die nie fertig wird, soll den Test scheitern lassen.
func frist(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func zweiRegionen(t *testing.T, store func() Driver, setup func(*DB), opts ...OpenOption) *DB {
	t.Helper()
	db, err := Open(store(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	setup(db)
	Topology(db, Region("eu-central"), Region("na"))
	return db
}

func nurPartitioniert(t *testing.T, db *DB) {
	t.Helper()
	if !partitioniert(db) {
		t.Skip("doppelte Primärschlüssel gibt es nur auf partitionierten Tabellen")
	}
}

func TestEncryptFieldsTrifftGleicheSchluesselJeRegion(t *testing.T) {
	t.Parallel()
	faelle := map[string]struct {
		inhalte  [2]string
		stapel   int
		verified bool
	}{
		"gleiche Werte in einem Stapel":    {[2]string{"gleich", "gleich"}, 10, false},
		"verschiedene Werte, Stapelgrenze": {[2]string{"eins", "zwei"}, 1, false},
		"mit Verified":                     {[2]string{"eins", "zwei"}, 10, true},
		"Verified an der Stapelgrenze":     {[2]string{"eins", "eins"}, 1, true},
	}
	for name, fall := range faelle {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var opts []ModelOption
			if fall.verified {
				opts = append(opts, Verified())
			}
			store := newTestStore(t)
			id := NewID()
			var zeilen [2]zwilling
			{
				type Schliessfach struct {
					ID     ID `orm:"pk"`
					Inhalt string
				}
				db := zweiRegionen(t, store, func(db *DB) { Register[Schliessfach](db, CRUD(), opts...) }, siegelSchluessel)
				nurPartitioniert(t, db)
				mussOk(t, db.Migrate(frist(t)))
				for i, geo := range []string{"eu-central", "na"} {
					zeilen[i] = zwilling{neuerTenant(t, db, geo), geo, fall.inhalte[i]}
					mussEinfuegen(t, db, zeilen[i].ctx(), &Schliessfach{ID: id, Inhalt: fall.inhalte[i]})
				}
				mussOk(t, db.Close())
			}
			type Schliessfach struct {
				ID     ID     `orm:"pk"`
				Inhalt string `orm:"encrypted"`
			}
			db := zweiRegionen(t, store, func(db *DB) {
				Register[Schliessfach](db, CRUD(), opts...)
				SchemaVersion(db, 2)
				MigrationTo(db, 2, EncryptFields[Schliessfach]("Inhalt"))
			}, siegelSchluessel)
			mussOk(t, db.Migrate(frist(t), MigrationPlan{BatchSize: fall.stapel}))
			for _, z := range zeilen {
				got, err := Repo[Schliessfach](db).Get(z.ctx(), id)
				if err != nil || got.Inhalt != z.inhalt {
					t.Errorf("%s: %+v (%v), erwartet %q", z.geo, got, err, z.inhalt)
				}
			}
		})
	}
}

type Zwillingsfach struct {
	ID     ID     `orm:"pk"`
	Inhalt string `orm:"encrypted"`
}

func zwillingsDB(t *testing.T, opts ...ModelOption) (*DB, ID, [2]zwilling) {
	t.Helper()
	db := zweiRegionen(t, newTestStore(t), func(db *DB) { Register[Zwillingsfach](db, CRUD(), opts...) }, siegelSchluessel)
	nurPartitioniert(t, db)
	mussOk(t, db.Migrate(frist(t)))
	id := NewID()
	var zeilen [2]zwilling
	for i, geo := range []string{"eu-central", "na"} {
		zeilen[i] = zwilling{neuerTenant(t, db, geo), geo, "inhalt " + geo}
		mussEinfuegen(t, db, zeilen[i].ctx(), &Zwillingsfach{ID: id, Inhalt: zeilen[i].inhalt})
	}
	return db, id, zeilen
}

func TestBindenTrifftGleicheSchluesselJeRegion(t *testing.T) {
	t.Parallel()
	db, id, zeilen := zwillingsDB(t)
	for _, z := range zeilen {
		blob, err := sealValue(db.opts.keys, []byte(z.inhalt), cipherUnbound, nil)
		mussOk(t, err)
		_, err = db.q().ExecContext(context.Background(),
			`UPDATE "zwillingsfach" SET "inhalt" = ? WHERE "id" = ? AND geo = ?`, blob, id.String(), z.geo)
		mussOk(t, err)
	}
	m := modelVon[Zwillingsfach](db)
	clean, err := db.bindTable(frist(t), m, 1)
	if err != nil || !clean {
		t.Fatalf("bindTable: %v %v", clean, err)
	}
	if n := ungebunden(t, db, m); n != 0 {
		t.Errorf("%d Zeilen blieben ungebunden", n)
	}
	for _, z := range zeilen {
		if got := mussLesen[Zwillingsfach](t, db, z.ctx(), id); got.Inhalt != z.inhalt {
			t.Errorf("%s: %q", z.geo, got.Inhalt)
		}
	}
}

func TestNeuversiegelnTrifftGleicheSchluesselJeRegion(t *testing.T) {
	t.Parallel()
	db, id, zeilen := zwillingsDB(t, Verified())
	n, err := db.sealTable(frist(t), modelVon[Zwillingsfach](db), func(r *sealedRow) bool { return r.invalid == nil })
	if err != nil || n != 2 {
		t.Fatalf("sealTable: %d Zeilen (%v), erwartet 2", n, err)
	}
	for _, z := range zeilen {
		mussLesen[Zwillingsfach](t, db, z.ctx(), id)
	}
}

// haltAn lässt jede Änderung an der Zeile mit diesem owner scheitern (leer:
// ohne Wirkung, wie bei einer Anwendung, die ständig dazwischenschreibt).
func haltAn(t *testing.T, db *DB, table, owner string) (weiter func(*DB)) {
	t.Helper()
	return haltAnSpalte(t, db, table, "owner", owner)
}

// haltAnSpalte ist haltAn für die Zeile mit diesem Wert in column.
func haltAnSpalte(t *testing.T, db *DB, table, column, value string) (weiter func(*DB)) {
	t.Helper()
	exec := func(on *DB, stmts ...string) {
		t.Helper()
		for _, s := range stmts {
			_, err := on.q().ExecContext(context.Background(), s)
			mussOk(t, err)
		}
	}
	when, wirkung := "", "SELECT RAISE(IGNORE)"
	if value != "" {
		when, wirkung = fmt.Sprintf("WHEN (OLD.%s = '%s')", column, value), "SELECT RAISE(ABORT, 'angehalten')"
	}
	if db.dial.name() == "sqlite" {
		exec(db, fmt.Sprintf(`CREATE TRIGGER halt BEFORE UPDATE ON %q %s BEGIN %s; END`, table, when, wirkung))
		return func(on *DB) { exec(on, `DROP TRIGGER halt`) }
	}
	body := "BEGIN RETURN NULL; END"
	if value != "" {
		body = "BEGIN RAISE EXCEPTION ''angehalten''; END"
	}
	exec(db, fmt.Sprintf(`CREATE FUNCTION halt_fn() RETURNS trigger LANGUAGE plpgsql AS '%s'`, body),
		fmt.Sprintf(`CREATE TRIGGER halt BEFORE UPDATE ON %q FOR EACH ROW %s EXECUTE FUNCTION halt_fn()`, table, when))
	return func(on *DB) { exec(on, fmt.Sprintf(`DROP TRIGGER halt ON %q`, table)) }
}

func TestEncryptFieldsGibtBeiStaendigemWiderspruchAuf(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	var id ID
	{
		type Notizfach struct {
			ID     ID `orm:"pk"`
			Owner  string
			Inhalt string
		}
		db := mussStarten(t, store, func(db *DB) { Register[Notizfach](db, CRUD()) })
		x := &Notizfach{Owner: "a", Inhalt: "klartext"}
		mussEinfuegen(t, db, ctx, x)
		id = x.ID
		haltAn(t, db, "notizfach", "")
		mussOk(t, db.Close())
	}
	type Notizfach struct {
		ID     ID `orm:"pk"`
		Owner  string
		Inhalt string `orm:"encrypted"`
	}
	db, err := Open(store(), siegelSchluessel)
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	db.rowAttempts = 5
	Register[Notizfach](db, CRUD())
	SchemaVersion(db, 2)
	MigrationTo(db, 2, EncryptFields[Notizfach]("Inhalt"))
	err = db.Migrate(frist(t))
	if !errors.Is(err, errRowChanged) {
		t.Fatalf("Migrate: %v, erwartet errRowChanged", err)
	}
	for _, teil := range []string{"notizfach", id.String()} {
		if !strings.Contains(err.Error(), teil) {
			t.Errorf("Meldung nennt %q nicht: %v", teil, err)
		}
	}
}

// Eine Zeile ohne Schlüssel hat keine Stelle zum Binden oder Versiegeln; sie
// hält weder den Start noch SealExisting auf.
func TestUmstellungenUebergehenZeilenOhneSchluessel(t *testing.T) {
	t.Parallel()
	db, ctx := tresorDB(t, newTestStore(t))
	x := &Generalschluessel{Name: "x", Geheim: "gold"}
	mussEinfuegen(t, db, ctx, x)
	blob, err := sealValue(db.opts.keys, []byte("alt"), cipherUnbound, nil)
	mussOk(t, err)
	_, err = db.q().ExecContext(context.Background(),
		`INSERT INTO "generalschluessel" ("id", "name", "geheim") VALUES ('', 'leer', ?)`, blob)
	mussOk(t, err)
	m := modelVon[Generalschluessel](db)
	if clean, err := db.bindTable(frist(t), m, 10); err != nil || !clean {
		t.Fatalf("bindTable: %v %v", clean, err)
	}
}

func TestVersiegelnUebergehtZeilenOhneSchluessel(t *testing.T) {
	t.Parallel()
	type Karteikarte struct {
		ID   ID `orm:"pk"`
		Name string
	}
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Karteikarte](db, CRUD(), Verified()) }, siegelSchluessel)
	ctx := WithTenant(context.Background(), SingleTenant)
	mussEinfuegen(t, db, ctx, &Karteikarte{Name: "x"})
	_, err := db.q().ExecContext(context.Background(), `INSERT INTO "karteikarte" ("id", "name", "tenant_id")
		SELECT '', "name", "tenant_id" FROM "karteikarte"`)
	mussOk(t, err)
	n, err := db.sealTable(frist(t), modelVon[Karteikarte](db), func(r *sealedRow) bool { return r.invalid != nil })
	if err != nil || n != 0 {
		t.Fatalf("sealTable: %d Zeilen (%v), erwartet 0", n, err)
	}
}

// Ein gesicherter Fortschritt nennt nur den Primärschlüssel; ob alle Zeilen
// darunter erledigt sind, ist offen.
func TestEncryptFieldsSetztEinschliesslichDesGesichertenSchluesselsFort(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	var id ID
	{
		type Merkfach struct {
			ID     ID `orm:"pk"`
			Inhalt string
		}
		db := mussStarten(t, store, func(db *DB) { Register[Merkfach](db, CRUD()) })
		x := &Merkfach{Inhalt: "klartext"}
		mussEinfuegen(t, db, ctx, x)
		id = x.ID
		mussOk(t, db.writeProgress(context.Background(), db.q(), 2, "encrypt:Merkfach.Inhalt", id.String(), 1, "running"))
		mussOk(t, db.Close())
	}
	type Merkfach struct {
		ID     ID     `orm:"pk"`
		Inhalt string `orm:"encrypted"`
	}
	db := mussStarten(t, store, func(db *DB) {
		Register[Merkfach](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[Merkfach]("Inhalt"))
	}, siegelSchluessel)
	if got := mussLesen[Merkfach](t, db, ctx, id); got.Inhalt != "klartext" {
		t.Fatalf("nach dem Fortsetzen: %+v", got)
	}
}

// Ein leerer Binärwert ist eine Zeile wie jede andere.
func TestEncryptFieldsUebernimmtLeereBinaerwerte(t *testing.T) {
	t.Parallel()
	_, _, err := anhangUmstellen(t, []byte{})
	mussOk(t, err)
}
