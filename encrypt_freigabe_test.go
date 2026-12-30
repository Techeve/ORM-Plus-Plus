package orm

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"slices"
	"strings"
	"testing"
)

// EncryptFields verschlüsselt Klartext nur, solange die Umstellung der Spalte läuft.

func zuruecksetzen(t *testing.T, db *DB) {
	t.Helper()
	for _, stmt := range []string{
		`UPDATE ormpp_schema_state SET schema_version = 1, target_version = 0, phase = 'idle'`,
		`DELETE FROM ormpp_migration_progress`,
	} {
		_, err := db.q().ExecContext(context.Background(), stmt)
		mussOk(t, err)
	}
}

// offeneFreigaben sind die Spalten, deren Umstellung als laufend vermerkt ist.
func offeneFreigaben(t *testing.T, db *DB) []string {
	t.Helper()
	steps, err := queryStrings(context.Background(), db.q(),
		`SELECT step FROM ormpp_migration_progress WHERE step LIKE 'encrypt-open:%' ORDER BY step`, nil)
	mussOk(t, err)
	return steps
}

type Beutel struct {
	ID    ID     `orm:"pk"`
	Fach  string `orm:"required"`
	Code  string `orm:"encrypted"`
	Daten []byte `orm:"encrypted"`
	Mail  string `orm:"encrypted,lookup"`
}

var beutelFelder = []string{"Code", "Daten", "Mail"}

// beutelAlt legt Klartextzeilen an und liefert ihre IDs in Schlüsselreihenfolge.
func beutelAlt(t *testing.T, store func() Driver, rows int) []ID {
	t.Helper()
	type Beutel struct {
		ID    ID     `orm:"pk"`
		Fach  string `orm:"required"`
		Code  string
		Daten []byte
		Mail  string
	}
	db := mussStarten(t, store, func(db *DB) { Register[Beutel](db, CRUD()) })
	var ids []ID
	for i := range rows {
		x := &Beutel{Fach: string(rune('a' + i)), Code: "code", Daten: []byte("daten"), Mail: "a@b.de"}
		mussEinfuegen(t, db, WithTenant(context.Background(), SingleTenant), x)
		ids = append(ids, x.ID)
	}
	slices.SortFunc(ids, func(a, b ID) int { return bytes.Compare(a[:], b[:]) })
	mussOk(t, db.Close())
	return ids
}

func beutelNeu(t *testing.T, store func() Driver, opts ...OpenOption) (*DB, error) {
	t.Helper()
	db, err := Open(store(), append([]OpenOption{siegelSchluessel}, opts...)...)
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Beutel](db, CRUD())
	SchemaVersion(db, 2)
	MigrationTo(db, 2, EncryptFields[Beutel](beutelFelder...))
	return db, db.Migrate(frist(t), MigrationPlan{BatchSize: 1})
}

func umgestellt(t *testing.T, store func() Driver, rows int) (*DB, []ID) {
	t.Helper()
	ids := beutelAlt(t, store, rows)
	db, err := beutelNeu(t, store)
	mussOk(t, err)
	return db, ids
}

// abgelehnt: Migrate scheitert, nennt die Stelle und lässt den Wert stehen.
func abgelehnt(t *testing.T, store func() Driver, column, feld string, id ID) {
	t.Helper()
	db, err := beutelNeu(t, store)
	if err == nil {
		t.Fatalf("%s: Klartext wurde verschlüsselt", feld)
	}
	for _, teil := range []string{"beutel", id.String(), feld} {
		if !strings.Contains(err.Error(), teil) {
			t.Errorf("Meldung nennt %q nicht: %v", teil, err)
		}
	}
	if strings.Contains(err.Error(), "neuer wert") {
		t.Errorf("Meldung nennt den Wert: %v", err)
	}
	if got := rohwert(t, db, "beutel", column, id.String()); string(got) != "neuer wert" {
		t.Errorf("%s verändert: %x", feld, got)
	}
}

func TestEncryptFieldsNachAbschlussOhneNeuenKlartext(t *testing.T) {
	t.Parallel()
	for _, feld := range beutelFelder {
		column := strings.ToLower(feld)
		t.Run(feld, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			db, ids := umgestellt(t, store, 3)
			if got := offeneFreigaben(t, db); len(got) != 0 {
				t.Errorf("nach Abschluss noch freigegeben: %v", got)
			}
			zuruecksetzen(t, db)
			setzeRohwert(t, db, "beutel", column, ids[1].String(), []byte("neuer wert"))
			abgelehnt(t, store, column, feld, ids[1])
		})
	}
}

// Auch wenn nur noch die letzte Zeile Ciphertext trägt.
func TestEncryptFieldsSuchtInAllenStapeln(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := umgestellt(t, store, 4)
	zuruecksetzen(t, db)
	for _, id := range ids[:3] {
		setzeRohwert(t, db, "beutel", "code", id.String(), []byte("neuer wert"))
	}
	abgelehnt(t, store, "code", "Code", ids[0])
}

func TestEncryptFieldsErneutOhneKlartext(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := umgestellt(t, store, 3)
	vorher := rohwert(t, db, "beutel", "code", ids[0].String())
	zuruecksetzen(t, db)
	db, err := beutelNeu(t, store)
	mussOk(t, err)
	if got := rohwert(t, db, "beutel", "code", ids[0].String()); !bytes.Equal(got, vorher) {
		t.Error("gültiger Ciphertext wurde neu geschrieben")
	}
}

// Die Freigabe übersteht den Abbruch und endet mit dem Schritt.
func TestEncryptFieldsFreigabeBisZumAbschluss(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ids := beutelAlt(t, store, 4)
	weiter := haltBeutel(t, store, ids[2])

	db, err := beutelNeu(t, store)
	if err == nil {
		t.Fatal("Halt blieb ohne Wirkung")
	}
	want := []string{"encrypt-open:beutel.code", "encrypt-open:beutel.daten", "encrypt-open:beutel.mail"}
	if got := offeneFreigaben(t, db); !slices.Equal(got, want) {
		t.Fatalf("Freigaben: %v", got)
	}
	weiter(db)
	db, err = beutelNeu(t, store)
	mussOk(t, err)
	if got := offeneFreigaben(t, db); len(got) != 0 {
		t.Errorf("nach Abschluss noch freigegeben: %v", got)
	}
	all, err := Query[Beutel](db, WithTenant(context.Background(), SingleTenant)).Where(Eq("Mail", "a@b.de")).All()
	if err != nil || len(all) != 4 {
		t.Fatalf("%d Zeilen (%v)", len(all), err)
	}
}

// haltBeutel lässt jede Änderung an dieser Zeile scheitern.
func haltBeutel(t *testing.T, store func() Driver, id ID) (weiter func(*DB)) {
	t.Helper()
	db, err := Open(store())
	mussOk(t, err)
	defer db.Close()
	_, err = db.q().ExecContext(context.Background(), `UPDATE "beutel" SET "fach" = 'halt' WHERE "id" = ?`, id.String())
	mussOk(t, err)
	return haltAnSpalte(t, db, "beutel", "fach", "halt")
}

// Eine Freigabe zählt nur, wenn die Anwendung sie für diese Stelle ausgestellt hat.
func TestEncryptFieldsFremdeFreigabeZaehltNicht(t *testing.T) {
	t.Parallel()
	const step = "encrypt-open:beutel.code"
	keys := StaticKey(testKey(9))
	ungebunden, err := sealValue(keys, []byte(step), cipherUnbound, nil)
	mussOk(t, err)
	andereStelle, err := encryptValue(keys, []byte(step), cellRef{table: "beutel", pk: "1"}, "code")
	mussOk(t, err)
	fremderSchluessel, err := encryptValue(StaticKey(testKey(8)), []byte(step), cellRef{table: "ormpp_migration_progress", pk: "2/" + step}, "last_key")
	mussOk(t, err)

	for name, inhalt := range map[string]string{
		"ungebunden":        base64.StdEncoding.EncodeToString(ungebunden),
		"andere Stelle":     base64.StdEncoding.EncodeToString(andereStelle),
		"fremder Schlüssel": base64.StdEncoding.EncodeToString(fremderSchluessel),
		"unlesbar":          "keine Freigabe",
		"leer":              "",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			db, ids := umgestellt(t, store, 2)
			zuruecksetzen(t, db)
			setzeRohwert(t, db, "beutel", "code", ids[0].String(), []byte("neuer wert"))
			mussOk(t, db.writeProgress(context.Background(), db.q(), 2, step, inhalt, 0, "open"))
			abgelehnt(t, store, "code", "Code", ids[0])
		})
	}
}

func TestEncryptFieldsNachBatchScript(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	beutelAlt(t, store, 3)
	db, err := Open(store(), siegelSchluessel)
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Beutel](db, CRUD())
	SchemaVersion(db, 3)
	MigrationTo(db, 2, BatchScript("vorarbeit", func(c context.Context, _ Batch) error {
		return Repo[Beutel](db).Insert(ctx, &Beutel{Fach: "neu", Code: "code", Daten: []byte("daten"), Mail: "a@b.de"})
	}))
	MigrationTo(db, 3, EncryptFields[Beutel](beutelFelder...))
	mussOk(t, db.Migrate(frist(t)))
	all, err := Query[Beutel](db, ctx).Where(Eq("Mail", "a@b.de")).All()
	if err != nil || len(all) != 4 {
		t.Fatalf("%d Zeilen (%v)", len(all), err)
	}
}

// Zwei Versionen nennen dasselbe Feld und werden in einem Lauf durchschritten.
func TestEncryptFieldsZweiVersionenInEinemLauf(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	beutelAlt(t, store, 3)
	db := mussStarten(t, store, func(db *DB) {
		Register[Beutel](db, CRUD())
		SchemaVersion(db, 3)
		MigrationTo(db, 2, EncryptFields[Beutel](beutelFelder...))
		MigrationTo(db, 3, EncryptFields[Beutel]("Mail"))
	}, siegelSchluessel)
	if got := offeneFreigaben(t, db); len(got) != 0 {
		t.Errorf("nach Abschluss noch freigegeben: %v", got)
	}
}

type Schatulle struct {
	ID  ID     `orm:"pk"`
	Alt string `orm:"encrypted"`
	Neu string `orm:"encrypted"`
}

// schatulleVorher hat ein schon verschlüsseltes und ein offenes Feld.
func schatulleVorher(t *testing.T, store func() Driver, neu string, opts OpenOption) (*DB, ID) {
	t.Helper()
	type Schatulle struct {
		ID  ID     `orm:"pk"`
		Alt string `orm:"encrypted"`
		Neu string
	}
	db := mussStarten(t, store, func(db *DB) { Register[Schatulle](db, CRUD()) }, opts)
	x := &Schatulle{Alt: "alt", Neu: neu}
	mussEinfuegen(t, db, WithTenant(context.Background(), SingleTenant), x)
	return db, x.ID
}

func schatulleNachher(t *testing.T, store func() Driver, opts OpenOption) (*DB, error) {
	t.Helper()
	return startDB(t, store, func(db *DB) {
		Register[Schatulle](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[Schatulle]("Alt", "Neu"))
	}, opts)
}

func TestEncryptFieldsMitAltenUndNeuenFeldern(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt, id := schatulleVorher(t, store, "neu", siegelSchluessel)
	mussOk(t, alt.Close())
	db, err := schatulleNachher(t, store, siegelSchluessel)
	mussOk(t, err)
	x := mussLesen[Schatulle](t, db, WithTenant(context.Background(), SingleTenant), id)
	if x.Alt != "alt" || x.Neu != "neu" {
		t.Errorf("%+v", x)
	}
}

// Ein neu verschlüsseltes Feld mit leerem Wert, obwohl die Tabelle schon gefüllt war.
func TestEncryptFieldsLeererWertInNeuemFeld(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt, id := schatulleVorher(t, store, "", strengerSchluessel)
	nachUebergang(t, alt)
	mussOk(t, alt.Close())
	{
		type Schatulle struct {
			ID  ID     `orm:"pk"`
			Alt string `orm:"encrypted"`
			Neu string
		}
		db := mussStarten(t, store, func(db *DB) { Register[Schatulle](db, CRUD()) }, strengerSchluessel)
		mussOk(t, db.Close())
	}
	db, err := schatulleNachher(t, store, strengerSchluessel)
	mussOk(t, err)
	x := mussLesen[Schatulle](t, db, WithTenant(context.Background(), SingleTenant), id)
	if x.Alt != "alt" || x.Neu != "" {
		t.Errorf("%+v", x)
	}
}

func TestEncryptFieldsFuelltInGefuellterTabelleNichtNach(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := umgestellt(t, store, 2)
	mussOk(t, db.FinalizeMigration(context.Background(), 2))
	nachUebergang(t, db)
	mussOk(t, db.Close())
	db, err := beutelNeu(t, store, Encryption(StaticKey(testKey(9)), RequireBound()))
	mussOk(t, err)
	for _, stmt := range []string{
		`UPDATE ormpp_schema_state SET schema_version = 1`,
		`DELETE FROM ormpp_migration_progress WHERE version > 0`,
	} {
		_, err := db.q().ExecContext(context.Background(), stmt)
		mussOk(t, err)
	}
	setzeRohwert(t, db, "beutel", "code", ids[0].String(), []byte{})
	_, err = beutelNeu(t, store, Encryption(StaticKey(testKey(9)), RequireBound()))
	if !errors.Is(err, ErrUnboundCiphertext) {
		t.Errorf("leerer Wert nach Abschluss: %v", err)
	}
	if got := rohwert(t, db, "beutel", "code", ids[0].String()); len(got) != 0 {
		t.Errorf("wurde verschlüsselt: %x", got)
	}
}

// Die Freigaben zählen nicht zum Fortschritt der Migration.
func TestEncryptFieldsFreigabeZaehltNichtZumFortschritt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ids := beutelAlt(t, store, 2)
	haltBeutel(t, store, ids[1])
	db, err := beutelNeu(t, store)
	if err == nil {
		t.Fatal("Halt blieb ohne Wirkung")
	}
	mussOk(t, db.writeProgress(context.Background(), db.q(), 2, "script:fertig", "", 0, "done"))
	status, err := db.MigrationStatus(context.Background())
	if err != nil || status.Geo["local"].Percent != 50 {
		t.Errorf("Fortschritt %v (%v), erwartet 50", status.Geo["local"].Percent, err)
	}
}
