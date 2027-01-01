package orm

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
)

// EncryptFields unterscheidet Klartext, der nur wie Ciphertext aussieht, von
// Ciphertext, dessen Schlüssel gerade fehlt.

// wieCiphertext baut einen Wert mit dem Aufbau eines Ciphertexts.
func wieCiphertext(version byte, keyID string) string {
	return string([]byte{version, byte(len(keyID))}) + keyID + strings.Repeat("A", 28)
}

type posteingang struct {
	ID    ID `orm:"pk"`
	Owner string
	Text  string
}

func TestEncryptFieldsUebernimmtKlartextDerWieCiphertextAussieht(t *testing.T) {
	t.Parallel()
	werte := map[string]string{
		"bekannte Key-ID, gebunden":   wieCiphertext(cipherBound, "static"),
		"bekannte Key-ID, ungebunden": wieCiphertext(cipherUnbound, "static"),
		"unbekannte Key-ID":           wieCiphertext(cipherBound, "x"),
		"gewöhnlich":                  "hallo",
	}
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	{
		type Postfach posteingang
		db := mussStarten(t, store, func(db *DB) { Register[Postfach](db, CRUD()) })
		for owner, wert := range werte {
			mussEinfuegen(t, db, ctx, &Postfach{Owner: owner, Text: wert})
		}
		mussOk(t, db.Close())
	}
	type Postfach struct {
		ID    ID `orm:"pk"`
		Owner string
		Text  string `orm:"encrypted,lookup"`
	}
	db := mussStarten(t, store, func(db *DB) {
		Register[Postfach](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[Postfach]("Text"))
	}, siegelSchluessel)
	for owner, wert := range werte {
		got, err := Query[Postfach](db, ctx).Where(Eq("Owner", owner)).First()
		if err != nil || got.Text != wert {
			t.Errorf("%s: %+v (%v)", owner, got, err)
		}
	}
}

// anhangUmstellen verschlüsselt einen Bestandswert in einem []byte-Feld.
func anhangUmstellen(t *testing.T, wert []byte) (*DB, ID, error) {
	t.Helper()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	var id ID
	{
		type Anhang struct {
			ID    ID `orm:"pk"`
			Daten []byte
		}
		db := mussStarten(t, store, func(db *DB) { Register[Anhang](db, CRUD()) })
		x := &Anhang{Daten: wert}
		mussEinfuegen(t, db, ctx, x)
		id = x.ID
		mussOk(t, db.Close())
	}
	type Anhang struct {
		ID    ID     `orm:"pk"`
		Daten []byte `orm:"encrypted"`
	}
	db, err := startDB(t, store, func(db *DB) {
		Register[Anhang](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[Anhang]("Daten"))
	}, siegelSchluessel)
	if err == nil {
		got := mussLesen[Anhang](t, db, ctx, id)
		if !bytes.Equal(got.Daten, wert) {
			t.Errorf("Daten: %x, erwartet %x", got.Daten, wert)
		}
	}
	return db, id, err
}

func TestEncryptFieldsBinaerfeld(t *testing.T) {
	t.Parallel()
	t.Run("gewöhnlicher Wert", func(t *testing.T) {
		t.Parallel()
		_, _, err := anhangUmstellen(t, []byte{0, 1, 2, 3})
		mussOk(t, err)
	})
	// Binär gespeichert sieht Klartext wie Ciphertext aus, auch mit bekannter Key-ID.
	for name, keyID := range map[string]string{"bekannte Key-ID": "static", "unbekannte Key-ID": "x"} {
		t.Run(name+" bleibt unentschieden", func(t *testing.T) {
			t.Parallel()
			wert := []byte(wieCiphertext(cipherBound, keyID))
			db, id, err := anhangUmstellen(t, wert)
			if err == nil {
				t.Fatal("unentscheidbarer Wert wurde übernommen")
			}
			for _, teil := range []string{"anhang", id.String(), "Daten"} {
				if !strings.Contains(err.Error(), teil) {
					t.Errorf("Meldung nennt %q nicht: %v", teil, err)
				}
			}
			if strings.Contains(err.Error(), "AAAA") {
				t.Errorf("Meldung nennt den Wert: %v", err)
			}
			if got := rohwert(t, db, "anhang", "daten", id.String()); !bytes.Equal(got, wert) {
				t.Errorf("Wert verändert: %x", got)
			}
		})
	}
}

func fachStand(t *testing.T, db *DB, table string) map[string][]byte {
	t.Helper()
	rows, err := db.q().QueryContext(context.Background(), fmt.Sprintf(`SELECT "owner", "text" FROM %q`, table))
	mussOk(t, err)
	defer rows.Close()
	out := map[string][]byte{}
	for rows.Next() {
		var owner string
		var text []byte
		mussOk(t, rows.Scan(&owner, &text))
		out[owner] = text
	}
	mussOk(t, rows.Err())
	return out
}

type geheimfach struct {
	ID    ID `orm:"pk"`
	Owner string
	Text  string `orm:"encrypted"`
}

// angehalten verschlüsselt geheimfach bis zur Zeile "c" und bricht dort ab;
// start setzt den Schritt mit den genannten Schlüsseln fort.
func angehalten(t *testing.T, keys KeyProvider) (*DB, func(KeyProvider) (*DB, error)) {
	t.Helper()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	var weiter func(*DB)
	{
		type geheimfach posteingang
		alt := mussStarten(t, store, func(db *DB) { Register[geheimfach](db, CRUD()) })
		// Feste Schlüsselfolge: vor dem Halt an "c" sind sicher schon Zeilen umgestellt.
		for i, owner := range []string{"a", "b", "c", "d"} {
			mussEinfuegen(t, alt, ctx, &geheimfach{ID: ID{15: byte(i + 1)}, Owner: owner, Text: "text " + owner})
		}
		weiter = haltAn(t, alt, "geheimfach", "c")
		mussOk(t, alt.Close())
	}
	start := func(keys KeyProvider) (*DB, error) {
		db, err := Open(store(), Encryption(keys))
		mussOk(t, err)
		t.Cleanup(func() { db.Close() })
		Register[geheimfach](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[geheimfach]("Text"))
		return db, db.Migrate(frist(t), MigrationPlan{BatchSize: 1})
	}
	db, err := start(keys)
	if err == nil {
		t.Fatal("Halt blieb ohne Wirkung")
	}
	weiter(db)
	return db, start
}

// bleibtStehen: Migrate bricht mit diesen Schlüsseln ab und ändert keine Zeile.
func bleibtStehen(t *testing.T, db *DB, start func(KeyProvider) (*DB, error), keys KeyProvider) {
	t.Helper()
	vorher := fachStand(t, db, "geheimfach")
	if _, err := start(keys); err == nil {
		t.Error("Migrate lief durch")
	}
	for owner, text := range fachStand(t, db, "geheimfach") {
		if !bytes.Equal(text, vorher[owner]) {
			t.Errorf("Zeile %s verändert", owner)
		}
	}
}

func erwarteTexte(t *testing.T, db *DB) {
	t.Helper()
	all, err := Query[geheimfach](db, WithTenant(context.Background(), SingleTenant)).All()
	mussOk(t, err)
	if len(all) != 4 {
		t.Errorf("%d Zeilen, erwartet 4", len(all))
	}
	for _, p := range all {
		if p.Text != "text "+p.Owner {
			t.Errorf("Zeile %s: %q", p.Owner, p.Text)
		}
	}
}

// schreibeWieAndereInstanz legt in einer Zeile einen Ciphertext mit den
// Schlüsseln einer zweiten Instanz ab.
func schreibeWieAndereInstanz(t *testing.T, db *DB, keys KeyProvider, owner string) {
	t.Helper()
	ctx := context.Background()
	var id string
	mussOk(t, db.q().QueryRowContext(ctx, `SELECT "id" FROM "geheimfach" WHERE "owner" = ?`, owner).Scan(&id))
	cell := modelVon[geheimfach](db).cell(SingleTenant, id)
	enc, err := encryptValue(keys, []byte("text "+owner), cell, "text")
	mussOk(t, err)
	_, err = db.q().ExecContext(ctx, `UPDATE "geheimfach" SET "text" = ? WHERE "id" = ?`, enc, id)
	mussOk(t, err)
}

func TestEncryptFieldsVerschluesseltNieDoppelt(t *testing.T) {
	t.Parallel()
	ersterSchluessel := rotatingKeys{current: "a", keys: map[string][]byte{"a": testKey(1)}}
	fehlt := rotatingKeys{current: "b", keys: map[string][]byte{"b": testKey(2)}}
	vertauscht := rotatingKeys{current: "a", keys: map[string][]byte{"a": testKey(2)}}
	neuer := rotatingKeys{current: "b", keys: map[string][]byte{"a": testKey(1), "b": testKey(2)}}

	for name, keys := range map[string]KeyProvider{"Schlüssel fehlt": fehlt, "Schlüssel vertauscht": vertauscht} {
		t.Run("nach Abbruch mitten im Schritt, "+name, func(t *testing.T) {
			t.Parallel()
			db, start := angehalten(t, ersterSchluessel)
			bleibtStehen(t, db, start, keys)
			db, err := start(ersterSchluessel)
			mussOk(t, err)
			erwarteTexte(t, db)
		})
	}

	t.Run("neuerer Schlüssel einer anderen Instanz", func(t *testing.T) {
		t.Parallel()
		db, start := angehalten(t, ersterSchluessel)
		schreibeWieAndereInstanz(t, db, neuer, "d")
		vorher := fachStand(t, db, "geheimfach")["d"]
		if _, err := start(ersterSchluessel); err == nil {
			t.Fatal("Migrate lief ohne den neueren Schlüssel durch")
		}
		if got := fachStand(t, db, "geheimfach")["d"]; !bytes.Equal(got, vorher) {
			t.Error("Wert der anderen Instanz verändert")
		}
		db, err := start(neuer)
		mussOk(t, err)
		erwarteTexte(t, db)
	})
}

// Der Suchindex lässt sich nur mit dem Schlüssel nachrüsten, der die Spalte verschlüsselt hat.
func TestEncryptFieldsRuestetNichtMitFremdemSchluesselNach(t *testing.T) {
	t.Parallel()
	erster := rotatingKeys{current: "a", keys: map[string][]byte{"a": testKey(1)}}
	for name, keys := range map[string]KeyProvider{
		"Schlüssel fehlt":      rotatingKeys{current: "b", keys: map[string][]byte{"b": testKey(2)}},
		"Schlüssel vertauscht": rotatingKeys{current: "a", keys: map[string][]byte{"a": testKey(2)}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			nachruestenScheitert(t, erster, keys)
		})
	}
}

func nachruestenScheitert(t *testing.T, erster, keys KeyProvider) {
	t.Helper()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	var vorher map[string][]byte
	{
		type Postfach struct {
			ID    ID `orm:"pk"`
			Owner string
			Text  string `orm:"encrypted"`
		}
		db := mussStarten(t, store, func(db *DB) { Register[Postfach](db, CRUD()) }, Encryption(erster))
		mussEinfuegen(t, db, ctx, &Postfach{Owner: "a", Text: "geheim"})
		vorher = fachStand(t, db, "postfach")
		mussOk(t, db.Close())
	}
	type Postfach struct {
		ID    ID `orm:"pk"`
		Owner string
		Text  string `orm:"encrypted,lookup"`
	}
	db, err := startDB(t, store, func(db *DB) {
		Register[Postfach](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[Postfach]("Text"))
	}, Encryption(keys))
	if err == nil {
		t.Fatal("Migrate lief durch")
	}
	if got := fachStand(t, db, "postfach"); !bytes.Equal(got["a"], vorher["a"]) {
		t.Error("Wert verändert")
	}
}
