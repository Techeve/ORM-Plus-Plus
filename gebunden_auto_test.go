package orm

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// Ist eine Tabelle nachweislich ganz umgestellt, lehnt sie Ungebundenes von selbst ab.

// nachBindung lässt die Übergangszeit der Umstellung "bind-encrypted" verstreichen.
func nachBindung(t *testing.T, db *DB) {
	t.Helper()
	mustExec(t, db, `UPDATE ormpp_migration_progress SET last_key = ? WHERE version = 0 AND step LIKE 'bind-encrypted:%'`,
		nowUTC().Add(-2*reformatSettle).Format(timeFormat))
}

// bestandAlt legt n Zeilen mit ungebundenem Geheimtext an, wie frühere Versionen ihn schrieben.
func bestandAlt(t *testing.T, store func() Driver, n int) (*DB, []ID) {
	t.Helper()
	db, ctx := tresorDB(t, store)
	var ids []ID
	for i := range n {
		x := &Tresor{Name: fmt.Sprint(i), Geheim: "g" + fmt.Sprint(i)}
		mussEinfuegen(t, db, ctx, x)
		ids = append(ids, x.ID)
	}
	umschreiben(t, db, modelVon[Tresor](db), SingleTenant, false)
	return db, ids
}

// umgestellterBestand ist ein gebundener Bestand und ein alter Wert seiner ersten Zeile.
func umgestellterBestand(t *testing.T, store func() Driver) (*DB, []ID, []byte) {
	t.Helper()
	db, ids := bestandAlt(t, store, 3)
	alt := rohwert(t, db, "tresor", "geheim", ids[0].String())
	nachBindung(t, db)
	db, _ = tresorDB(t, store)
	return db, ids, alt
}

func lesenTresor(db *DB, id ID) error {
	_, err := Repo[Tresor](db).Get(WithTenant(context.Background(), SingleTenant), id)
	return err
}

func TestUmgestellteTabelleLehntUngebundenesAb(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids, alt := umgestellterBestand(t, store)
	setzeRohwert(t, db, "tresor", "geheim", ids[1].String(), alt)
	if err := lesenTresor(db, ids[1]); !errors.Is(err, ErrUnboundCiphertext) {
		t.Errorf("Get: %v", err)
	}
	db, _ = tresorDB(t, store)
	if err := lesenTresor(db, ids[1]); !errors.Is(err, ErrUnboundCiphertext) {
		t.Errorf("Get nach dem Neustart: %v", err)
	}
	if got := rohwert(t, db, "tresor", "geheim", ids[1].String()); got[0] != cipherUnbound {
		t.Error("der alte Wert wurde gebunden")
	}
	mussOk(t, lesenTresor(db, ids[2]))
}

func TestFruehererUmgestellterStandBekommtDenVermerk(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids, alt := umgestellterBestand(t, store)
	mustExec(t, db, `DELETE FROM ormpp_migration_progress WHERE step LIKE 'bound-only:%'`)
	db, _ = tresorDB(t, store)
	for _, id := range ids {
		mussOk(t, lesenTresor(db, id))
	}
	setzeRohwert(t, db, "tresor", "geheim", ids[1].String(), alt)
	if err := lesenTresor(db, ids[1]); !errors.Is(err, ErrUnboundCiphertext) {
		t.Errorf("Get: %v", err)
	}
}

func TestTabelleMitRestBleibtLesbar(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids, alt := umgestellterBestand(t, store)
	mustExec(t, db, `DELETE FROM ormpp_migration_progress WHERE step LIKE 'bound-only:%'`)
	setzeRohwert(t, db, "tresor", "geheim", ids[1].String(), alt)
	db, _ = tresorDB(t, store)
	mussOk(t, lesenTresor(db, ids[1]))
}

// Startet wieder eine Instanz, die ungebunden schreibt, ist alles wie vor der Umstellung.
func TestAeltereInstanzHebtDieAblehnungAuf(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids, alt := umgestellterBestand(t, store)
	instanzMitFormat(t, db, formatReadsBound)
	mussOk(t, db.heartbeat(context.Background()))
	setzeRohwert(t, db, "tresor", "geheim", ids[1].String(), alt)
	mussOk(t, lesenTresor(db, ids[1]))
	db, _ = tresorDB(t, store)
	mussOk(t, lesenTresor(db, ids[1]))
}

// Derselbe alte Geheimtext in zwei Spalten oder bei zwei Mandanten wird an keine Stelle gebunden. In
// einer Spalte eines Mandanten stammt er aus einer Massenänderung und gehört in jede der Zeilen.
func TestMehrfacherAlterWert(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	db, ids := bestandAlt(t, store, 5)
	b, err := db.Tenants().Create(bg, TenantInfo{Name: "B"})
	mussOk(t, err)
	fremd := &Tresor{Name: "fremd", Geheim: "x"}
	mussEinfuegen(t, db, WithTenant(bg, b.ID), fremd)
	wert := func(i int) []byte { return rohwert(t, db, "tresor", "geheim", ids[i].String()) }
	setzeRohwert(t, db, "tresor", "geheim", ids[1].String(), wert(0)) // Massenänderung
	setzeRohwert(t, db, "tresor", "pin", ids[2].String(), wert(2))
	setzeRohwert(t, db, "tresor", "geheim", fremd.ID.String(), wert(3))

	db, _ = tresorDB(t, store)

	for i, gebunden := range []bool{true, true, false, false, true} {
		if got := wert(i); (got[0] == cipherBound) != gebunden {
			t.Errorf("Zeile %d: Format %d", i, got[0])
		}
	}
	zweite, err := Repo[Tresor](db).Get(WithTenant(bg, SingleTenant), ids[1])
	if err != nil || zweite.Geheim != "g0" {
		t.Errorf("Wert aus der Massenänderung: %+v %v", zweite, err)
	}
}

// Was einmal gefüllt war, wird nicht wieder gefüllt, auch wenn der Stand verloren geht.
func TestGefuellteSpalteWirdNichtErneutGefuellt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := strengeKarteien(t, store, strengerSchluessel)
	mustExec(t, db, `DELETE FROM ormpp_migration_progress WHERE step LIKE 'fill-empty:%'`)
	leeren(t, db, "geheim", ids[0])
	leerWirdAbgelehnt(t, karteiNeu(t, store, strengerSchluessel), ids[0], "geheim")
}

// Auch die Schritte einer Migration lesen schon mit dem, was nachgewiesen ist.
func TestSchrittLiestGefuellteSpalteStreng(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := strengeKarteien(t, store, strengerSchluessel)
	leeren(t, db, "geheim", ids[0])
	mussOk(t, db.Close())
	var gelesen error
	mussStarten(t, store, func(db *DB) {
		Register[Kartei](db, CRUD())
		SchemaVersion(db, 3)
		MigrationTo(db, 3, BatchScript("lesen", func(context.Context, Batch) error {
			_, gelesen = Repo[Kartei](db).Get(WithTenant(context.Background(), SingleTenant), ids[0])
			return nil
		}))
	}, strengerSchluessel)
	if !errors.Is(gelesen, ErrUnboundCiphertext) {
		t.Errorf("Get im Schritt: %v", gelesen)
	}
}

// instanzMitFormat trägt eine lebende Instanz einer älteren Bibliotheksversion ein.
func instanzMitFormat(t *testing.T, db *DB, format int) {
	t.Helper()
	now := nowUTC().Format(timeFormat)
	mustExec(t, db, `INSERT INTO ormpp_instances
		(instance_id, hostname, geo, migration_role, app_version, schema_version, started_at, last_heartbeat, format)
		VALUES ('alt', '', 'local', 0, '', 1, ?, ?, ?)`, now, now, format)
}
