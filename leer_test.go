package orm

import (
	"context"
	"errors"
	"io"
	"testing"
)

// Verschlüsselte Pflichtspalten, die nachträglich dazukommen, werden gefüllt.
// Mit RequireBound gilt danach ein leerer Wert als fehlende Bindung.

var strengerSchluessel = Encryption(StaticKey(testKey(9)), RequireBound())

// nachUebergang lässt die Übergangszeit der Umstellung "fill-empty" verstreichen.
func nachUebergang(t *testing.T, db *DB) {
	t.Helper()
	_, err := db.q().ExecContext(context.Background(),
		`UPDATE ormpp_migration_progress SET last_key = ? WHERE version = 0 AND step LIKE 'fill-empty:%'`,
		nowUTC().Add(-2*reformatSettle).Format(timeFormat))
	mussOk(t, err)
}

func leeren(t *testing.T, db *DB, column string, id ID) {
	t.Helper()
	setzeSpalte(t, db, "kartei", column, id, []byte{})
}

// karteiAlt ist der Stand vor den verschlüsselten Spalten.
func karteiAlt(t *testing.T, store func() Driver) *DB {
	t.Helper()
	type Kartei struct {
		ID    ID `orm:"pk"`
		Owner string
	}
	return mussStarten(t, store, func(db *DB) { Register[Kartei](db, CRUD()) })
}

func karteiAltEinfuegen(t *testing.T, db *DB, name string) ID {
	t.Helper()
	// Wie die alte Instanz: nur ihre Spalten, die neuen füllt die Datenbank.
	id := NewID()
	_, err := db.q().ExecContext(context.Background(),
		`INSERT INTO "kartei" ("id", "owner", "tenant_id") VALUES (?, ?, ?)`, id.String(), name, SingleTenant.String())
	mussOk(t, err)
	return id
}

type Kartei struct {
	ID     ID `orm:"pk"`
	Owner  string
	Geheim string  `orm:"encrypted"`
	Roh    []byte  `orm:"encrypted"`
	Notiz  *string `orm:"encrypted"`
}

func karteiNeu(t *testing.T, store func() Driver, opts OpenOption, model ...ModelOption) *DB {
	t.Helper()
	return mussStarten(t, store, func(db *DB) {
		Register[Kartei](db, CRUD(), model...)
		SchemaVersion(db, 2)
	}, opts)
}

// gefuellteKarteien legt zwei Zeilen an, ergänzt die Spalten und schließt die Migration ab.
func gefuellteKarteien(t *testing.T, store func() Driver, opts OpenOption, model ...ModelOption) (*DB, []ID) {
	t.Helper()
	alt := karteiAlt(t, store)
	ids := []ID{karteiAltEinfuegen(t, alt, "a"), karteiAltEinfuegen(t, alt, "b")}
	mussOk(t, alt.Close())
	db := karteiNeu(t, store, opts, model...)
	mussOk(t, db.FinalizeMigration(context.Background(), 2))
	return db, ids
}

// gefuellt prüft, dass Pflichtspalten Ciphertext tragen und die Zeiger-Spalte nichts.
func gefuellt(t *testing.T, db *DB, ids ...ID) {
	t.Helper()
	ctx := WithTenant(context.Background(), SingleTenant)
	for _, id := range ids {
		for _, column := range []string{"geheim", "roh"} {
			if got := rohwert(t, db, "kartei", column, id.String()); len(got) == 0 || got[0] != cipherBound {
				t.Errorf("%s.%s ist nicht gefüllt: %x", id, column, got)
			}
		}
		if got := rohwert(t, db, "kartei", "notiz", id.String()); got != nil {
			t.Errorf("%s.notiz: %x, erwartet NULL", id, got)
		}
		x := mussLesen[Kartei](t, db, ctx, id)
		if x.Geheim != "" || len(x.Roh) != 0 || x.Notiz != nil {
			t.Errorf("Leerwerte: %+v", x)
		}
	}
}

func TestNachtraeglicheSpaltenWerdenGefuellt(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string]OpenOption{"ohne RequireBound": siegelSchluessel, "mit RequireBound": strengerSchluessel} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ids := gefuellteKarteien(t, newTestStore(t), opts)
			gefuellt(t, db, ids...)
		})
	}
}

// Leere Werte aus früheren Bibliotheksständen halten den Start nicht auf.
func TestLeererBestandStartetUndWirdGefuellt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := gefuellteKarteien(t, store, strengerSchluessel)
	leeren(t, db, "geheim", ids[0])
	leeren(t, db, "notiz", ids[1])
	ctx := WithTenant(context.Background(), SingleTenant)
	mussLesen[Kartei](t, db, ctx, ids[0])
	mussLesen[Kartei](t, db, ctx, ids[1])
	gefuellt(t, karteiNeu(t, store, strengerSchluessel), ids...)
}

// strengeKarteien ist ein Bestand, dessen Übergangszeit vorbei ist.
func strengeKarteien(t *testing.T, store func() Driver, opts OpenOption, model ...ModelOption) (*DB, []ID) {
	t.Helper()
	db, ids := gefuellteKarteien(t, store, opts, model...)
	nachUebergang(t, db)
	mussOk(t, db.Close())
	return karteiNeu(t, store, opts, model...), ids
}

func TestFertigeTabelleLehntLeereWerteAb(t *testing.T) {
	t.Parallel()
	for _, column := range []string{"geheim", "roh", "notiz"} {
		t.Run(column, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			db, ids := strengeKarteien(t, store, strengerSchluessel)
			leeren(t, db, column, ids[0])
			leerWirdAbgelehnt(t, db, ids[0], column)
			mussLesen[Kartei](t, db, WithTenant(context.Background(), SingleTenant), ids[1])
			leerWirdAbgelehnt(t, karteiNeu(t, store, strengerSchluessel), ids[0], column)
		})
	}
}

func leerWirdAbgelehnt(t *testing.T, db *DB, id ID, column string) {
	t.Helper()
	ctx := WithTenant(context.Background(), SingleTenant)
	_, get := Repo[Kartei](db).Get(ctx, id)
	_, all := Query[Kartei](db, ctx).All()
	export := db.Tenants().Export(context.Background(), SingleTenant, io.Discard)
	for weg, err := range map[string]error{"Get": get, "All": all, "Export": export} {
		if !errors.Is(err, ErrUnboundCiphertext) {
			t.Errorf("%s: %v, erwartet ErrUnboundCiphertext", weg, err)
		}
	}
	if got := rohwert(t, db, "kartei", column, id.String()); len(got) != 0 {
		t.Errorf("%s wurde nachträglich gefüllt: %x", column, got)
	}
}

func TestOhneRequireBoundBleibenLeereWerteLesbar(t *testing.T) {
	t.Parallel()
	db, ids := strengeKarteien(t, newTestStore(t), siegelSchluessel)
	leeren(t, db, "geheim", ids[0])
	mussLesen[Kartei](t, db, WithTenant(context.Background(), SingleTenant), ids[0])
}

// Bis zum Abschluss der Migration dürfen Instanzen mit älterem Schema starten.
func TestVorDemAbschlussBleibenLeereWerteLesbar(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := karteiAlt(t, store)
	id := karteiAltEinfuegen(t, alt, "a")
	mussOk(t, alt.Close())
	db := karteiNeu(t, store, strengerSchluessel)
	nachUebergang(t, db)
	db = karteiNeu(t, store, strengerSchluessel)
	leeren(t, db, "geheim", id)
	mussLesen[Kartei](t, db, WithTenant(context.Background(), SingleTenant), id)
}

// Rollendes Upgrade: Die alte Instanz schreibt ohne die neuen Spalten weiter.
func TestZeilenAelterInstanzenWerdenGefuellt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	alt := karteiAlt(t, store)
	db := karteiNeu(t, store, strengerSchluessel)
	erste := karteiAltEinfuegen(t, alt, "erste")
	mussLesen[Kartei](t, db, ctx, erste)
	nachUebergang(t, db)
	db = karteiNeu(t, store, strengerSchluessel)
	gefuellt(t, db, erste)

	zweite := karteiAltEinfuegen(t, alt, "zweite")
	mussLesen[Kartei](t, db, ctx, zweite)
	mussOk(t, alt.Close())
	mussOk(t, db.FinalizeMigration(context.Background(), 2))
	nachUebergang(t, db)
	gefuellt(t, karteiNeu(t, store, strengerSchluessel), erste, zweite)
}

func TestAeltereInstanzImRegisterHaeltDieTabelleOffen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := gefuellteKarteien(t, store, strengerSchluessel)
	nachUebergang(t, db)
	_, err := db.q().ExecContext(context.Background(), `INSERT INTO ormpp_instances
		(instance_id, hostname, geo, migration_role, app_version, schema_version, started_at, last_heartbeat, format)
		VALUES ('alt', '', 'local', 0, '', 1, ?, ?, ?)`,
		nowUTC().Format(timeFormat), nowUTC().Format(timeFormat), currentFormat)
	mussOk(t, err)
	db = karteiNeu(t, store, strengerSchluessel)
	leeren(t, db, "geheim", ids[0])
	mussLesen[Kartei](t, db, WithTenant(context.Background(), SingleTenant), ids[0])
}

// Eine weitere Pflichtspalte beginnt die Tabelle von vorn.
func TestWeitereSpalteNachFertigemStand(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := strengeKarteien(t, store, strengerSchluessel)
	mussOk(t, db.Close())
	type Kartei struct {
		ID     ID `orm:"pk"`
		Owner  string
		Geheim string  `orm:"encrypted"`
		Roh    []byte  `orm:"encrypted"`
		Notiz  *string `orm:"encrypted"`
		Token  string  `orm:"encrypted"`
	}
	start := func() *DB {
		return mussStarten(t, store, func(db *DB) {
			Register[Kartei](db, CRUD())
			SchemaVersion(db, 3)
		}, strengerSchluessel)
	}
	ctx := WithTenant(context.Background(), SingleTenant)
	db = start()
	if x := mussLesen[Kartei](t, db, ctx, ids[0]); x.Token != "" {
		t.Errorf("Token: %q", x.Token)
	}
	if got := rohwert(t, db, "kartei", "token", ids[0].String()); len(got) == 0 {
		t.Error("neue Spalte ist nicht gefüllt")
	}
	leeren(t, db, "token", ids[1])
	mussLesen[Kartei](t, db, ctx, ids[1])

	mussOk(t, db.FinalizeMigration(context.Background(), 3))
	nachUebergang(t, db)
	db = start()
	leeren(t, db, "token", ids[0])
	if _, err := Repo[Kartei](db).Get(ctx, ids[0]); !errors.Is(err, ErrUnboundCiphertext) {
		t.Errorf("leerer Token: %v", err)
	}
}

func TestFuellenBeiVerifiedBleibtGueltig(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := gefuellteKarteien(t, store, strengerSchluessel, Verified(SealOnly()))
	_, err := db.SealExisting(context.Background())
	mussOk(t, err)
	mussOk(t, db.Close())
	db = karteiNeu(t, store, strengerSchluessel, Verified())
	ohneFunde(t, db)
	gefuellt(t, db, ids...)
}

// Eine versiegelte Zeile, deren leere Zellen beim Füllen neu versiegelt werden.
func TestFuellenVersiegeltNeu(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := func() *DB {
		type Kartei struct {
			ID    ID `orm:"pk"`
			Owner string
		}
		db := mussStarten(t, store, func(db *DB) { Register[Kartei](db, CRUD(), Verified()) }, siegelSchluessel)
		mussEinfuegen(t, db, WithTenant(context.Background(), SingleTenant), &Kartei{Owner: "a"})
		return db
	}()
	mussOk(t, alt.Close())
	db := karteiNeu(t, store, strengerSchluessel, Verified())
	ohneFunde(t, db)
	x, err := Query[Kartei](db, WithTenant(context.Background(), SingleTenant)).First()
	mussOk(t, err)
	gefuellt(t, db, x.ID)
}

func TestZweiInstanzenFuellenGemeinsam(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := karteiAlt(t, store)
	var ids []ID
	for range 5 {
		ids = append(ids, karteiAltEinfuegen(t, alt, "x"))
	}
	mussOk(t, alt.Close())
	starts := make(chan error, 2)
	dbs := make([]*DB, 2)
	for i := range dbs {
		db, err := Open(store(), strengerSchluessel)
		mussOk(t, err)
		t.Cleanup(func() { db.Close() })
		Register[Kartei](db, CRUD())
		SchemaVersion(db, 2)
		dbs[i] = db
		go func() { starts <- db.Migrate(frist(t), MigrationPlan{BatchSize: 1}) }()
	}
	mussOk(t, <-starts)
	mussOk(t, <-starts)
	gefuellt(t, dbs[0], ids...)
}

// Eine Zeile, die sich gerade nicht schreiben lässt, bleibt lesbar; der nächste
// Start holt sie nach.
func TestFuellenHoltAbgebrocheneZeilenNach(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := gefuellteKarteien(t, store, strengerSchluessel)
	for _, id := range ids {
		leeren(t, db, "geheim", id)
	}
	_, err := db.q().ExecContext(context.Background(), `UPDATE "kartei" SET "owner" = 'halt' WHERE "id" = ?`, ids[1].String())
	mussOk(t, err)
	weiter := haltAn(t, db, "kartei", "halt")

	start := func() *DB {
		db, err := Open(store(), strengerSchluessel)
		mussOk(t, err)
		t.Cleanup(func() { db.Close() })
		Register[Kartei](db, CRUD())
		SchemaVersion(db, 2)
		mussOk(t, db.Migrate(frist(t), MigrationPlan{BatchSize: 1}))
		return db
	}
	db = start()
	mussLesen[Kartei](t, db, WithTenant(context.Background(), SingleTenant), ids[1])
	if got := rohwert(t, db, "kartei", "geheim", ids[0].String()); len(got) == 0 {
		t.Error("die übrigen Zeilen wurden nicht gefüllt")
	}
	weiter(db)
	gefuellt(t, start(), ids...)
}

// Bricht der Start zwischen dem Zurücksetzen und dem ALTER ab, beginnt die
// Übergangszeit neu; unlesbar wird dabei nichts.
func TestAbbruchNachDemZuruecksetzen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := strengeKarteien(t, store, strengerSchluessel)
	mussOk(t, db.reopenFill(context.Background(), modelVon[Kartei](db)))
	mussOk(t, db.Close())
	db = karteiNeu(t, store, strengerSchluessel)
	leeren(t, db, "geheim", ids[0])
	mussLesen[Kartei](t, db, WithTenant(context.Background(), SingleTenant), ids[0])
}
