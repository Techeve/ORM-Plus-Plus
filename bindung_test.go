package orm

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
)

// Verschlüsselte Felder stehen bewusst auch vor dem Primärschlüssel.
type Tresor struct {
	Pin    string `orm:"encrypted"`
	ID     ID     `orm:"pk"`
	Name   string
	Geheim string  `orm:"encrypted"`
	Notiz  *string `orm:"encrypted"`
}

type Generalschluessel struct {
	ID     ID `orm:"pk"`
	Name   string
	Geheim string `orm:"encrypted"`
}

func tresorDB(t *testing.T, store func() Driver) (*DB, context.Context) {
	t.Helper()
	db, err := Open(store(), Encryption(StaticKey(testKey(7))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	Register[Tresor](db, CRUD())
	Register[Generalschluessel](db, CRUD(), TenantFree())
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return db, WithTenant(context.Background(), SingleTenant)
}

// umschreiben verschlüsselt alle Werte eines Models neu, gebunden oder nicht.
func umschreiben(t *testing.T, db *DB, m *model, tenant ID, gebunden bool) {
	t.Helper()
	bg := context.Background()
	for _, f := range m.fields {
		if !f.encrypted {
			continue
		}
		ids, err := queryStrings(bg, db.q(), fmt.Sprintf(`SELECT %q FROM %q WHERE %q IS NOT NULL`, m.pk.column, m.table, f.column), nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range ids {
			cell := m.cell(tenant, id)
			plain, err := decryptValue(db.opts.keys, rohwert(t, db, m.table, f.column, id), cell, f.column)
			if err != nil {
				t.Fatal(err)
			}
			var aad []byte
			if gebunden {
				if aad, err = cell.aad(f.column); err != nil {
					t.Fatal(err)
				}
			}
			blob, err := encryptValue(db.opts.keys, plain, aad)
			if err != nil {
				t.Fatal(err)
			}
			setzeRohwert(t, db, m.table, f.column, id, blob)
		}
	}
}

func rohwert(t *testing.T, db *DB, table, column, id string) []byte {
	t.Helper()
	var blob []byte
	if err := db.q().QueryRowContext(context.Background(),
		fmt.Sprintf(`SELECT %q FROM %q WHERE "id" = ?`, column, table), id).Scan(&blob); err != nil {
		t.Fatal(err)
	}
	return blob
}

func setzeRohwert(t *testing.T, db *DB, table, column, id string, blob []byte) {
	t.Helper()
	if _, err := db.q().ExecContext(context.Background(),
		fmt.Sprintf(`UPDATE %q SET %q = ? WHERE "id" = ?`, table, column), blob, id); err != nil {
		t.Fatal(err)
	}
}

func modelVon[T any](db *DB) *model { return Repo[T](db).(*repo[T]).m }

// Beide Formate lesen: jede Instanz muss gebundene Werte verstehen, bevor die
// erste sie schreibt.
func TestVerschluesselungBeideFormateLesbar(t *testing.T) {
	t.Parallel()
	db, ctx := tresorDB(t, newTestStore(t))
	notiz := "privat"
	x := &Tresor{Name: "x", Pin: "1234", Geheim: "gold", Notiz: &notiz}
	leer := &Tresor{Name: "leer"}
	frei := &Generalschluessel{Name: "frei", Geheim: "alles"}
	for _, e := range []*Tresor{x, leer} {
		if err := Repo[Tresor](db).Insert(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if err := Repo[Generalschluessel](db).Insert(ctx, frei); err != nil {
		t.Fatal(err)
	}

	for _, gebunden := range []bool{false, true} {
		umschreiben(t, db, modelVon[Tresor](db), SingleTenant, gebunden)
		umschreiben(t, db, modelVon[Generalschluessel](db), SingleTenant, gebunden)

		pruefe := func(weg string, got *Tresor, err error) {
			t.Helper()
			if err != nil || got.Pin != "1234" || got.Geheim != "gold" || got.Notiz == nil || *got.Notiz != notiz {
				t.Errorf("gebunden=%v, %s: %+v, %v", gebunden, weg, got, err)
			}
		}
		got, err := Repo[Tresor](db).Get(ctx, x.ID)
		pruefe("Get", got, err)
		got, err = Query[Tresor](db, ctx).Where(Eq("Name", "x")).First()
		pruefe("Query", got, err)
		for got, err := range Query[Tresor](db, ctx).Where(Eq("Name", "x")).Iter() {
			pruefe("Iter", got, err)
		}
		if got, err := Repo[Tresor](db).Get(ctx, leer.ID); err != nil || got.Geheim != "" || got.Notiz != nil {
			t.Errorf("gebunden=%v, leer: %+v, %v", gebunden, got, err)
		}
		// Ein TenantFree-Model liest gleich, ob ein Tenant im Context steht oder nicht.
		for _, c := range []context.Context{ctx, context.Background()} {
			if got, err := Repo[Generalschluessel](db).Get(c, frei.ID); err != nil || got.Geheim != "alles" {
				t.Errorf("gebunden=%v, TenantFree: %+v, %v", gebunden, got, err)
			}
		}
		var auszug bytes.Buffer
		if err := db.Tenants().Export(ctx, SingleTenant, &auszug); err != nil || !strings.Contains(auszug.String(), "gold") {
			t.Errorf("gebunden=%v, Export: %v", gebunden, err)
		}
	}
}

// Ein gebundener Wert öffnet nur an seiner Stelle.
func TestGebundenerWertAnFremderStelle(t *testing.T) {
	t.Parallel()
	db, ctx := tresorDB(t, newTestStore(t))
	bg := context.Background()
	b, err := db.Tenants().Create(bg, TenantInfo{Name: "B"})
	if err != nil {
		t.Fatal(err)
	}
	ctxB := WithTenant(bg, b.ID)
	quelle, ziel, zielB := &Tresor{Name: "quelle", Geheim: "von mir"}, &Tresor{Name: "ziel", Geheim: "echt"}, &Tresor{Name: "B", Geheim: "echt"}
	frei := &Generalschluessel{Geheim: "echt"}
	for _, err := range []error{
		Repo[Tresor](db).Insert(ctx, quelle), Repo[Tresor](db).Insert(ctx, ziel),
		Repo[Tresor](db).Insert(ctxB, zielB), Repo[Generalschluessel](db).Insert(bg, frei),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	m, mf := modelVon[Tresor](db), modelVon[Generalschluessel](db)
	cell := m.cell(SingleTenant, quelle.ID.String())
	aad, err := cell.aad("geheim")
	if err != nil {
		t.Fatal(err)
	}
	blob, err := encryptValue(db.opts.keys, []byte("von mir"), aad)
	if err != nil {
		t.Fatal(err)
	}
	setzeRohwert(t, db, m.table, "geheim", quelle.ID.String(), blob)
	if got, err := Repo[Tresor](db).Get(ctx, quelle.ID); err != nil || got.Geheim != "von mir" {
		t.Fatalf("eigene Stelle: %+v, %v", got, err)
	}

	lies := func(c context.Context, id ID) error { _, err := Repo[Tresor](db).Get(c, id); return err }
	for _, fall := range []struct {
		name                 string
		table, column, zeile string
		lesen                func() error
	}{
		{name: "andere Zeile", table: m.table, column: "geheim", zeile: ziel.ID.String(), lesen: func() error { return lies(ctx, ziel.ID) }},
		{name: "andere Spalte", table: m.table, column: "pin", zeile: quelle.ID.String(), lesen: func() error { return lies(ctx, quelle.ID) }},
		{name: "anderer Tenant", table: m.table, column: "geheim", zeile: zielB.ID.String(), lesen: func() error { return lies(ctxB, zielB.ID) }},
		{name: "andere Tabelle", table: mf.table, column: "geheim", zeile: frei.ID.String(), lesen: func() error {
			_, err := Repo[Generalschluessel](db).Get(bg, frei.ID)
			return err
		}},
	} {
		alt := rohwert(t, db, fall.table, fall.column, fall.zeile)
		setzeRohwert(t, db, fall.table, fall.column, fall.zeile, blob)
		if err := fall.lesen(); err == nil {
			t.Errorf("%s: kopierter Wert wurde geöffnet", fall.name)
		}
		setzeRohwert(t, db, fall.table, fall.column, fall.zeile, alt)
		if err := fall.lesen(); err != nil {
			t.Errorf("%s: Original nicht mehr lesbar: %v", fall.name, err)
		}
	}

	// Auch die ganze Zeile zu einem anderen Tenant zu schieben fällt auf.
	if _, err := db.q().ExecContext(bg, `UPDATE "tresor" SET tenant_id = ? WHERE "id" = ?`, b.ID.String(), quelle.ID.String()); err != nil {
		t.Fatal(err)
	}
	if err := lies(ctxB, quelle.ID); err == nil {
		t.Error("verschobene Zeile wurde geöffnet")
	}
}

// ReplaceModel und EncryptFields lesen unter der Model-Schicht und müssen
// gebundene Werte trotzdem verstehen.
func TestGebundeneWerteInMigrationen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	keys := Encryption(StaticKey(testKey(7)))
	{
		type Depot struct {
			ID     ID     `orm:"pk"`
			Geheim string `orm:"encrypted"`
			Mail   string `orm:"encrypted"`
		}
		db, err := Open(store(), keys)
		if err != nil {
			t.Fatal(err)
		}
		Register[Depot](db, CRUD())
		SchemaVersion(db, 1)
		if err := db.Migrate(bg); err != nil {
			t.Fatal(err)
		}
		if err := Repo[Depot](db).Insert(ctx, &Depot{Geheim: "gold", Mail: "a@example.org"}); err != nil {
			t.Fatal(err)
		}
		umschreiben(t, db, modelVon[Depot](db), SingleTenant, true)
		db.Close()
	}
	{
		// EncryptFields darf gebundenen Ciphertext nicht für Klartext halten.
		type Depot struct {
			ID     ID     `orm:"pk"`
			Geheim string `orm:"encrypted"`
			Mail   string `orm:"encrypted,lookup"`
		}
		db, err := Open(store(), keys)
		if err != nil {
			t.Fatal(err)
		}
		Register[Depot](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[Depot]("Geheim", "Mail"))
		if err := db.Migrate(bg); err != nil {
			t.Fatal(err)
		}
		got, err := Query[Depot](db, ctx).Where(Eq("Mail", "A@example.org")).First()
		if err != nil || got.Geheim != "gold" {
			t.Fatalf("nach EncryptFields: %+v, %v", got, err)
		}
		if err := db.FinalizeMigration(bg, 2); err != nil {
			t.Fatal(err)
		}
		umschreiben(t, db, modelVon[Depot](db), SingleTenant, true)
		db.Close()
	}
	type DepotV1 struct {
		ID     ID     `orm:"pk"`
		Geheim string `orm:"encrypted"`
		Mail   string `orm:"encrypted,lookup"`
	}
	type Lager struct {
		ID     ID     `orm:"pk"`
		Inhalt string `orm:"encrypted"`
	}
	db, err := Open(store(), keys)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	Register[Lager](db, CRUD())
	SchemaVersion(db, 3)
	MigrationTo(db, 3, ReplaceModel[DepotV1, Lager](func(_ context.Context, old DepotV1) (Lager, error) {
		return Lager{Inhalt: old.Geheim + "/" + old.Mail}, nil
	}))
	if err := db.Migrate(bg); err != nil {
		t.Fatal(err)
	}
	if got, err := Query[Lager](db, ctx).First(); err != nil || got.Inhalt != "gold/a@example.org" {
		t.Fatalf("nach ReplaceModel: %+v, %v", got, err)
	}
}

// Nach einem Rückschritt auf diese Version stimmt "alles gebunden" nicht mehr.
func TestBindungsMarkeNachRueckschritt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	db, _ := tresorDB(t, store)
	if err := db.writeProgress(bg, db.q(), 0, bindStep+":tresor", "", 1, "done"); err != nil {
		t.Fatal(err)
	}
	db, _ = tresorDB(t, store)
	if p, err := db.readProgress(bg, 0, bindStep+":tresor"); p.state != "" || err != nil {
		t.Errorf("Marke steht noch: %+v, %v", p, err)
	}
}

// Auch ohne StartWorkers gilt eine laufende Instanz als lebend.
func TestLebenszeichenOhneWorker(t *testing.T) {
	t.Parallel()
	db, _ := tresorDB(t, newTestStore(t))
	if db.beatCancel == nil {
		t.Fatal("Migrate startet kein Lebenszeichen")
	}
	if err := db.StartWorkers(context.Background()); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if db.beatCancel != nil {
		t.Error("Close beendet es nicht")
	}
}
