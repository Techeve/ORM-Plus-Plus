package orm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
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
			blob, err := encryptValue(db.opts.keys, plain, cell, f.column)
			if !gebunden {
				blob, err = sealValue(db.opts.keys, plain, cipherUnbound, nil)
			}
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
	blob := rohwert(t, db, m.table, "geheim", quelle.ID.String())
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

func ungebunden(t *testing.T, db *DB, m *model) int {
	t.Helper()
	cond, args, _ := unboundCond(m)
	ids, err := queryStrings(context.Background(), db.q(), fmt.Sprintf(`SELECT "id" FROM %q WHERE %s`, m.table, cond), args)
	if err != nil {
		t.Fatal(err)
	}
	return len(ids)
}

// Jeder Schreibweg bindet; danach darf es kein altes Format mehr geben.
func TestAlleSchreibwegeBinden(t *testing.T) {
	t.Parallel()
	db, ctx := tresorDB(t, newTestStore(t))
	repo := Repo[Tresor](db)
	a, b, c := &Tresor{Name: "a", Geheim: "1"}, &Tresor{Name: "b", Geheim: "1"}, &Tresor{Name: "c", Geheim: "1"}
	if err := repo.Insert(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err := repo.InsertMany(ctx, []*Tresor{b}); err != nil {
		t.Fatal(err)
	}
	if err := repo.Upsert(ctx, c); err != nil {
		t.Fatal(err)
	}
	c.Geheim = "2"
	if err := repo.Upsert(ctx, c); err != nil {
		t.Fatal(err)
	}
	a.Geheim = "2"
	if err := repo.Update(ctx, a); err != nil {
		t.Fatal(err)
	}
	lies := func() string {
		t.Helper()
		var out []string
		list, err := repo.Query(ctx).OrderBy("Name", Asc).All()
		if err != nil {
			t.Fatal(err)
		}
		for _, x := range list {
			out = append(out, x.Name+x.Geheim+x.Pin)
		}
		return fmt.Sprint(out)
	}
	if got := lies(); got != "[a2 b1 c2]" {
		t.Errorf("nach Insert/Upsert/Update: %s", got)
	}

	// UpdateSet trifft mehrere Zeilen, jede bekommt ihren eigenen Ciphertext.
	n, err := repo.Query(ctx).Where(In("Name", "a", "b")).UpdateSet(Set("Geheim", "3"), Set("Pin", "9"))
	if n != 2 || err != nil {
		t.Fatalf("UpdateSet: %d, %v", n, err)
	}
	if got := lies(); got != "[a39 b39 c2]" {
		t.Errorf("nach UpdateSet: %s", got)
	}
	if n, err := repo.Query(ctx).Where(Eq("Name", "niemand")).UpdateSet(Set("Geheim", "3")); n != 0 || err != nil {
		t.Errorf("UpdateSet ohne Treffer: %d, %v", n, err)
	}
	if n, err := repo.Query(ctx).Where(Eq("Name", "a")).UpdateSet(Set("Notiz", nil)); n != 1 || err != nil {
		t.Errorf("UpdateSet auf nil: %d, %v", n, err)
	}
	if err := db.Tx(ctx, func(tx Tx) error {
		if _, err := Repo[Tresor](tx).Query(ctx).UpdateSet(Set("Geheim", "4")); err != nil {
			return err
		}
		return ErrInvalidValue
	}); err == nil || lies() != "[a39 b39 c2]" {
		t.Errorf("UpdateSet in verworfener Tx: %v, %s", err, lies())
	}

	var auszug bytes.Buffer
	if err := db.Tenants().Export(ctx, SingleTenant, &auszug); err != nil {
		t.Fatal(err)
	}
	ziel, zctx := tresorDB(t, newTestStore(t))
	if err := ziel.Tenants().Import(zctx, SingleTenant, &auszug); err != nil {
		t.Fatal(err)
	}
	if x, err := Query[Tresor](ziel, zctx).Where(Eq("Name", "b")).First(); err != nil || x.Geheim != "3" {
		t.Errorf("nach Import: %+v, %v", x, err)
	}
	for _, d := range []*DB{db, ziel} {
		if n := ungebunden(t, d, modelVon[Tresor](d)); n != 0 {
			t.Errorf("%d Zeilen ungebunden", n)
		}
	}
}

// Migrate bindet den Bestand; mit RequireBound gilt danach nur noch das neue
// Format, und ein untergeschobener alter Wert bekommt keine Bindung mehr.
func TestBestandWirdGebunden(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	db, ctx := tresorDB(t, store)
	m := modelVon[Tresor](db)
	var ids []ID
	for i := range 7 {
		x := &Tresor{Name: fmt.Sprint(i), Geheim: "g" + fmt.Sprint(i)}
		if err := Repo[Tresor](db).Insert(ctx, x); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, x.ID)
	}
	streng := func() (*DB, error) {
		d, err := Open(store(), Encryption(StaticKey(testKey(7)), RequireBound()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { d.Close() })
		Register[Tresor](d, CRUD())
		Register[Generalschluessel](d, CRUD(), TenantFree())
		return d, d.Migrate(bg)
	}

	umschreiben(t, db, m, SingleTenant, false)
	if n := ungebunden(t, db, m); n != 7 {
		t.Fatalf("Ausgangslage: %d ungebunden", n)
	}
	if _, err := streng(); !errors.Is(err, ErrUnboundCiphertext) {
		t.Fatalf("RequireBound vor der Umstellung: %v", err)
	}

	// Ein unlesbarer Wert hält die Umstellung der anderen nicht auf.
	heil := rohwert(t, db, m.table, "geheim", ids[2].String())
	kaputt := append([]byte(nil), heil...)
	kaputt[len(kaputt)-1] ^= 1
	setzeRohwert(t, db, m.table, "geheim", ids[2].String(), kaputt)
	if err := db.reformat(bg, db.bindReformat(), 3); err != nil {
		t.Fatal(err)
	}
	if n := ungebunden(t, db, m); n != 1 {
		t.Errorf("mit unlesbarem Wert: %d ungebunden", n)
	}
	setzeRohwert(t, db, m.table, "geheim", ids[2].String(), heil)
	db, _ = tresorDB(t, store)
	if n := ungebunden(t, db, m); n != 0 {
		t.Errorf("nach dem nächsten Start: %d ungebunden", n)
	}
	for i, id := range ids {
		if x, err := Repo[Tresor](db).Get(ctx, id); err != nil || x.Geheim != "g"+fmt.Sprint(i) {
			t.Errorf("Wert %d: %+v, %v", i, x, err)
		}
	}

	d, err := streng()
	if err != nil {
		t.Fatalf("RequireBound nach der Umstellung: %v", err)
	}
	setzeRohwert(t, db, m.table, "geheim", ids[0].String(), heil)
	if _, err := Repo[Tresor](d).Get(ctx, ids[0]); !errors.Is(err, ErrUnboundCiphertext) {
		t.Errorf("untergeschobener alter Wert: %v", err)
	}
	if _, err := streng(); err != nil {
		t.Errorf("erneuter Start: %v", err)
	}
	if n := ungebunden(t, db, m); n != 1 {
		t.Errorf("untergeschobener Wert wurde gebunden")
	}
}

// Solange eine Instanz läuft, die gebundene Werte nicht lesen kann, startet
// keine, die sie schreibt.
func TestGebundenErstWennAlleLesen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	db, _ := tresorDB(t, store)
	instanz := func(format int, zuletzt time.Time) {
		t.Helper()
		if _, err := db.q().ExecContext(bg, `DELETE FROM ormpp_instances WHERE instance_id = 'alt'`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.q().ExecContext(bg, `INSERT INTO ormpp_instances
			(instance_id, hostname, geo, migration_role, app_version, schema_version, started_at, last_heartbeat, format)
			VALUES ('alt', '', 'local', 0, '', 1, ?, ?, ?)`,
			zuletzt.Format(timeFormat), zuletzt.Format(timeFormat), format); err != nil {
			t.Fatal(err)
		}
	}
	// Wer starten darf, kommt sofort durch; wer warten muss, wird nach kurzer Frist abgebrochen.
	const kurz, reichlich = 500 * time.Millisecond, time.Minute
	start := func(warten time.Duration, opts ...EncryptionOption) error {
		d, err := Open(store(), Encryption(StaticKey(testKey(7)), opts...))
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		Register[Tresor](d, CRUD())
		Register[Generalschluessel](d, CRUD(), TenantFree())
		ctx, stop := context.WithTimeout(bg, warten)
		defer stop()
		return d.awaitBoundReaders(ctx)
	}
	instanz(formatFixedTime, nowUTC())
	if err := start(kurz); err == nil || !strings.Contains(err.Error(), "alt") {
		t.Errorf("neben einer alten Instanz: %v", err)
	}
	instanz(formatFixedTime, nowUTC().Add(-2*instanceTTL))
	if err := start(reichlich); err != nil {
		t.Errorf("neben einer abgestürzten Instanz: %v", err)
	}
	instanz(formatReadsBound, nowUTC())
	if err := start(reichlich); err != nil {
		t.Errorf("neben einer lesenden Instanz: %v", err)
	}
	if err := start(kurz, RequireBound()); err == nil {
		t.Error("RequireBound neben einer Instanz, die noch ungebunden schreibt")
	}
}

// Ein abgeschlossener EncryptFields-Schritt verschlüsselt keinen Klartext mehr,
// auch wenn die Datenbank ihn wieder als offen führt.
func TestRequireBoundLehntKlartextAb(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	type Konto struct {
		ID     ID     `orm:"pk"`
		Geheim string `orm:"encrypted"`
	}
	start := func(opts ...EncryptionOption) (*DB, error) {
		db, err := Open(store(), Encryption(StaticKey(testKey(7)), opts...))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		Register[Konto](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[Konto]("Geheim"))
		return db, db.Migrate(bg)
	}
	db, err := start(RequireBound())
	if err != nil {
		t.Fatal(err)
	}
	x := &Konto{Geheim: "echt"}
	if err := Repo[Konto](db).Insert(ctx, x); err != nil {
		t.Fatal(err)
	}
	zurueck := func() {
		t.Helper()
		for _, stmt := range []string{
			`UPDATE ormpp_schema_state SET schema_version = 1, target_version = 0, phase = 'idle'`,
			`DELETE FROM ormpp_migration_progress`,
		} {
			if _, err := db.q().ExecContext(bg, stmt); err != nil {
				t.Fatal(err)
			}
		}
	}
	zurueck()
	if _, err := start(RequireBound()); err != nil {
		t.Errorf("gebundener Bestand: %v", err)
	}
	zurueck()
	setzeRohwert(t, db, "konto", "geheim", x.ID.String(), []byte("untergeschoben"))
	if _, err := start(RequireBound()); !errors.Is(err, ErrUnboundCiphertext) {
		t.Errorf("Klartext mit RequireBound: %v", err)
	}
	if _, err := start(); err == nil {
		t.Error("Klartext ohne RequireBound nach Abschluss verschlüsselt")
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

// Der Suchindex steht neben dem Wert und ist selbst nicht gebunden. Kopiert
// jemand den Index seiner Adresse in eine fremde Zeile, darf die Suche nach
// der Adresse diese Zeile nicht liefern.
func TestVertauschterSuchindex(t *testing.T) {
	t.Parallel()
	db, ctx := lookupDB(t, newTestStore(t))
	repo := Repo[LoginAccount](db)
	opfer, taeter := &LoginAccount{Name: "admin", Email: "admin@example.org"}, &LoginAccount{Name: "taeter", Email: "Taeter@example.org"}
	for _, e := range []*LoginAccount{opfer, taeter} {
		if err := repo.Insert(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	suchen := map[string]Cond{
		"Eq":        Eq("Email", " taeter@EXAMPLE.org"),
		"In":        In("Email", "taeter@example.org", "niemand@example.org"),
		"And":       And(NotNull("Name"), Eq("Email", "taeter@example.org")),
		"Or":        Or(Eq("Email", "taeter@example.org"), Eq("Note", "taeter@example.org")),
		"And in Or": Or(And(Eq("Email", "taeter@example.org"), NotNull("Name")), Eq("Note", "x")),
	}
	for name, c := range suchen {
		if x, err := repo.Query(ctx).Where(c).First(); err != nil || x.ID != taeter.ID {
			t.Errorf("%s vor dem Tausch: %+v, %v", name, x, err)
		}
	}

	index := rohwert(t, db, "login_account", "email_lookup", taeter.ID.String())
	setzeRohwert(t, db, "login_account", "email_lookup", taeter.ID.String(), nil)
	setzeRohwert(t, db, "login_account", "email_lookup", opfer.ID.String(), index)
	for name, c := range suchen {
		if x, err := repo.Query(ctx).Where(c).First(); err == nil || errors.Is(err, ErrNotFound) {
			t.Errorf("%s nach dem Tausch: %+v, %v", name, x, err)
		}
		for x, err := range repo.Query(ctx).Where(c).Iter() {
			if err == nil {
				t.Errorf("%s nach dem Tausch, Iter: %+v", name, x)
			}
		}
	}
	// Jede Bedingung auf das Suchfeld rechnet den Index aus dem Wert nach.
	for _, c := range []Cond{Or(Eq("Name", "admin"), Eq("Email", "x@example.org")), Not(Eq("Email", "x@example.org"))} {
		if _, err := repo.Query(ctx).Where(c).All(); err == nil {
			t.Errorf("%+v: fremder Index fällt nicht auf", c)
		}
	}
	// Wege ohne das Suchfeld bleiben offen, sonst ließe sich die Zeile nicht reparieren.
	if x, err := repo.Get(ctx, opfer.ID); err != nil || x.Email != "admin@example.org" {
		t.Errorf("Get: %+v, %v", x, err)
	}
	if _, err := repo.Query(ctx).Where(Eq("Name", "admin")).UpdateSet(Set("Email", "admin@example.org")); err != nil {
		t.Errorf("reparieren: %v", err)
	}
	if x, err := repo.Query(ctx).Where(Eq("Email", "admin@example.org")).First(); err != nil || x.ID != opfer.ID {
		t.Errorf("nach der Reparatur: %+v, %v", x, err)
	}
}

// Scheitert UpdateSet mitten in den Zeilen, ist keine geändert, auch wenn die
// Anwendung den Fehler auffängt und ihre Transaktion abschließt.
func TestUpdateSetVerschluesseltGanzOderGarNicht(t *testing.T) {
	t.Parallel()
	db, ctx := lookupDB(t, newTestStore(t))
	repo := Repo[LoginAccount](db)
	for _, n := range []string{"a", "b"} {
		if err := repo.Insert(ctx, &LoginAccount{Name: n, Email: n + "@example.org"}); err != nil {
			t.Fatal(err)
		}
	}
	err := db.Tx(ctx, func(tx Tx) error {
		_, err := Repo[LoginAccount](tx).Query(ctx).UpdateSet(Set("Email", "gleich@example.org"))
		if !errors.Is(err, ErrUniqueConflict) {
			t.Errorf("zwei gleiche Adressen: %v", err)
		}
		return Repo[LoginAccount](tx).Insert(ctx, &LoginAccount{Name: "c", Email: "c@example.org"})
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"a", "b", "c"} {
		if x, err := repo.Query(ctx).Where(Eq("Name", n)).First(); err != nil || x.Email != n+"@example.org" {
			t.Errorf("%s: %+v, %v", n, x, err)
		}
	}
}
