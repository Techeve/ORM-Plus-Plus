package orm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
)

type siegelForm struct {
	A float64
	B string
	C []int
}

// Siegel trägt jede Feldart; der Primärschlüssel steht bewusst nicht vorne.
type Siegel struct {
	Name      string
	ID        ID `orm:"pk"`
	Titel     *string
	Aktiv     bool
	Zahl      int
	Klein     uint32
	Preis     float64
	Wann      time.Time
	Bezug     ID
	Partner   *ID
	Meta      map[string]any `orm:"json"`
	Liste     []float64      `orm:"json"`
	Form      siegelForm     `orm:"json"`
	Daten     []byte
	Geheim    string    `orm:"encrypted"`
	Mail      string    `orm:"encrypted,lookup"`
	Status    string    `orm:"enum=offen|zu,default=offen"`
	Version   int       `orm:"version"`
	Geaendert time.Time `orm:"autoupdate"`
	Fest      string    `orm:"immutable"`
}

type Abteilung struct {
	ID   ID `orm:"pk"`
	Name string
}

type Mitarbeiter struct {
	ID        ID `orm:"pk"`
	Name      string
	Abteilung *ID `orm:"ref=Abteilung,ondelete=setnull"`
	Chef      *ID `orm:"ref=Mitarbeiter,ondelete=setnull"`
}

type Haus struct {
	ID   ID `orm:"pk"`
	Name string
}

type Raum struct {
	ID    ID  `orm:"pk"`
	Haus  ID  `orm:"ref=Haus,ondelete=cascade"`
	Neben *ID `orm:"ref=Raum,ondelete=cascade"`
}

type Geraet struct {
	ID   ID `orm:"pk"`
	Name string
	Raum *ID `orm:"ref=Raum,ondelete=setnull"`
}

type Tarif struct {
	ID   ID `orm:"pk"`
	Name string
}

type Abonnent struct {
	ID    ID  `orm:"pk"`
	Tarif *ID `orm:"ref=Tarif,ondelete=setnull"`
}

// --- Helfer ---

// startDB öffnet eine App-Generation; setup registriert ihre Modelle.
func startDB(t *testing.T, store func() Driver, setup func(*DB), opts ...OpenOption) (*DB, error) {
	t.Helper()
	db, err := Open(store(), opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	setup(db)
	return db, db.Migrate(context.Background())
}

func mussStarten(t *testing.T, store func() Driver, setup func(*DB), opts ...OpenOption) *DB {
	t.Helper()
	db, err := startDB(t, store, setup, opts...)
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return db
}

func siegelSetup(opts ...ModelOption) func(*DB) {
	return func(db *DB) { Register[Siegel](db, CRUD(), opts...) }
}

var siegelSchluessel = Encryption(StaticKey(testKey(9)))

func siegelDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db := mussStarten(t, newTestStore(t), siegelSetup(Verified()), siegelSchluessel)
	return db, WithTenant(context.Background(), SingleTenant)
}

func neuesSiegel(name string) *Siegel {
	titel, partner := "Titel", NewID()
	return &Siegel{
		Name: name, Titel: &titel, Aktiv: true, Zahl: -7, Klein: math.MaxUint32, Preis: 3.0,
		Wann: time.Date(2026, 3, 4, 5, 6, 7, 100_000_000, time.UTC), Bezug: NewID(), Partner: &partner,
		Meta:  map[string]any{"eins": 1.0, "gross": 1e21, "klein": 1e-7, "null": math.Copysign(0, -1), "text": "<ü&\u2028>"},
		Liste: []float64{1, 2.5, 1e300}, Form: siegelForm{A: 1e21, B: "b", C: []int{1, 12}},
		Daten: []byte{0, 1, 2}, Geheim: "gold", Mail: "a@example.org", Fest: "bleibt",
	}
}

func setzeSpalte(t *testing.T, db *DB, table, column string, id ID, v any) {
	t.Helper()
	res, err := db.q().ExecContext(context.Background(),
		fmt.Sprintf(`UPDATE %q SET %q = ? WHERE "id" = ?`, table, column), v, id.String())
	if err != nil {
		t.Fatalf("%s.%s setzen: %v", table, column, err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("%s.%s setzen traf %d Zeilen (%v)", table, column, n, err)
	}
}

func spalte(t *testing.T, db *DB, table, column string, id ID) string {
	t.Helper()
	var v any
	if err := db.q().QueryRowContext(context.Background(),
		fmt.Sprintf(`SELECT %q FROM %q WHERE "id" = ?`, column, table), id.String()).Scan(&v); err != nil {
		t.Fatalf("%s.%s lesen: %v", table, column, err)
	}
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return fmt.Sprint(v)
}

func mussIntegritaet(t *testing.T, was string, err error) {
	t.Helper()
	if !errors.Is(err, ErrIntegrity) {
		t.Fatalf("%s: %v, erwartet ErrIntegrity", was, err)
	}
}

func mussOk(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func mussEinfuegen[T any](t *testing.T, db *DB, ctx context.Context, rows ...*T) {
	t.Helper()
	for _, e := range rows {
		if err := Repo[T](db).Insert(ctx, e); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
}

func mussLesen[T any](t *testing.T, db *DB, ctx context.Context, id ID) *T {
	t.Helper()
	e, err := Repo[T](db).Get(ctx, id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	return e
}

func ohneFunde(t *testing.T, db *DB) {
	t.Helper()
	funde, err := db.VerifyIntegrity(context.Background())
	if err != nil || len(funde) != 0 {
		t.Fatalf("VerifyIntegrity: %+v (%v), erwartet keine Funde", funde, err)
	}
}

// --- Format und Normalform ---

func TestSiegelNormalform(t *testing.T) {
	t.Parallel()
	form := func(kind decKind, raw any) string {
		out, err := appendForm(nil, kind, raw)
		if err != nil {
			t.Fatalf("appendForm(%d, %v): %v", kind, raw, err)
		}
		return string(out)
	}
	gleich := []struct {
		kind decKind
		a, b any
	}{
		{dBytes, []byte{}, nil}, {dBytes, nil, ""}, {dString, "x", []byte("x")},
		{dTime, "2026-01-02T03:04:05.5Z", "2026-01-02T03:04:05.500000000Z"},
		{dBool, int64(1), true}, {dInt, int64(5), 5},
		{dFloat, int64(3), 3.0}, {dFloat, math.Copysign(0, -1), 0.0}, {dFloat, math.NaN(), nil},
		{dJSON, "null", nil}, {dJSON, `{"b":1,"a":2}`, []byte(`{"a": 2, "b": 1.0}`)},
		{dJSON, `{"a:\"":":\\"}`, `{"a:\u0022": ":\u005c"}`}, {dJSON, `1e21`, `1000000000000000000000`},
		{dJSON, `1.0`, `1e0`}, {dJSON, `-0.0`, `0`}, {dJSON, `0.050`, `5E-2`}, {dJSON, `"\u0041"`, `"A"`},
		{dJSON, `10e1000000000`, `1e1000000001`},
	}
	for _, c := range gleich {
		if form(c.kind, c.a) != form(c.kind, c.b) {
			t.Errorf("Art %d: %v und %v sollten gleich sein", c.kind, c.a, c.b)
		}
	}
	verschieden := []struct {
		kind decKind
		a, b any
	}{
		{dString, "a", "b"}, {dString, nil, ""}, {dTime, "2026-01-02T03:04:05Z", "2026-01-02T04:04:05+01:00"}, {dInt, int64(0), nil}, {dFloat, 1.0, -1.0},
		{dJSON, `"1"`, `1`}, {dJSON, `[1,2]`, `[12]`}, {dJSON, `[[1],2]`, `[[1,2]]`},
		{dJSON, `{"a":null}`, `{}`}, {dJSON, `[]`, `{}`}, {dJSON, `[]`, `null`}, {dJSON, `true`, `false`},
		{dJSON, `{"a":"b"}`, `{"ab":""}`}, {dJSON, `10`, `1`}, {dJSON, `-1`, `1`},
		{dJSON, `1e1000000000`, `1e999999999`},
	}
	for _, c := range verschieden {
		if form(c.kind, c.a) == form(c.kind, c.b) {
			t.Errorf("Art %d: %v und %v sollten verschieden sein", c.kind, c.a, c.b)
		}
	}
	kaputt := []struct {
		kind decKind
		raw  any
	}{
		{dJSON, `{`}, {dJSON, `1 2`}, {dJSON, `{"a":1,"a":2}`}, {dJSON, `[{"a":{"b":1},"a":{}}]`}, {dJSON, `[1]x`}, {dJSON, `1e999999999999999999`},
		{dInt, 1.5}, {dInt, "1"}, {dString, int64(1)}, {dFloat, "1"}, {dOther, "x"},
	}
	for _, c := range kaputt {
		if _, err := appendForm(nil, c.kind, c.raw); err == nil {
			t.Errorf("Art %d: %v muss scheitern", c.kind, c.raw)
		}
	}
}

func TestSiegelParserHaeltMuellAus(t *testing.T) {
	t.Parallel()
	entries := []macEntry{{}, {}}
	gut := append(encodeRowMAC(keyFromEncryption, "k", entries), make([]byte, 32)...)
	if mac, ok := parseRowMAC(gut); !ok || mac.keyID != "k" || len(mac.entries) != 2 {
		t.Fatalf("gültiger Blob: %+v %v", mac, ok)
	}
	for n := range len(gut) {
		if _, ok := parseRowMAC(gut[:n]); ok {
			t.Fatalf("auf %d Bytes gekürzter Blob wurde angenommen", n)
		}
	}
	if _, ok := parseRowMAC(append(slices.Clone(gut), 0)); ok {
		t.Fatal("verlängerter Blob wurde angenommen")
	}
	for range 20000 {
		blob := make([]byte, rand.IntN(120))
		for i := range blob {
			blob[i] = byte(rand.Uint32())
		}
		if len(blob) > 2 && rand.IntN(2) == 0 {
			blob[0], blob[1] = rowMACFormat, 0 // tiefer in den Parser
		}
		parseRowMAC(blob) // darf nicht in Panik geraten
	}
}

// --- Alle Feldarten ---

func TestSiegelAlleFeldarten(t *testing.T) {
	t.Parallel()
	db, ctx := siegelDB(t)
	repo := Repo[Siegel](db)
	x := neuesSiegel("x")
	leer := &Siegel{Name: "leer", Daten: []byte{}}
	mussEinfuegen(t, db, ctx, x, leer)
	mussOk(t, repo.InsertMany(ctx, []*Siegel{neuesSiegel("m1"), neuesSiegel("m2")}))

	for _, preis := range []float64{3.0, math.Copysign(0, -1), 1e300, 0.1, 9007199254740993} {
		x = mussLesen[Siegel](t, db, ctx, x.ID)
		x.Preis = preis
		mussOk(t, repo.Update(ctx, x))
		if got := mussLesen[Siegel](t, db, ctx, x.ID); got.Preis != preis {
			t.Fatalf("Preis %v gelesen als %v", preis, got.Preis)
		}
	}

	x = mussLesen[Siegel](t, db, ctx, x.ID)
	x.Name, x.Titel, x.Partner, x.Meta, x.Liste, x.Daten, x.Mail = "y", nil, nil, nil, []float64{}, []byte{}, ""
	mussOk(t, repo.Update(ctx, x))
	mussLesen[Siegel](t, db, ctx, x.ID)

	// Upsert: vorhandene und neue Zeile.
	vorher := x.Version
	x.Name, x.Meta = "z", map[string]any{"a": []any{1.0, "1", nil, true}}
	mussOk(t, repo.Upsert(ctx, x))
	if x.Version != vorher+1 {
		t.Fatalf("Version nach Upsert %d, erwartet %d", x.Version, vorher+1)
	}
	if got := mussLesen[Siegel](t, db, ctx, x.ID); got.Name != "z" || got.Version != x.Version {
		t.Fatalf("nach Upsert: %+v", got)
	}
	neu := neuesSiegel("neu")
	mussOk(t, repo.Upsert(ctx, neu))
	mussLesen[Siegel](t, db, ctx, neu.ID)

	partner := NewID()
	n, err := Query[Siegel](db, ctx).Where(Eq("ID", x.ID)).UpdateSet(
		Set("Name", "u"), Set("Titel", "t"), Set("Aktiv", false), Set("Zahl", int32(12)),
		Set("Klein", uint32(4)), Set("Preis", 7), Set("Wann", time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)),
		Set("Bezug", ID{}), Set("Partner", &partner), Set("Meta", map[string]any{"k": 1e21}),
		Set("Liste", []float64{4}), Set("Form", siegelForm{B: "c"}), Set("Daten", []byte{9}),
		Set("Geheim", "silber"), Set("Mail", "b@example.org"), Set("Status", "zu"),
	)
	if err != nil || n != 1 {
		t.Fatalf("UpdateSet: %d %v", n, err)
	}
	got := mussLesen[Siegel](t, db, ctx, x.ID)
	if got.Name != "u" || got.Zahl != 12 || got.Geheim != "silber" || got.Status != "zu" || got.Version != x.Version+1 {
		t.Fatalf("nach UpdateSet: %+v", got)
	}
	if n, err := Query[Siegel](db, ctx).UpdateSet(Set("Zahl", 1), Set("Geheim", "alle"), Set("Daten", []byte{})); err != nil || n != 5 {
		t.Fatalf("UpdateSet über alle: %d %v", n, err)
	}

	alle, err := Query[Siegel](db, ctx).All()
	if err != nil || len(alle) != 5 {
		t.Fatalf("All: %d %v", len(alle), err)
	}
	for _, err := range Query[Siegel](db, ctx).Iter() {
		mussOk(t, err)
	}
	if _, err := Query[Siegel](db, ctx).Where(Eq("Mail", "b@example.org")).First(); err != nil {
		t.Fatalf("First über Lookup: %v", err)
	}
	ohneFunde(t, db)
}

// --- Manipulationen ---

// andererWert ersetzt je Spalte den Inhalt durch einen gültigen anderen.
var andererWert = map[string]any{
	"name": "fremd", "id": nil, "titel": "fremd", "aktiv": int64(0), "zahl": int64(8), "klein": int64(8),
	"preis": 4.5, "wann": "2030-01-01T00:00:00.000000000Z", "bezug": "fremd", "partner": "fremd",
	"meta": `{"eins":2}`, "liste": `[1]`, "form": `{"A":2}`, "daten": []byte("x"), "geheim": []byte("x"),
	"mail": []byte("x"), "status": "zu", "version": int64(99), "geaendert": "2030-01-01T00:00:00.000000000Z",
	"fest": "fremd", "mail_lookup": []byte("x"),
}

func TestSiegelJedeSpalteFaelltAuf(t *testing.T) {
	t.Parallel()
	db, ctx := siegelDB(t)
	for _, col := range modelVon[Siegel](db).macCols {
		wert, bekannt := andererWert[col.name]
		if !bekannt {
			t.Fatalf("Spalte %s fehlt in andererWert", col.name)
		}
		x := neuesSiegel(col.name)
		mussEinfuegen(t, db, ctx, x)
		id := x.ID
		if col.name == "id" {
			id = NewID()
			wert = id.String()
		}
		setzeSpalte(t, db, "siegel", col.name, x.ID, wert)
		_, err := Repo[Siegel](db).Get(ctx, id)
		mussIntegritaet(t, "Get nach Änderung von "+col.name, err)
		if strings.Contains(err.Error(), "fremd") || strings.Contains(err.Error(), "gold") {
			t.Fatalf("Fehlertext verrät Werte: %v", err)
		}
	}
	_, err := Query[Siegel](db, ctx).All()
	mussIntegritaet(t, "All", err)
	for _, e := range Query[Siegel](db, ctx).Iter() {
		if e == nil {
			break
		}
	}
	funde, err := db.VerifyIntegrity(context.Background())
	mussOk(t, err)
	if len(funde) != len(andererWert) {
		t.Fatalf("VerifyIntegrity: %d Funde, erwartet %d", len(funde), len(andererWert))
	}
	for _, f := range funde {
		if f.Model != "Siegel" || f.ID == "" || f.Tenant != SingleTenant.String() || !errors.Is(f.Err, ErrIntegrity) {
			t.Fatalf("Fund: %+v", f)
		}
	}
}

func TestSiegelStelleGehoertZumHash(t *testing.T) {
	t.Parallel()
	db, ctx := siegelDB(t)
	bg := context.Background()
	repo := Repo[Siegel](db)
	x, y := neuesSiegel("x"), neuesSiegel("y")
	mussEinfuegen(t, db, ctx, x, y)

	kopie := NewID()
	var cols []string
	for _, c := range modelVon[Siegel](db).readColumns() {
		if c != "id" {
			cols = append(cols, c)
		}
	}
	liste := quoteAll(append(cols, "tenant_id", "geo")...)
	_, err := db.q().ExecContext(bg, fmt.Sprintf(`INSERT INTO "siegel" ("id", %s) SELECT ?, %s FROM "siegel" WHERE "id" = ?`,
		liste, liste), kopie.String(), x.ID.String())
	mussOk(t, err)
	_, err = repo.Get(ctx, kopie)
	mussIntegritaet(t, "kopierte Zeile", err)

	_, err = db.q().ExecContext(bg, `UPDATE "siegel" SET "row_mac" = (SELECT "row_mac" FROM "siegel" WHERE "id" = ?) WHERE "id" = ?`,
		x.ID.String(), y.ID.String())
	mussOk(t, err)
	_, err = repo.Get(ctx, y.ID)
	mussIntegritaet(t, "Hash einer anderen Zeile", err)

	setzeSpalte(t, db, "siegel", "row_mac", y.ID, nil)
	_, err = repo.Get(ctx, y.ID)
	mussIntegritaet(t, "Hash entfernt", err)

	fremd, err := db.Tenants().Create(bg, TenantInfo{Name: "fremd"})
	mussOk(t, err)
	setzeSpalte(t, db, "siegel", "tenant_id", x.ID, fremd.ID.String())
	_, err = repo.Get(WithTenant(bg, fremd.ID), x.ID)
	mussIntegritaet(t, "tenant_id geändert", err)
}

// UpdateSet schreibt in Stapeln: Jede Zeile bekommt ihren eigenen Hash und ihren
// eigenen verschlüsselten Wert, und ein Fehler im letzten Stapel nimmt die
// früheren zurück.
func TestSiegelUpdateSetInStapeln(t *testing.T) {
	t.Parallel()
	db, ctx := siegelDB(t)
	db.sealedChunk = 10
	rows := make([]*Siegel, 2*db.sealedChunk+3)
	for i := range rows {
		rows[i] = neuesSiegel("s")
	}
	mussOk(t, Repo[Siegel](db).InsertMany(ctx, rows))
	n, err := Query[Siegel](db, ctx).UpdateSet(Set("Name", "neu"), Set("Geheim", "gold"), Set("Mail", "c@example.org"))
	if err != nil || n != int64(len(rows)) {
		t.Fatalf("UpdateSet: %d %v", n, err)
	}
	pruefeAlle := func() {
		t.Helper()
		alle, err := Query[Siegel](db, ctx).Where(Eq("Mail", "c@example.org")).All()
		if err != nil || len(alle) != len(rows) {
			t.Fatalf("All: %d %v", len(alle), err)
		}
		for _, x := range alle {
			if x.Name != "neu" || x.Geheim != "gold" || x.Version != rows[0].Version+1 {
				t.Fatalf("nach UpdateSet: %+v", x)
			}
		}
	}
	pruefeAlle()

	letzte := rows[len(rows)-1].ID
	alt := spalte(t, db, "siegel", "zahl", letzte)
	setzeSpalte(t, db, "siegel", "zahl", letzte, int64(1000))
	_, err = Query[Siegel](db, ctx).UpdateSet(Set("Name", "falsch"))
	mussIntegritaet(t, "UpdateSet", err)
	setzeSpalte(t, db, "siegel", "zahl", letzte, alt)
	pruefeAlle()
}

func TestSiegelSchreibenVerweigert(t *testing.T) {
	t.Parallel()
	db, ctx := siegelDB(t)
	repo := Repo[Siegel](db)
	gut, boese := neuesSiegel("gut"), neuesSiegel("boese")
	mussEinfuegen(t, db, ctx, gut, boese)
	setzeSpalte(t, db, "siegel", "zahl", boese.ID, int64(1000))
	mac := spalte(t, db, "siegel", "row_mac", boese.ID)

	boese.Name = "harmlos"
	mussIntegritaet(t, "Update", repo.Update(ctx, boese))
	veraltet := *boese
	veraltet.Version = 77
	mussIntegritaet(t, "Update geht vor Versionskonflikt", repo.Update(ctx, &veraltet))
	mussIntegritaet(t, "Upsert", repo.Upsert(ctx, boese))
	_, err := Query[Siegel](db, ctx).Where(Eq("ID", boese.ID)).UpdateSet(Set("Name", "harmlos"))
	mussIntegritaet(t, "UpdateSet", err)
	// Eine ungültige Zeile im Treffer: nichts wird geändert, auch in einer App-Tx.
	_, err = Query[Siegel](db, ctx).UpdateSet(Set("Name", "alle"))
	mussIntegritaet(t, "UpdateSet über alle", err)
	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		_, err := Query[Siegel](tx, ctx).UpdateSet(Set("Name", "alle"))
		mussIntegritaet(t, "UpdateSet in Tx", err)
		return nil
	}))

	if spalte(t, db, "siegel", "name", boese.ID) != "boese" || spalte(t, db, "siegel", "row_mac", boese.ID) != mac {
		t.Fatal("manipulierte Zeile wurde verändert")
	}
	if got := mussLesen[Siegel](t, db, ctx, gut.ID); got.Name != "gut" {
		t.Fatalf("gültige Zeile wurde verändert: %s", got.Name)
	}
	// Löschen bleibt möglich.
	mussOk(t, repo.Delete(ctx, boese.ID))
	ohneFunde(t, db)
}

func TestSiegelUpdateFehlerWieOhne(t *testing.T) {
	t.Parallel()
	db, ctx := siegelDB(t)
	repo := Repo[Siegel](db)
	x := neuesSiegel("x")
	mussEinfuegen(t, db, ctx, x)
	fehlt := neuesSiegel("fehlt")
	fehlt.ID, fehlt.Status = NewID(), "offen"
	if err := repo.Update(ctx, fehlt); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Update ohne Zeile: %v", err)
	}
	alt := *x
	mussOk(t, repo.Update(ctx, x))
	if err := repo.Update(ctx, &alt); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("Update mit alter Version: %v", err)
	}
	// Ein Rollback der App-Tx lässt Zeile und Objekt beim alten Stand.
	version := x.Version
	stop := errors.New("stop")
	err := db.Tx(ctx, func(tx Tx) error {
		mussOk(t, Repo[Siegel](tx).Update(ctx, x))
		return stop
	})
	if !errors.Is(err, stop) || x.Version != version {
		t.Fatalf("Rollback: %v, Version %d statt %d", err, x.Version, version)
	}
	mussOk(t, repo.Update(ctx, x))
}

func TestSiegelTenantFreeUndGeoFlexible(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Tarif](db, CRUD(), TenantFree(), Verified())
		Register[Abteilung](db, CRUD(), GeoFlexible(), Verified())
	}, siegelSchluessel)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	tarif, a := &Tarif{Name: "t"}, &Abteilung{Name: "a"}
	mussEinfuegen(t, db, bg, tarif)
	mussEinfuegen(t, db, ctx, a)
	tarif.Name, a.Name = "u", "b"
	mussOk(t, Repo[Tarif](db).Upsert(bg, tarif))
	mussOk(t, Repo[Abteilung](db).Update(ctx, a))
	mussLesen[Tarif](t, db, bg, tarif.ID)
	mussLesen[Abteilung](t, db, ctx, a.ID)
	ohneFunde(t, db)
	setzeSpalte(t, db, "tarif", "name", tarif.ID, "fremd")
	_, err := Repo[Tarif](db).Get(bg, tarif.ID)
	mussIntegritaet(t, "TenantFree", err)
}

// --- Ohne Verified ändert sich nichts ---

func TestSiegelNurAufWunsch(t *testing.T) {
	t.Parallel()
	pruefsumme := func(opts ...ModelOption) (string, []string) {
		db := mussStarten(t, newTestStore(t), siegelSetup(opts...), siegelSchluessel)
		cols, err := db.dial.tableColumns(db.q(), "siegel")
		mussOk(t, err)
		return db.reg.checksum(), cols
	}
	ohne, spaltenOhne := pruefsumme()
	nur, _ := pruefsumme(Verified(SealOnly()))
	mit, spaltenMit := pruefsumme(Verified())
	if ohne == mit || nur != mit {
		t.Fatalf("Checksummen: ohne %s, SealOnly %s, Verified %s", ohne, nur, mit)
	}
	if slices.Contains(spaltenOhne, rowMACColumn) || !slices.Contains(spaltenMit, rowMACColumn) {
		t.Fatalf("Spalten: ohne %v, mit %v", spaltenOhne, spaltenMit)
	}
}

func TestSiegelRegistrierungUndSchluessel(t *testing.T) {
	t.Parallel()
	type Doppelt struct {
		ID     ID `orm:"pk"`
		RowMac string
	}
	_, err := startDB(t, newTestStore(t), func(db *DB) { Register[Doppelt](db, CRUD(), Verified()) }, siegelSchluessel)
	if err == nil || !strings.Contains(err.Error(), "row_mac") {
		t.Fatalf("Feld row_mac: %v", err)
	}
	_, err = startDB(t, newTestStore(t), func(db *DB) {
		Register[Ticket](db, EventSourced(), ticketEvents(), Verified())
	}, siegelSchluessel)
	if err == nil || !strings.Contains(err.Error(), "CRUD") {
		t.Fatalf("event-sourced: %v", err)
	}
	einfach := func(db *DB) { Register[Abteilung](db, CRUD(), Verified()) }
	if _, err := startDB(t, newTestStore(t), einfach); err == nil {
		t.Fatal("Verified ohne Schlüssel muss scheitern")
	}
	if _, err := startDB(t, newTestStore(t), einfach, Integrity(StaticKey([]byte("kurz")))); err == nil {
		t.Fatal("kurzer Schlüssel muss scheitern")
	}
}

// --- Schlüssel ---

var errSchluesselWeg = errors.New("der Schlüssel ist weg")

type ohneAlte struct{ rotatingKeys }

func (o ohneAlte) Key(id string) ([]byte, error) {
	if id != o.current {
		return nil, errSchluesselWeg
	}
	return o.rotatingKeys.Key(id)
}

func keyIDVon(t *testing.T, db *DB, table string, id ID) string {
	t.Helper()
	mac, ok := parseRowMAC([]byte(spalte(t, db, table, rowMACColumn, id)))
	if !ok {
		t.Fatal("row_mac unlesbar")
	}
	return mac.keyID
}

func TestSiegelEigenerSchluesselUndRotation(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	setup := func(db *DB) { Register[Abteilung](db, CRUD(), Verified()) }
	alt := rotatingKeys{current: "a", keys: map[string][]byte{"a": testKey(1)}}
	neu := rotatingKeys{current: "b", keys: map[string][]byte{"a": testKey(1), "b": testKey(2)}}

	db := mussStarten(t, store, setup, Integrity(alt))
	x, y := &Abteilung{Name: "x"}, &Abteilung{Name: "y"}
	mussEinfuegen(t, db, ctx, x, y)

	db = mussStarten(t, store, setup, Integrity(neu))
	got := mussLesen[Abteilung](t, db, ctx, x.ID)
	mussOk(t, Repo[Abteilung](db).Update(ctx, got))
	if keyIDVon(t, db, "abteilung", x.ID) != "b" || keyIDVon(t, db, "abteilung", y.ID) != "a" {
		t.Fatal("Update versiegelt nicht mit dem aktuellen Schlüssel")
	}

	db = mussStarten(t, store, setup, Integrity(ohneAlte{neu}))
	mussLesen[Abteilung](t, db, ctx, x.ID)
	_, err := Repo[Abteilung](db).Get(ctx, y.ID)
	mussIntegritaet(t, "unbekannte Key-ID", err)
	if !errors.Is(err, errSchluesselWeg) {
		t.Fatalf("Ursache fehlt: %v", err)
	}
}

func TestSiegelQuellenwechsel(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	mit := func(opts ...VerifiedOption) func(*DB) {
		return func(db *DB) { Register[Abteilung](db, CRUD(), Verified(opts...)) }
	}
	db := mussStarten(t, store, mit(), siegelSchluessel)
	x := &Abteilung{Name: "x"}
	mussEinfuegen(t, db, ctx, x)

	// Derselbe Schlüssel als eigener: die Quelle passt trotzdem nicht.
	eigener := Integrity(StaticKey(testKey(9)))
	db = mussStarten(t, store, mit(), siegelSchluessel, eigener)
	_, err := Repo[Abteilung](db).Get(ctx, x.ID)
	mussIntegritaet(t, "andere Schlüsselquelle", err)

	db = mussStarten(t, store, mit(SealOnly()), siegelSchluessel, eigener)
	if n, err := db.SealExisting(bg); err != nil || n != 1 {
		t.Fatalf("SealExisting: %d %v", n, err)
	}
	db = mussStarten(t, store, mit(), siegelSchluessel, eigener)
	mussLesen[Abteilung](t, db, ctx, x.ID)
}

// --- Einführung ---

func TestSiegelLebenslauf(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	gen := func(version int, opts ...ModelOption) func(*DB) {
		return func(db *DB) {
			Register[Abteilung](db, CRUD(), opts...)
			SchemaVersion(db, version)
		}
	}
	db := mussStarten(t, store, gen(1), siegelSchluessel)
	const bestand = integrityBatch + 3
	rows := make([]*Abteilung, bestand)
	for i := range rows {
		rows[i] = &Abteilung{Name: fmt.Sprint(i)}
	}
	mussOk(t, Repo[Abteilung](db).InsertMany(ctx, rows))
	if _, err := db.SealExisting(bg); err == nil {
		t.Fatal("SealExisting ohne SealOnly-Model muss scheitern")
	}

	_, err := startDB(t, store, gen(2, Verified()), siegelSchluessel)
	mussIntegritaet(t, "Verified auf Bestand", err)
	cols, err := db.dial.tableColumns(db.q(), "abteilung")
	mussOk(t, err)
	if slices.Contains(cols, rowMACColumn) {
		t.Fatal("verweigerter Start hat das Schema geändert")
	}

	mussOk(t, db.Close())
	db = mussStarten(t, store, gen(2, Verified(SealOnly())), siegelSchluessel)
	if _, err := db.SealExisting(bg); !errors.Is(err, ErrMigrationPending) {
		t.Fatalf("SealExisting vor FinalizeMigration: %v", err)
	}
	mussOk(t, db.FinalizeMigration(bg, 2))
	mussLesen[Abteilung](t, db, ctx, rows[0].ID)
	_, err = startDB(t, store, gen(2, Verified()), siegelSchluessel)
	mussIntegritaet(t, "Verified vor SealExisting", err)

	neu := &Abteilung{Name: "neu"}
	mussEinfuegen(t, db, ctx, neu)
	geaendert := mussLesen[Abteilung](t, db, ctx, rows[1].ID)
	mussOk(t, Repo[Abteilung](db).Update(ctx, geaendert))
	if n, err := db.SealExisting(bg); err != nil || n != bestand-1 {
		t.Fatalf("SealExisting: %d %v, erwartet %d", n, err, bestand-1)
	}
	if n, err := db.SealExisting(bg); err != nil || n != 0 {
		t.Fatalf("zweites SealExisting: %d %v", n, err)
	}
	ohneFunde(t, db)

	db = mussStarten(t, store, gen(2, Verified()), siegelSchluessel)
	if _, err := Query[Abteilung](db, ctx).All(); err != nil {
		t.Fatal(err)
	}

	// Eine Generation ohne Verified schreibt ohne Hash: die Marke verfällt.
	mussStarten(t, store, gen(3), siegelSchluessel)
	_, err = startDB(t, store, gen(4, Verified()), siegelSchluessel)
	mussIntegritaet(t, "Verified nach einer Generation ohne", err)
}

func TestSiegelSealOnlyPrueftNicht(t *testing.T) {
	t.Parallel()
	ctx := WithTenant(context.Background(), SingleTenant)
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Abteilung](db, CRUD(), Verified(SealOnly())) }, siegelSchluessel)
	x := &Abteilung{Name: "x"}
	mussEinfuegen(t, db, ctx, x)
	setzeSpalte(t, db, "abteilung", "name", x.ID, "fremd")
	got := mussLesen[Abteilung](t, db, ctx, x.ID)
	funde, err := db.VerifyIntegrity(context.Background())
	if err != nil || len(funde) != 1 || funde[0].ID != x.ID.String() {
		t.Fatalf("VerifyIntegrity: %+v %v", funde, err)
	}
	mussOk(t, Repo[Abteilung](db).Update(ctx, got))
	ohneFunde(t, db)
}

func TestSiegelSealExistingNebenSchreiben(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	gen := func(opts ...ModelOption) func(*DB) {
		return func(db *DB) { Register[Abteilung](db, CRUD(), opts...); SchemaVersion(db, 2) }
	}
	alt := mussStarten(t, store, func(db *DB) { Register[Abteilung](db, CRUD()) }, siegelSchluessel)
	rows := make([]*Abteilung, 60)
	for i := range rows {
		rows[i] = &Abteilung{Name: "alt"}
	}
	mussOk(t, Repo[Abteilung](alt).InsertMany(ctx, rows))
	mussOk(t, alt.Close())

	db := mussStarten(t, store, gen(Verified(SealOnly())), siegelSchluessel)
	mussOk(t, db.FinalizeMigration(bg, 2))
	geschrieben := make(chan error, 1)
	go func() {
		var err error
		for _, r := range rows {
			r.Name = "neu"
			err = errors.Join(err, Repo[Abteilung](db).Update(ctx, r))
		}
		geschrieben <- err
	}()
	_, err := db.SealExisting(bg)
	mussOk(t, err)
	mussOk(t, <-geschrieben)
	ohneFunde(t, db)
	alle, err := Query[Abteilung](db, ctx).Where(Eq("Name", "neu")).All()
	if err != nil || len(alle) != len(rows) {
		t.Fatalf("Schreibzugriffe verloren: %d %v", len(alle), err)
	}
}

// --- Spalten kommen und gehen ---

func TestSiegelNeueUndEntfernteFelder(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	rotiert := rotatingKeys{current: "b", keys: map[string][]byte{"a": testKey(1), "b": testKey(2)}}
	alterSchluessel := Encryption(rotatingKeys{current: "a", keys: rotiert.keys})

	// Generation 1 kennt nur Text, Generation 2 weitere Spalten.
	alt, schreibeAlt, leseAlt, aendernAlt := belegGen1(t, store, alterSchluessel)
	erste := schreibeAlt(ctx, "erste")

	type Beleg struct {
		ID    ID `orm:"pk"`
		Text  string
		Menge int    `orm:"default=5"`
		Art   string `orm:"default=frei"`
		Notiz string
		Flag  bool
		Extra *string
		Daten []byte
		Meta  []int `orm:"json"`
		Wann  *time.Time
		Kurz  *string `orm:"default=k"`
	}
	neu := mussStarten(t, store, func(db *DB) {
		Register[Beleg](db, CRUD(), Verified())
		SchemaVersion(db, 2)
	}, alterSchluessel)
	got := mussLesen[Beleg](t, neu, ctx, erste)
	if got.Menge != 5 || got.Art != "frei" {
		t.Fatalf("Defaults: %+v", got)
	}

	for column, wert := range map[string]any{"menge": int64(6), "art": "x", "notiz": "x", "flag": int64(1),
		"extra": "x", "daten": []byte("x"), "meta": "[1]", "wann": "2030-01-01T00:00:00Z"} {
		id := schreibeAlt(ctx, column)
		setzeSpalte(t, neu, "beleg", column, id, wert)
		_, err := Repo[Beleg](neu).Get(ctx, id)
		mussIntegritaet(t, "neue Spalte "+column+" in alter Zeile", err)
		mussOk(t, Repo[Beleg](neu).Delete(ctx, id))
	}

	zweite := &Beleg{Text: "zweite", Menge: 9, Notiz: "n", Daten: []byte{}}
	mussEinfuegen(t, neu, ctx, zweite)
	leseAlt(ctx, zweite.ID, "zweite")

	// Die alte Generation schreibt weiter, auch nach einem Schlüsselwechsel:
	// die Prüfwerte der ihr unbekannten Spalten bleiben gültig.
	alt.opts.keys = rotiert
	neu.opts.keys = rotiert
	for i, aendern := range aendernAlt {
		text := fmt.Sprintf("geändert %d", i)
		aendern(ctx, zweite.ID, text)
		got = mussLesen[Beleg](t, neu, ctx, zweite.ID)
		if got.Text != text || got.Menge != 9 || got.Notiz != "n" {
			t.Fatalf("nach Schreiben %d der alten Generation: %+v", i, got)
		}
	}
	ohneFunde(t, neu)
}

// belegGen1 ist die alte App-Generation; ihr Typ heißt wie der neue. aendern
// schreibt über Update, Upsert und UpdateSet.
func belegGen1(t *testing.T, store func() Driver, enc OpenOption) (
	db *DB, schreibe func(context.Context, string) ID, lese func(context.Context, ID, string),
	aendern []func(context.Context, ID, string),
) {
	t.Helper()
	type Beleg struct {
		ID   ID `orm:"pk"`
		Text string
	}
	db = mussStarten(t, store, func(db *DB) { Register[Beleg](db, CRUD(), Verified()) }, enc)
	schreibe = func(ctx context.Context, text string) ID {
		b := &Beleg{Text: text}
		mussEinfuegen(t, db, ctx, b)
		return b.ID
	}
	lese = func(ctx context.Context, id ID, text string) {
		if got := mussLesen[Beleg](t, db, ctx, id); got.Text != text {
			t.Fatalf("alte Generation liest %q, erwartet %q", got.Text, text)
		}
	}
	aendern = []func(context.Context, ID, string){
		func(ctx context.Context, id ID, text string) {
			mussOk(t, Repo[Beleg](db).Update(ctx, &Beleg{ID: id, Text: text}))
		},
		func(ctx context.Context, id ID, text string) {
			mussOk(t, Repo[Beleg](db).Upsert(ctx, &Beleg{ID: id, Text: text}))
		},
		func(ctx context.Context, id ID, text string) {
			_, err := Query[Beleg](db, ctx).Where(Eq("ID", id)).UpdateSet(Set("Text", text))
			mussOk(t, err)
		},
	}
	return db, schreibe, lese, aendern
}

func TestSiegelDoppelterSchluessel(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Abteilung](db, CRUD(), Verified())
		Topology(db, Region("eu-central"), Region("na"))
	}, siegelSchluessel)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	a := &Abteilung{Name: "a"}
	mussOk(t, Repo[Abteilung](db).Insert(WithGeo(ctx, "eu-central"), a))
	_, err := db.q().ExecContext(bg, `INSERT INTO "abteilung" ("id", "name", "tenant_id", "geo", "row_mac")
		SELECT "id", "name", "tenant_id", 'na', "row_mac" FROM "abteilung" WHERE "id" = ?`, a.ID.String())
	if err != nil {
		// Ohne Partitionen lehnt der Primärschlüssel die zweite Zeile ab.
		ohneFunde(t, db)
		return
	}
	_, err = Repo[Abteilung](db).Get(ctx, a.ID)
	mussIntegritaet(t, "Get", err)
	mussIntegritaet(t, "Update", Repo[Abteilung](db).Update(ctx, a))
	mussIntegritaet(t, "Upsert", Repo[Abteilung](db).Upsert(WithGeo(ctx, "eu-central"), a))
	_, err = Query[Abteilung](db, ctx).UpdateSet(Set("Name", "b"))
	mussIntegritaet(t, "UpdateSet", err)
	funde, err := db.VerifyIntegrity(bg)
	if err != nil || len(funde) != 1 {
		t.Fatalf("VerifyIntegrity: %+v %v", funde, err)
	}
}

// --- setnull beim Löschen ---

func setnullDB(t *testing.T, topologie bool) (*DB, context.Context) {
	t.Helper()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Abteilung](db, CRUD())
		Register[Mitarbeiter](db, CRUD(), Verified())
		Register[Haus](db, CRUD())
		Register[Raum](db, CRUD())
		Register[Geraet](db, CRUD(), Verified())
		if topologie {
			Topology(db, Region("eu-central"))
		}
	}, siegelSchluessel)
	ctx := WithTenant(context.Background(), SingleTenant)
	if topologie {
		ctx = WithGeo(ctx, "eu-central")
	}
	return db, ctx
}

func jeTopologie(t *testing.T, test func(t *testing.T, db *DB, ctx context.Context)) {
	for name, topologie := range map[string]bool{"ohne": false, "mit": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ctx := setnullDB(t, topologie)
			test(t, db, ctx)
		})
	}
}

// loeschwege: einzeln über das Repository und über den QueryBuilder.
func loeschwege[T any](db *DB) map[string]func(context.Context, Handle, ID) error {
	return map[string]func(context.Context, Handle, ID) error{
		"Delete": func(ctx context.Context, h Handle, id ID) error { return Repo[T](h).Delete(ctx, id) },
		"Query": func(ctx context.Context, h Handle, id ID) error {
			_, err := Query[T](h, ctx).Where(Eq("ID", id)).Delete()
			return err
		},
	}
}

func TestSiegelSetNullDirektUndSelbstbezug(t *testing.T) {
	t.Parallel()
	jeTopologie(t, func(t *testing.T, db *DB, ctx context.Context) {
		for weg, loesche := range loeschwege[Abteilung](db) {
			a := &Abteilung{Name: weg}
			mussEinfuegen(t, db, ctx, a)
			chef := &Mitarbeiter{Name: "chef", Abteilung: &a.ID}
			mussEinfuegen(t, db, ctx, chef)
			m := &Mitarbeiter{Name: "m", Abteilung: &a.ID, Chef: &chef.ID}
			mussEinfuegen(t, db, ctx, m)

			mussOk(t, loesche(ctx, db, a.ID))
			if got := mussLesen[Mitarbeiter](t, db, ctx, m.ID); got.Abteilung != nil || got.Chef == nil {
				t.Fatalf("%s: %+v", weg, got)
			}
			mussOk(t, Repo[Mitarbeiter](db).Delete(ctx, chef.ID))
			if got := mussLesen[Mitarbeiter](t, db, ctx, m.ID); got.Chef != nil {
				t.Fatalf("%s: Chef bleibt gesetzt", weg)
			}
		}
		// Ein Zyklus über den Selbstbezug.
		a, b := &Mitarbeiter{Name: "a"}, &Mitarbeiter{Name: "b"}
		mussEinfuegen(t, db, ctx, a, b)
		a.Chef, b.Chef = &b.ID, &a.ID
		mussOk(t, Repo[Mitarbeiter](db).Update(ctx, a))
		mussOk(t, Repo[Mitarbeiter](db).Update(ctx, b))
		if _, err := Query[Mitarbeiter](db, ctx).Where(Eq("Name", "a")).Delete(); err != nil {
			t.Fatal(err)
		}
		if got := mussLesen[Mitarbeiter](t, db, ctx, b.ID); got.Chef != nil {
			t.Fatal("Chef bleibt gesetzt")
		}
		if err := Repo[Abteilung](db).Delete(ctx, NewID()); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Delete ohne Zeile: %v", err)
		}
		ohneFunde(t, db)
	})
}

func TestSiegelSetNullUeberKaskade(t *testing.T) {
	t.Parallel()
	jeTopologie(t, func(t *testing.T, db *DB, ctx context.Context) {
		for weg, loesche := range loeschwege[Haus](db) {
			haus := &Haus{Name: weg}
			mussEinfuegen(t, db, ctx, haus)
			r1 := &Raum{Haus: haus.ID}
			mussEinfuegen(t, db, ctx, r1)
			r2 := &Raum{Haus: haus.ID, Neben: &r1.ID}
			mussEinfuegen(t, db, ctx, r2)
			r1.Neben = &r2.ID // Zyklus
			mussOk(t, Repo[Raum](db).Update(ctx, r1))
			g1, g2 := &Geraet{Name: "g1", Raum: &r1.ID}, &Geraet{Name: "g2", Raum: &r2.ID}
			mussEinfuegen(t, db, ctx, g1, g2)

			mussOk(t, loesche(ctx, db, haus.ID))
			for _, g := range []*Geraet{g1, g2} {
				if got := mussLesen[Geraet](t, db, ctx, g.ID); got.Raum != nil {
					t.Fatalf("%s: %+v", weg, got)
				}
			}
		}
		ohneFunde(t, db)
	})
}

func TestSiegelSetNullMitManipuliertemKind(t *testing.T) {
	t.Parallel()
	jeTopologie(t, func(t *testing.T, db *DB, ctx context.Context) {
		a := &Abteilung{Name: "a"}
		mussEinfuegen(t, db, ctx, a)
		gut := &Mitarbeiter{Name: "gut", Abteilung: &a.ID}
		mussEinfuegen(t, db, ctx, gut)
		boese := &Mitarbeiter{Name: "boese", Abteilung: &a.ID}
		mussEinfuegen(t, db, ctx, boese)
		setzeSpalte(t, db, "mitarbeiter", "name", boese.ID, "fremd")

		unveraendert := func(was string) {
			t.Helper()
			if got := mussLesen[Mitarbeiter](t, db, ctx, gut.ID); got.Abteilung == nil {
				t.Fatalf("%s: gültiges Kind wurde geändert", was)
			}
			mussLesen[Abteilung](t, db, ctx, a.ID)
		}
		for weg, loesche := range loeschwege[Abteilung](db) {
			mussIntegritaet(t, weg, loesche(ctx, db, a.ID))
			unveraendert(weg)
			// Auch wenn die App den Fehler schluckt und die Tx festschreibt.
			mussOk(t, db.Tx(ctx, func(tx Tx) error {
				mussIntegritaet(t, weg+" in Tx", loesche(ctx, tx, a.ID))
				return nil
			}))
			unveraendert(weg + " in Tx")
		}
		// Das manipulierte Kind wird man durch Löschen los.
		mussOk(t, Repo[Mitarbeiter](db).Delete(ctx, boese.ID))
		mussOk(t, Repo[Abteilung](db).Delete(ctx, a.ID))
		ohneFunde(t, db)
	})
}

func TestSiegelSetNullUeberTenants(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Tarif](db, CRUD(), TenantFree())
		Register[Abonnent](db, CRUD(), Verified())
	}, siegelSchluessel)
	bg := context.Background()
	tarif := &Tarif{Name: "t"}
	mussEinfuegen(t, db, bg, tarif)
	abos := map[context.Context]ID{}
	for _, name := range []string{"eins", "zwei"} {
		info, err := db.Tenants().Create(bg, TenantInfo{Name: name})
		mussOk(t, err)
		ctx := WithTenant(bg, info.ID)
		a := &Abonnent{Tarif: &tarif.ID}
		mussEinfuegen(t, db, ctx, a)
		abos[ctx] = a.ID
	}
	mussOk(t, Repo[Tarif](db).Delete(bg, tarif.ID))
	for ctx, id := range abos {
		if got := mussLesen[Abonnent](t, db, ctx, id); got.Tarif != nil {
			t.Fatalf("Tarif bleibt: %+v", got)
		}
	}
	ohneFunde(t, db)
}

// --- Export und Import ---

func TestSiegelExportImport(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Siegel](db, CRUD(), Verified())
		Register[Abteilung](db, CRUD())
		Register[Mitarbeiter](db, CRUD(), Verified())
	}, siegelSchluessel)
	bg := context.Background()
	info, err := db.Tenants().Create(bg, TenantInfo{Name: "m"})
	mussOk(t, err)
	ctx := WithTenant(bg, info.ID)

	x := neuesSiegel("x")
	mussEinfuegen(t, db, ctx, x)
	chef, m := &Mitarbeiter{Name: "chef"}, &Mitarbeiter{Name: "m"}
	mussEinfuegen(t, db, ctx, chef, m)
	m.Chef, chef.Chef = &chef.ID, &m.ID // Selbstbezug im Kreis
	mussOk(t, Repo[Mitarbeiter](db).Update(ctx, m))
	mussOk(t, Repo[Mitarbeiter](db).Update(ctx, chef))

	var strom bytes.Buffer
	mussOk(t, db.Tenants().Export(bg, info.ID, &strom))
	mussOk(t, db.Tenants().Archive(bg, info.ID))
	mussOk(t, db.Tenants().Import(bg, info.ID, bytes.NewReader(strom.Bytes())))
	mussLesen[Siegel](t, db, ctx, x.ID)
	if got := mussLesen[Mitarbeiter](t, db, ctx, m.ID); got.Chef == nil || *got.Chef != chef.ID {
		t.Fatalf("Selbstbezug: %+v", got)
	}
	ohneFunde(t, db)

	setzeSpalte(t, db, "siegel", "name", x.ID, "fremd")
	var zweiter bytes.Buffer
	mussIntegritaet(t, "Export einer veränderten Zeile", db.Tenants().Export(bg, info.ID, &zweiter))
}

// --- Umbauten und Umstellungen ---

func kundenGen1(opts ...ModelOption) func(*DB) {
	return func(db *DB) {
		Register[Customer](db, CRUD(), opts...)
		SchemaVersion(db, 1)
	}
}

func kundenGen2(opts ...ModelOption) func(*DB) {
	return func(db *DB) {
		Register[Account](db, CRUD(), opts...)
		SchemaVersion(db, 2)
		MigrationTo(db, 2, ReplaceModel[CustomerV1, Account](func(_ context.Context, old CustomerV1) (Account, error) {
			return Account{Name: old.Name, Address: old.Street + ", " + old.City}, nil
		}))
	}
}

func TestSiegelReplaceModel(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, kundenGen1(Verified()), siegelSchluessel)
	a, b := &Customer{Name: "a", Street: "s", City: "c"}, &Customer{Name: "b"}
	mussEinfuegen(t, alt, ctx, a, b)

	neu := mussStarten(t, store, kundenGen2(Verified()), siegelSchluessel)
	mussLesen[Account](t, neu, ctx, a.ID)

	// Die alte Generation schreibt weiter; der Nachlauf prüft und versiegelt.
	c := &Customer{Name: "c"}
	mussEinfuegen(t, alt, ctx, c)
	b.City = "neu"
	mussOk(t, Repo[Customer](alt).Update(ctx, b))
	mussOk(t, Repo[Customer](alt).Delete(ctx, a.ID))
	mussOk(t, alt.Close())
	mussOk(t, neu.FinalizeMigration(bg, 2))
	alle, err := Query[Account](neu, ctx).All()
	if err != nil || len(alle) != 2 {
		t.Fatalf("Accounts: %d %v", len(alle), err)
	}
	ohneFunde(t, neu)
}

func TestSiegelReplaceModelVerweigert(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)

	t.Run("manipulierte Alt-Zeile", func(t *testing.T) {
		t.Parallel()
		store := newTestStore(t)
		alt := mussStarten(t, store, kundenGen1(Verified()), siegelSchluessel)
		a := &Customer{Name: "a"}
		mussEinfuegen(t, alt, ctx, a)
		setzeSpalte(t, alt, "customer", "street", a.ID, "fremd")
		neu := mussStarten(t, store, kundenGen2(Verified()), siegelSchluessel)
		ids, err := queryStrings(bg, neu.q(), `SELECT "id" FROM "account"`, nil)
		if err != nil || len(ids) != 0 {
			t.Fatalf("Zielzeilen: %v %v", ids, err)
		}
		if wartend := nlWartend(t, neu); !strings.Contains(wartend, ErrIntegrity.Error()) {
			t.Fatalf("Warteschlange: %q", wartend)
		}
		mussOk(t, alt.Close())
		if err := neu.FinalizeMigration(bg, 2); !errors.Is(err, ErrMigrationPending) {
			t.Fatalf("Abschluss mit veränderter Zeile: %v", err)
		}
	})

	t.Run("Alt-Tabelle ohne Hashes", func(t *testing.T) {
		t.Parallel()
		store := newTestStore(t)
		alt := mussStarten(t, store, kundenGen1(), siegelSchluessel)
		mussEinfuegen(t, alt, ctx, &Customer{Name: "a"})
		_, err := startDB(t, store, kundenGen2(Verified()), siegelSchluessel)
		mussIntegritaet(t, "Quelle ohne row_mac", err)
		cols, err := alt.dial.tableColumns(alt.q(), "account")
		if err != nil || len(cols) != 0 {
			t.Fatalf("Zieltabelle trotzdem angelegt: %v %v", cols, err)
		}

		// Mit SealOnly geht es, SealExisting erst nach dem Abschluss.
		neu := mussStarten(t, store, kundenGen2(Verified(SealOnly())), siegelSchluessel)
		if _, err := neu.SealExisting(bg); !errors.Is(err, ErrMigrationPending) {
			t.Fatalf("SealExisting während der Migration: %v", err)
		}
		mussOk(t, alt.Close())
		mussOk(t, neu.FinalizeMigration(bg, 2))
		if _, err := neu.SealExisting(bg); err != nil {
			t.Fatal(err)
		}
		mussStarten(t, store, kundenGen2(Verified()), siegelSchluessel)
		ohneFunde(t, neu)
	})
}

func TestSiegelEncryptFields(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	var gut, boese ID
	{
		type Geldbote struct {
			ID    ID `orm:"pk"`
			Code  string
			Email string
		}
		db := mussStarten(t, store, func(db *DB) { Register[Geldbote](db, CRUD(), Verified()); SchemaVersion(db, 1) }, siegelSchluessel)
		a, b := &Geldbote{Code: "1234", Email: "a@b.de"}, &Geldbote{Code: "5678"}
		mussEinfuegen(t, db, ctx, a, b)
		gut, boese = a.ID, b.ID
		setzeSpalte(t, db, "geldbote", "code", boese, "0000")
		mussOk(t, db.Close())
	}
	type Geldbote struct {
		ID    ID     `orm:"pk"`
		Code  string `orm:"encrypted"`
		Email string `orm:"encrypted,lookup"`
	}
	db := mussStarten(t, store, func(db *DB) {
		Register[Geldbote](db, CRUD(), Verified())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, EncryptFields[Geldbote]("Code", "Email"))
	}, siegelSchluessel)
	if got := mussLesen[Geldbote](t, db, ctx, gut); got.Code != "1234" || got.Email != "a@b.de" {
		t.Fatalf("nach der Verschlüsselung: %+v", got)
	}
	_, err := Repo[Geldbote](db).Get(ctx, boese)
	mussIntegritaet(t, "manipulierte Zeile bleibt ungültig", err)
	if spalte(t, db, "geldbote", "code", boese) == "0000" {
		t.Fatal("Klartext der manipulierten Zeile blieb liegen")
	}
}

// ungebundenVersiegeln stellt den Stand vor der Zellbindung her: ungebundener
// Ciphertext unter gültigem Hash.
func ungebundenVersiegeln(t *testing.T, db *DB, m *model, id ID) {
	t.Helper()
	bg := context.Background()
	blob, err := sealValue(db.opts.keys, []byte("gold"), cipherUnbound, nil)
	mussOk(t, err)
	setzeSpalte(t, db, "tresor", "geheim", id, blob)
	rows, err := db.readSealed(bg, db.q(), m, ` WHERE "id" = ?`, []any{id.String()}, "")
	mussOk(t, err)
	rows[0].foreign = nil
	mac, err := db.sealRow(m, rows[0])
	mussOk(t, err)
	setzeSpalte(t, db, "tresor", rowMACColumn, id, mac)
}

func TestSiegelBindungUndZeiten(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Tresor](db, CRUD(), Verified())
		Register[Siegel](db, CRUD(), Verified())
	}, siegelSchluessel)
	m := modelVon[Tresor](db)
	gut, boese := &Tresor{Name: "gut"}, &Tresor{Name: "boese"}
	mussEinfuegen(t, db, ctx, gut, boese)
	ungebundenVersiegeln(t, db, m, gut.ID)
	ungebundenVersiegeln(t, db, m, boese.ID)
	mussLesen[Tresor](t, db, ctx, gut.ID)
	setzeSpalte(t, db, "tresor", "name", boese.ID, "fremd")

	clean, err := db.bindTable(bg, m, 10)
	if err != nil || !clean {
		t.Fatalf("bindTable: %v %v", clean, err)
	}
	if got := mussLesen[Tresor](t, db, ctx, gut.ID); got.Geheim != "gold" || rohwert(t, db, "tresor", "geheim", gut.ID.String())[0] == cipherUnbound {
		t.Fatalf("nicht gebunden: %+v", got)
	}
	_, err = Repo[Tresor](db).Get(ctx, boese.ID)
	mussIntegritaet(t, "manipulierte Zeile", err)
	if rohwert(t, db, "tresor", "geheim", boese.ID.String())[0] == cipherUnbound {
		t.Fatal("manipulierte Zeile blieb ungebunden")
	}

	// Zeiten im alten Format: gleicher Hash vor und nach der Umstellung.
	x := neuesSiegel("x")
	mussEinfuegen(t, db, ctx, x)
	setzeSpalte(t, db, "siegel", "wann", x.ID, "2026-03-04T05:06:07.1Z")
	mussLesen[Siegel](t, db, ctx, x.ID)
	mussOk(t, db.fixTimes(bg, modelVon[Siegel](db), 10))
	if got := spalte(t, db, "siegel", "wann", x.ID); got != "2026-03-04T05:06:07.100000000Z" {
		t.Fatalf("Zeit nicht umgestellt: %s", got)
	}
	mussLesen[Siegel](t, db, ctx, x.ID)
}

// Nach FinalizeMigration deckt jeder Hash genau die heutigen Spalten ab: Zeilen
// überstehen einen geänderten default und einen wiederverwendeten Feldnamen.
func TestSiegelNachFinalize(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	keys := rotatingKeys{current: "a", keys: map[string][]byte{"a": testKey(1), "b": testKey(2)}}
	laufend, schreibeAlt, _, _ := belegGen1(t, store, Encryption(keys))
	alt, kaputt := schreibeAlt(ctx, "alt"), schreibeAlt(ctx, "kaputt")

	keys.current = "b"
	starte := func(version int, setup func(*DB)) *DB {
		mussOk(t, laufend.Close())
		laufend = mussStarten(t, store, func(db *DB) { setup(db); SchemaVersion(db, version) }, Encryption(keys))
		return laufend
	}

	var loesche func(ID) error
	gen2 := starte(2, func(db *DB) {
		type Beleg struct {
			ID    ID `orm:"pk"`
			Text  string
			Menge int `orm:"default=5"`
			Frei  string
		}
		Register[Beleg](db, CRUD(), Verified())
		loesche = func(id ID) error { return Repo[Beleg](db).Delete(ctx, id) }
	})
	setzeSpalte(t, gen2, "beleg", "text", kaputt, "verändert")
	mussOk(t, gen2.FinalizeMigration(bg, 2))
	if id := keyIDVon(t, gen2, "beleg", alt); id != "b" {
		t.Fatalf("Schlüssel nach Finalize: %q", id)
	}
	setzeSpalte(t, gen2, "beleg", "menge", alt, int64(0))
	if funde, err := gen2.VerifyIntegrity(bg); err != nil || len(funde) != 2 {
		t.Fatalf("auf 0 gesetztes neues Feld und veränderte Zeile: %+v %v", funde, err)
	}
	setzeSpalte(t, gen2, "beleg", "menge", alt, int64(5))
	mussOk(t, loesche(kaputt))
	ohneFunde(t, gen2)

	gen3 := starte(3, func(db *DB) {
		type Beleg struct {
			ID    ID `orm:"pk"`
			Text  string
			Menge int    `orm:"default=7"`
			Frei  string `orm:"deprecated"`
		}
		Register[Beleg](db, CRUD(), Verified())
	})
	ohneFunde(t, gen3)
	mussOk(t, gen3.FinalizeMigration(bg, 3))

	gen4 := starte(4, func(db *DB) {
		type Beleg struct {
			ID    ID `orm:"pk"`
			Text  string
			Menge int `orm:"default=7"`
		}
		Register[Beleg](db, CRUD(), Verified())
	})
	mussOk(t, gen4.FinalizeMigration(bg, 4))
	ohneFunde(t, gen4)

	gen5 := starte(5, func(db *DB) {
		type Beleg struct {
			ID    ID `orm:"pk"`
			Text  string
			Menge int    `orm:"default=7"`
			Frei  string `orm:"default=neu"`
		}
		Register[Beleg](db, CRUD(), Verified())
	})
	ohneFunde(t, gen5)
}

// Ein nativer Fremdschlüssel leert Verweise in allen Regionen, auch wenn der
// Aufrufer nur in seiner Heimatregion arbeitet.
func TestSiegelSetNullUeberRegionen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Abteilung](db, CRUD(), GeoGlobal())
		Register[Mitarbeiter](db, CRUD(), Verified())
		Register[Haus](db, CRUD(), GeoGlobal())
		Register[Raum](db, CRUD(), GeoGlobal())
		Register[Geraet](db, CRUD(), Verified())
		Topology(db, Region("eu"), Region("us"))
	}, siegelSchluessel)
	tenant := TenantInfo{ID: NewID(), Name: "t"}
	_, err := db.Tenants().Create(bg, tenant)
	mussOk(t, err)
	eu := WithGeo(WithTenant(bg, tenant.ID), "eu")
	us := WithGeo(WithTenant(bg, tenant.ID), "us")

	for weg, loesche := range loeschwege[Abteilung](db) {
		a := &Abteilung{Name: weg}
		mussEinfuegen(t, db, eu, a)
		m := &Mitarbeiter{Name: "m", Abteilung: &a.ID}
		mussEinfuegen(t, db, us, m)
		mussOk(t, loesche(eu, db, a.ID))
		if got := mussLesen[Mitarbeiter](t, db, us, m.ID); got.Abteilung != nil {
			t.Fatalf("%s: Verweis bleibt stehen", weg)
		}
	}
	haus := &Haus{Name: "h"}
	mussEinfuegen(t, db, eu, haus)
	raum := &Raum{Haus: haus.ID}
	mussEinfuegen(t, db, eu, raum)
	g := &Geraet{Name: "g", Raum: &raum.ID}
	mussEinfuegen(t, db, us, g)
	mussOk(t, Repo[Haus](db).Delete(eu, haus.ID))
	mussLesen[Geraet](t, db, us, g.ID)
	ohneFunde(t, db)
}

// In alten Zeilen gilt für ein neues Feld nur der Wert, den Migrate einträgt.
func TestSiegelNeuesFeldNurMitStartwert(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt, schreibeAlt, _, _ := belegGen1(t, store, siegelSchluessel)
	type Beleg struct {
		ID       ID `orm:"pk"`
		Text     string
		Stufe    int `orm:"default=5"`
		Gesperrt *bool
		Notiz    *string
		Mail     string `orm:"encrypted,lookup"`
	}
	unberuehrt := schreibeAlt(ctx, "unberührt")
	ids := map[string]ID{}
	werte := map[string]any{"stufe": int64(0), "gesperrt": int64(0), "notiz": "", "mail_lookup": []byte{}}
	for column := range werte {
		ids[column] = schreibeAlt(ctx, column)
	}
	mussOk(t, alt.Close())
	db := mussStarten(t, store, func(db *DB) {
		Register[Beleg](db, CRUD(), Verified())
		SchemaVersion(db, 2)
	}, siegelSchluessel)
	for column, id := range ids {
		setzeSpalte(t, db, "beleg", column, id, werte[column])
	}
	delete(ids, "mail_lookup") // []byte: NULL und leer sind gleich
	mussOk(t, db.FinalizeMigration(bg, 2))
	mussLesen[Beleg](t, db, ctx, unberuehrt)
	for column, id := range ids {
		_, err := Repo[Beleg](db).Get(ctx, id)
		mussIntegritaet(t, column, err)
	}
}

// Gleicher Zeitpunkt, anderer Text: SQL vergliche ihn anders.
func TestSiegelGleichwertigeWerteFallenAuf(t *testing.T) {
	t.Parallel()
	db, ctx := siegelDB(t)
	leer := ""
	for column, wert := range map[string]any{"wann": "2026-03-05T04:59:00.000000000+23:59", "titel": nil} {
		x := neuesSiegel(column)
		x.Wann, x.Titel = time.Date(2026, 3, 4, 5, 0, 0, 0, time.UTC), &leer
		mussEinfuegen(t, db, ctx, x)
		setzeSpalte(t, db, "siegel", column, x.ID, wert)
		_, err := Repo[Siegel](db).Get(ctx, x.ID)
		mussIntegritaet(t, column, err)
	}
}

func TestSiegelReplaceModelQuelleUnversiegelt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, func(db *DB) {
		Register[Customer](db, CRUD())
		SchemaVersion(db, 1)
	}, siegelSchluessel)
	mussEinfuegen(t, alt, ctx, &Customer{Name: "a"})
	mussOk(t, alt.Close())
	gen2 := func(db *DB) {
		Register[Customer](db, CRUD(), Verified(SealOnly()))
		SchemaVersion(db, 2)
	}
	gen3 := func(db *DB) {
		Register[Account](db, CRUD(), Verified())
		SchemaVersion(db, 3)
		MigrationTo(db, 3, ReplaceModel[CustomerV1, Account](func(_ context.Context, old CustomerV1) (Account, error) {
			return Account{Name: old.Name}, nil
		}))
	}
	db := mussStarten(t, store, gen2, siegelSchluessel)
	mussOk(t, db.FinalizeMigration(bg, 2))
	_, err := startDB(t, store, gen3, siegelSchluessel)
	mussIntegritaet(t, "Quelle nie versiegelt", err)

	// Der verweigerte Start hat nichts begonnen: Nachholen geht.
	_, err = db.SealExisting(bg)
	mussOk(t, err)
	neu := mussStarten(t, store, gen3, siegelSchluessel)
	ohneFunde(t, neu)
}

// Fehlt nur der Schlüssel, ist die Zeile womöglich echt und bleibt unberührt.
func TestSiegelUmstellungOhneSchluessel(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	keys := rotatingKeys{current: "a", keys: map[string][]byte{"a": testKey(1), "b": testKey(2)}}
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Tresor](db, CRUD(), Verified()) },
		siegelSchluessel, Integrity(keys))
	m := modelVon[Tresor](db)
	x := &Tresor{Name: "x"}
	mussEinfuegen(t, db, ctx, x)
	ungebundenVersiegeln(t, db, m, x.ID)

	keys.current = "b"
	db.opts.integrity = ohneAlte{keys}
	if clean, err := db.bindTable(bg, m, 10); err != nil || clean {
		t.Fatalf("bindTable ohne Schlüssel: %v %v", clean, err)
	}
	u := rowUpdate{rowKey: rowKey{pk: x.ID.String(), geo: "local", tenant: SingleTenant.String()}}
	u.set("name", "y")
	_, _, err := db.applyRowUpdates(bg, m, []rowUpdate{u}, func(_ Tx, cause error) error { return cause })
	if !errors.Is(err, errSchluesselWeg) {
		t.Fatalf("Umstellung mit Fehler als Ergebnis: %v", err)
	}
	db.opts.integrity = keys
	if got := mussLesen[Tresor](t, db, ctx, x.ID); got.Geheim != "gold" || got.Name != "x" {
		t.Fatalf("Zeile: %+v", got)
	}
}
