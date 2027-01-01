package orm

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Suchindex mit eigenem Indexschlüssel: unabhängig vom Hauptschlüssel und je
// Tenant, Tabelle und Spalte verschieden.

type Abo struct {
	ID    ID `orm:"pk"`
	Owner string
	Mail  string `orm:"encrypted,lookup,unique"`
	Alias string `orm:"encrypted,lookup"`
}

type Verteiler struct {
	ID   ID     `orm:"pk"`
	Mail string `orm:"encrypted,lookup"`
}

// wechselbar ist ein Schlüsselgeber, dessen aktueller Schlüssel im Betrieb wechselt.
type wechselbar struct {
	mu      sync.RWMutex
	current string
	keys    map[string][]byte
}

func schluesselbund(current string) *wechselbar {
	return &wechselbar{current: current, keys: map[string][]byte{"k1": testKey(1), "k2": testKey(2)}}
}

func (w *wechselbar) CurrentKey() (string, []byte, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.current, w.keys[w.current], nil
}

func (w *wechselbar) Key(id string) ([]byte, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if k, ok := w.keys[id]; ok {
		return k, nil
	}
	return nil, fmt.Errorf("unbekannte Key-ID %q", id)
}

func (w *wechselbar) wechsle(id string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.current = id
}

func aboSetup(db *DB) { Register[Abo](db, CRUD()) }

func aboStart(t *testing.T, store func() Driver, keys KeyProvider) *DB {
	t.Helper()
	return mussStarten(t, store, aboSetup, Encryption(keys))
}

var einzeln = WithTenant(context.Background(), SingleTenant)

// ohneFormatvermerk: ein Bestand, dessen Umstellung noch nicht vermerkt ist.
func ohneFormatvermerk(t *testing.T, db *DB) {
	t.Helper()
	mustExec(t, db, `DELETE FROM ormpp_migration_progress WHERE step = 'lookup-keyed-only'`)
}

// alteInstanz trägt neben einem noch nicht umgestellten Bestand eine lebende Instanz ohne den neuen
// Indexschlüssel ins Register ein.
func alteInstanz(t *testing.T, db *DB) {
	t.Helper()
	ohneFormatvermerk(t, db)
	now := nowUTC().Format(timeFormat)
	mustExec(t, db, `INSERT INTO ormpp_instances
		(instance_id, hostname, geo, migration_role, app_version, schema_version, started_at, last_heartbeat, format)
		VALUES ('alt', '', 'local', 0, '', 1, ?, ?, 4)`, now, now)
}

func alteInstanzEnde(t *testing.T, db *DB) {
	t.Helper()
	mustExec(t, db, `DELETE FROM ormpp_instances WHERE instance_id = 'alt'`)
}

// altbestand legt Zeilen so an, wie Versionen ohne eigenen Indexschlüssel sie schrieben.
func altbestand(t *testing.T, store func() Driver, keys KeyProvider, rows ...*Abo) {
	t.Helper()
	db := aboStart(t, store, keys)
	alteInstanz(t, db)
	mussOk(t, db.Close())
	db = aboStart(t, store, keys)
	mussEinfuegen(t, db, einzeln, rows...)
	alteInstanzEnde(t, db)
	// Vor dem Update gab es den Indexschlüssel noch nicht.
	mustExec(t, db, `DELETE FROM ormpp_lookup_key`)
	mussOk(t, db.Close())
}

// altwert ist der Suchwert, den ältere Versionen aus dem Hauptschlüssel rechneten.
func altwert(key []byte, text string) []byte {
	mac := hmac.New(sha256.New, deriveKey(key, "ormpp-lookup-index-v1"))
	mac.Write([]byte(normalizeLookup(text)))
	return mac.Sum(nil)
}

func suchwerte(t *testing.T, db *DB, table, column string) [][]byte {
	t.Helper()
	rows, err := db.q().QueryContext(context.Background(), fmt.Sprintf(`SELECT %q FROM %q WHERE %q IS NOT NULL`, column, table, column))
	mussOk(t, err)
	defer rows.Close()
	var out [][]byte
	for rows.Next() {
		var v []byte
		mussOk(t, rows.Scan(&v))
		out = append(out, v)
	}
	mussOk(t, rows.Err())
	return out
}

// laengen zählt die Suchwerte der Spalte nach ihrer Länge: 32 alt, 33 neu.
func laengen(t *testing.T, db *DB, column string) (alt, neu int) {
	t.Helper()
	for _, v := range suchwerte(t, db, "abo", column) {
		switch {
		case len(v) == 32:
			alt++
		case len(v) == 33 && v[0] == 2:
			neu++
		default:
			t.Errorf("unbekannter Suchwert %x", v)
		}
	}
	return alt, neu
}

func erwarteFormate(t *testing.T, db *DB, alt, neu int) {
	t.Helper()
	if a, n := laengen(t, db, "mail_lookup"); a != alt || n != neu {
		t.Errorf("Suchwerte: %d alt, %d neu, erwartet %d alt, %d neu", a, n, alt, neu)
	}
}

func finde(t *testing.T, db *DB, ctx context.Context, c Cond) []string {
	t.Helper()
	list, err := Query[Abo](db, ctx).Where(c).OrderBy("Owner", Asc).All()
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	var owners []string
	for _, a := range list {
		owners = append(owners, a.Owner)
	}
	return owners
}

func erwarteTreffer(t *testing.T, db *DB, c Cond, want ...string) {
	t.Helper()
	if got := finde(t, db, einzeln, c); !slices.Equal(got, want) {
		t.Errorf("Treffer %q, erwartet %q", got, want)
	}
}

func erwarteDublette(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrUniqueConflict) {
		t.Errorf("ErrUniqueConflict erwartet, bekommen: %v", err)
	}
}

// umschlagID ist die Key-ID, mit der der Indexschlüssel verpackt ist.
func umschlagID(t *testing.T, db *DB) string {
	t.Helper()
	var blob []byte
	mussOk(t, db.q().QueryRowContext(context.Background(), `SELECT "wrapped" FROM ormpp_lookup_key`).Scan(&blob))
	return string(blob[2 : 2+blob[1]])
}

func TestSuchindexUeberstehtSchluesselwechsel(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "a@example.org"})
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k2"))
	erwarteTreffer(t, db, Eq("Mail", "A@example.org"), "a")
	erwarteDublette(t, Repo[Abo](db).Insert(einzeln, &Abo{Owner: "b", Mail: "a@example.org"}))
	if id := umschlagID(t, db); id != "k2" {
		t.Errorf("Indexschlüssel verpackt mit %q", id)
	}
	mussOk(t, db.Close())

	// Für den Index wird der alte Hauptschlüssel nicht mehr gebraucht.
	ohne := schluesselbund("k2")
	delete(ohne.keys, "k1")
	db = aboStart(t, store, ohne)
	if n, err := Query[Abo](db, einzeln).Where(Eq("Mail", "a@example.org")).Count(); err != nil || n != 1 {
		t.Errorf("ohne alten Schlüssel: %d %v", n, err)
	}
}

// Verpacken zwei Instanzen zugleich neu, gilt ein Umschlag. Beide müssen ihn beim
// nächsten Wechsel wieder ersetzen können.
func TestIndexschluesselZweiInstanzenVerpackenNeu(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, keys := newTestStore(t), schluesselbund("k1")
	keys.keys["k3"] = testKey(3)
	a, b := aboStart(t, store, keys), aboStart(t, store, keys)
	keys.wechsle("k2")
	mussOk(t, a.rewrapLookupKey(ctx))
	mussOk(t, b.rewrapLookupKey(ctx))

	keys.wechsle("k3")
	mussOk(t, b.rewrapLookupKey(ctx)) // die zuletzt unterlegene
	if id := umschlagID(t, b); id != "k3" {
		t.Errorf("Indexschlüssel verpackt mit %q, erwartet k3", id)
	}
}

func TestSuchindexSchluesselwechselImBetrieb(t *testing.T) {
	t.Parallel()
	keys := schluesselbund("k1")
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		db.beatEvery = 20 * time.Millisecond
		aboSetup(db)
	}, Encryption(keys))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "a@example.org"})

	keys.wechsle("k2")
	erwarteTreffer(t, db, Eq("Mail", "a@example.org"), "a")
	erwarteDublette(t, Repo[Abo](db).Insert(einzeln, &Abo{Owner: "b", Mail: "a@example.org"}))
	for deadline := time.Now().Add(10 * time.Second); umschlagID(t, db) != "k2"; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("Indexschlüssel verpackt mit %q", umschlagID(t, db))
		}
	}
}

// Auch Bestand, der noch nicht umgestellt ist, bleibt beim Wechsel im Betrieb auffindbar.
func TestSuchindexWechselImBetriebMitAltbestand(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	keys := schluesselbund("k1")
	db := aboStart(t, store, keys)
	alteInstanz(t, db)
	mussOk(t, db.Close())
	db = aboStart(t, store, keys)
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "a@example.org"})
	alteInstanzEnde(t, db)
	mussOk(t, db.heartbeat(context.Background()))

	keys.wechsle("k2")
	erwarteFormate(t, db, 1, 0)
	erwarteTreffer(t, db, Eq("Mail", "a@example.org"), "a")
	erwarteDublette(t, Repo[Abo](db).Insert(einzeln, &Abo{Owner: "b", Mail: "a@example.org"}))
}

func TestSuchwerteUnterscheidenTenantTabelleSpalte(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Abo](db, CRUD())
		Register[Verteiler](db, CRUD())
	}, siegelSchluessel)
	bg := context.Background()
	for _, name := range []string{"eins", "zwei"} {
		tenant, err := db.Tenants().Create(bg, TenantInfo{Name: name})
		mussOk(t, err)
		ctx := WithTenant(bg, tenant.ID)
		mussEinfuegen(t, db, ctx, &Abo{Owner: name, Mail: "x@example.org", Alias: "x@example.org"})
		mussEinfuegen(t, db, ctx, &Verteiler{Mail: "x@example.org"})
		erwarteBeideFelder(t, db, ctx, name)
	}
	alle := slices.Concat(suchwerte(t, db, "abo", "mail_lookup"), suchwerte(t, db, "abo", "alias_lookup"),
		suchwerte(t, db, "verteiler", "mail_lookup"))
	if len(alle) != 6 {
		t.Fatalf("%d Suchwerte, erwartet 6", len(alle))
	}
	for i, v := range alle {
		if len(v) != 33 || v[0] != 2 {
			t.Errorf("Suchwert %x", v)
		}
		if slices.ContainsFunc(alle[i+1:], func(o []byte) bool { return bytes.Equal(o, v) }) {
			t.Errorf("Suchwert %x kommt doppelt vor", v)
		}
	}
}

// erwarteBeideFelder: beide Suchfelder des Tenants finden nur seine Zeile.
func erwarteBeideFelder(t *testing.T, db *DB, ctx context.Context, owner string) {
	t.Helper()
	for _, c := range []Cond{Eq("Mail", "x@example.org"), Eq("Alias", "x@example.org")} {
		if got := finde(t, db, ctx, c); !slices.Equal(got, []string{owner}) {
			t.Errorf("Tenant %s: %q", owner, got)
		}
	}
}

// Jeder Weg schreibt das neue Format, auch mit Verified.
func TestSuchindexBestandWirdUmgestellt(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]ModelOption{"einfach": nil, "verified": {Verified()}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			setup := func(db *DB) { Register[Abo](db, CRUD(), opts...) }
			db := mussStarten(t, store, setup, siegelSchluessel)
			alteInstanz(t, db)
			mussOk(t, db.Close())
			db = mussStarten(t, store, setup, siegelSchluessel)
			a := &Abo{Owner: "a", Mail: "a@example.org", Alias: "eins"}
			mussEinfuegen(t, db, einzeln, a, &Abo{Owner: "b", Mail: "b@example.org"})
			erwarteFormate(t, db, 2, 0)
			erwarteTreffer(t, db, Eq("Mail", "a@example.org"), "a")
			alteInstanzEnde(t, db)
			mustExec(t, db, `DELETE FROM ormpp_lookup_key`)
			mussOk(t, db.Close())

			db = mussStarten(t, store, setup, siegelSchluessel)
			erwarteFormate(t, db, 0, 2)
			erwarteTreffer(t, db, Eq("Mail", "a@example.org"), "a")
			erwarteTreffer(t, db, Eq("Alias", "eins"), "a")
			erwarteTreffer(t, db, Ne("Mail", "a@example.org"), "b")
			erwarteDublette(t, Repo[Abo](db).Insert(einzeln, &Abo{Owner: "c", Mail: "A@example.org"}))
			got := mussLesen[Abo](t, db, einzeln, a.ID)
			got.Alias = "zwei"
			mussOk(t, Repo[Abo](db).Update(einzeln, got))
		})
	}
}

// Solange eine alte Instanz lebt, schreibt die neue deren Format und findet beide.
func TestSuchindexNebenAlterInstanz(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "neu", Mail: "neu@example.org", Alias: "n"})
	alteInstanz(t, db)
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k1"))
	repo := Repo[Abo](db)
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "alt", Mail: "alt@example.org", Alias: "a"})
	erwarteFormate(t, db, 1, 1)
	erwarteTreffer(t, db, Eq("Mail", "neu@example.org"), "neu")
	erwarteTreffer(t, db, In("Mail", "neu@example.org", "alt@example.org"), "alt", "neu")
	erwarteTreffer(t, db, Ne("Mail", "neu@example.org"), "alt")
	erwarteTreffer(t, db, Not(In("Mail", "neu@example.org")), "alt")

	// unique gilt über beide Formate, auf jedem Schreibweg.
	doppelt := func() *Abo { return &Abo{Owner: "d", Mail: "NEU@example.org"} }
	erwarteDublette(t, repo.Insert(einzeln, doppelt()))
	erwarteDublette(t, repo.Upsert(einzeln, doppelt()))
	erwarteDublette(t, repo.InsertMany(einzeln, []*Abo{doppelt()}))
	alt, err := Query[Abo](db, einzeln).Where(Eq("Owner", "alt")).First()
	mussOk(t, err)
	alt.Mail = "neu@example.org"
	erwarteDublette(t, repo.Update(einzeln, alt))
	_, err = Query[Abo](db, einzeln).Where(Eq("Owner", "alt")).UpdateSet(Set("Mail", "neu@example.org"))
	erwarteDublette(t, err)
	// Die eigene Zeile zählt nicht als Dublette.
	if n, err := Query[Abo](db, einzeln).Where(Eq("Owner", "neu")).UpdateSet(Set("Mail", "Neu@example.org")); err != nil || n != 1 {
		t.Errorf("UpdateSet auf den eigenen Wert: %d %v", n, err)
	}
	erwarteFormate(t, db, 2, 0)

	alteInstanzEnde(t, db)
	mussOk(t, db.heartbeat(context.Background()))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "spät", Mail: "spaet@example.org"})
	erwarteFormate(t, db, 2, 1)
	erwarteTreffer(t, db, In("Mail", "neu@example.org", "alt@example.org", "spaet@example.org"), "alt", "neu", "spät")
	erwarteDublette(t, repo.Insert(einzeln, doppelt()))
}

// Zwei gleiche Werte dürfen auch dann nicht durch, wenn mehrere Zeilen auf einmal entstehen.
func TestSuchindexMehrfacheWerteWaehrendDerUmstellung(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := aboStart(t, store, schluesselbund("k1"))
	alteInstanz(t, db)
	mussOk(t, db.Close())
	db = aboStart(t, store, schluesselbund("k1"))
	gleich := []*Abo{{Owner: "a", Mail: "x@example.org"}, {Owner: "b", Mail: "X@example.org"}}
	erwarteDublette(t, Repo[Abo](db).InsertMany(einzeln, gleich))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "c", Mail: "c@example.org"}, &Abo{Owner: "d", Mail: "d@example.org"})
	_, err := Query[Abo](db, einzeln).Where(In("Owner", "c", "d")).UpdateSet(Set("Mail", "y@example.org"))
	erwarteDublette(t, err)
	erwarteTreffer(t, db, In("Mail", "c@example.org", "d@example.org", "y@example.org"), "c", "d")
}

type Zugang struct {
	ID      ID `orm:"pk"`
	Bereich string
	Mail    string `orm:"encrypted,lookup"`
}

// Zusammengesetzte Regeln gelten auch während der Umstellung, mit Verified und ohne Tenant.
func TestSuchindexZusammengesetzteRegelWaehrendDerUmstellung(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]ModelOption{"verified": {Verified()}, "ohne Tenant": {TenantFree()}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			setup := func(db *DB) { Register[Zugang](db, CRUD(), append(opts, Unique("Bereich", "Mail"))...) }
			db := mussStarten(t, store, setup, siegelSchluessel)
			mussEinfuegen(t, db, einzeln, &Zugang{Bereich: "web", Mail: "a@example.org"})
			alteInstanz(t, db)
			mussOk(t, db.Close())
			db = mussStarten(t, store, setup, siegelSchluessel)

			erwarteDublette(t, Repo[Zugang](db).Insert(einzeln, &Zugang{Bereich: "web", Mail: "A@example.org"}))
			b := &Zugang{Bereich: "post", Mail: "b@example.org"}
			mussEinfuegen(t, db, einzeln, b)
			nurB := func() QueryBuilder[Zugang] { return Query[Zugang](db, einzeln).Where(Eq("ID", b.ID)) }
			_, err := nurB().UpdateSet(Set("Bereich", "web"), Set("Mail", "a@example.org"))
			erwarteDublette(t, err)
			if n, err := nurB().UpdateSet(Set("Bereich", "web"), Set("Mail", "b@example.org")); err != nil || n != 1 {
				t.Errorf("UpdateSet ohne Dublette: %d %v", n, err)
			}
			got := mussLesen[Zugang](t, db, einzeln, b.ID)
			if got.Bereich != "web" || got.Mail != "b@example.org" {
				t.Errorf("gelesen: %+v", got)
			}
		})
	}
}

type PostfachV1 struct {
	ID   ID     `orm:"pk"`
	Mail string `orm:"encrypted,lookup"`
}

type Fach struct {
	ID   ID     `orm:"pk"`
	Mail string `orm:"encrypted,lookup,unique"`
}

// Ein ersetztes Model rechnet die Suchwerte für seine neue Tabelle.
func TestSuchindexNachReplaceModel(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	type Postfach PostfachV1
	db := mussStarten(t, store, func(db *DB) { Register[Postfach](db, CRUD()) }, siegelSchluessel)
	mussEinfuegen(t, db, einzeln, &Postfach{Mail: "a@example.org"})
	mussOk(t, db.Close())

	db = mussStarten(t, store, func(db *DB) {
		Register[Fach](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, ReplaceModel[PostfachV1, Fach](func(_ context.Context, old PostfachV1) (Fach, error) {
			return Fach{Mail: old.Mail}, nil
		}))
	}, siegelSchluessel)
	if n, err := Query[Fach](db, einzeln).Where(Eq("Mail", "a@example.org")).Count(); err != nil || n != 1 {
		t.Errorf("Treffer nach Umbau: %d %v", n, err)
	}
	erwarteDublette(t, Repo[Fach](db).Insert(einzeln, &Fach{Mail: "a@example.org"}))
}

// weiche ruft beim n-ten Griff nach dem aktuellen Schlüssel tun auf.
type weiche struct {
	KeyProvider
	n   *atomic.Int32
	tun func()
}

func (w weiche) CurrentKey() (string, []byte, error) {
	if w.n.Add(-1) == 0 {
		w.tun()
	}
	return w.KeyProvider.CurrentKey()
}

// Wechselt die Instanz mitten in einer Massenoperation das Format, bleibt unique gewahrt.
func TestSuchindexFormatwechselMittenImSchreiben(t *testing.T) {
	t.Parallel()
	schreiben := map[string]func(db *DB) error{
		"InsertMany": func(db *DB) error {
			return Repo[Abo](db).InsertMany(einzeln, []*Abo{{Mail: "x@example.org"}, {Mail: "x@example.org"}})
		},
		"UpdateSet": func(db *DB) error {
			_, err := Query[Abo](db, einzeln).Where(NotNull("ID")).UpdateSet(Set("Mail", "x@example.org"))
			return err
		},
	}
	for name, write := range schreiben {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, n := vorDemWechsel(t)
			vorher := db.format.Load()
			// Zwei Zeilen brauchen weniger als zwölf Griffe: jede Stelle kommt dran.
			// Der Konflikt rollt alles zurück, deshalb dient eine Instanz für alle Stellen.
			for griff := 1; griff <= 12; griff++ {
				db.format.Store(vorher)
				n.Store(int32(griff))
				if err := write(db); !errors.Is(err, ErrUniqueConflict) {
					t.Errorf("Wechsel beim %d. Griff: %v", griff, err)
				}
			}
		})
	}
}

// vorDemWechsel ist eine Instanz neben einer alten mit zwei Zeilen; n zählt bis zum Wechsel.
func vorDemWechsel(t *testing.T) (*DB, *atomic.Int32) {
	t.Helper()
	store := newTestStore(t)
	db := aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "a@example.org"}, &Abo{Owner: "b", Mail: "b@example.org"})
	alteInstanz(t, db)
	mussOk(t, db.Close())
	n := new(atomic.Int32)
	var jetzt *DB
	keys := weiche{KeyProvider: schluesselbund("k1"), n: n, tun: func() { jetzt.format.Store(formatWritesLookupKey) }}
	jetzt = mussStarten(t, store, func(db *DB) {
		db.beatEvery = time.Hour
		aboSetup(db)
	}, Encryption(keys))
	return jetzt, n
}

// Dubletten aus früheren Schlüsselwechseln halten den Start nicht auf.
func TestSuchindexDubletteImBestand(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := aboStart(t, store, schluesselbund("k1"))
	alteInstanz(t, db)
	mussOk(t, db.Close())
	db = aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "x@example.org"}, &Abo{Owner: "c", Mail: "c@example.org"})
	mussOk(t, db.Close())
	db = aboStart(t, store, schluesselbund("k2"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "b", Mail: "x@example.org", Alias: "bee"})
	alteInstanzEnde(t, db)
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k2"))
	erwarteFormate(t, db, 1, 2)
	erwarteTreffer(t, db, Eq("Mail", "c@example.org"), "c")
	erwarteTreffer(t, db, Eq("Alias", "bee"), "b")
	if got := finde(t, db, einzeln, Eq("Mail", "x@example.org")); len(got) == 0 {
		t.Error("doppelter Wert nicht mehr auffindbar")
	}
	erwarteDublette(t, Repo[Abo](db).Insert(einzeln, &Abo{Owner: "d", Mail: "x@example.org"}))
	mussOk(t, db.Close())
	db = aboStart(t, store, schluesselbund("k2"))
	erwarteFormate(t, db, 1, 2)
}

func TestSuchindexUmstellungNachAbbruch(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	var rows []*Abo
	for _, o := range []string{"a", "b", "c", "d"} {
		rows = append(rows, &Abo{Owner: o, Mail: o + "@example.org"})
	}
	altbestand(t, store, schluesselbund("k1"), rows...)
	db, err := Open(store(), Encryption(schluesselbund("k1")))
	mussOk(t, err)
	weiter := haltAn(t, db, "abo", "c")
	aboSetup(db)
	if err := db.Migrate(context.Background(), MigrationPlan{BatchSize: 1}); err == nil {
		t.Fatal("Halt blieb ohne Wirkung")
	}
	alt, neu := laengen(t, db, "mail_lookup")
	if alt == 0 || alt+neu != 4 {
		t.Errorf("nach Abbruch: %d alt, %d neu", alt, neu)
	}
	weiter(db)
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k1"))
	erwarteFormate(t, db, 0, 4)
	erwarteTreffer(t, db, In("Mail", "a@example.org", "b@example.org", "c@example.org", "d@example.org"), "a", "b", "c", "d")
}

func TestSuchindexZweiInstanzenStartenZugleich(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	altbestand(t, store, schluesselbund("k1"), &Abo{Owner: "a", Mail: "a@example.org"}, &Abo{Owner: "b", Mail: "b@example.org"})

	dbs := startenZugleich(t, store)
	for i, db := range dbs {
		mussEinfuegen(t, db, einzeln, &Abo{Owner: fmt.Sprintf("neu%d", i), Mail: fmt.Sprintf("neu%d@example.org", i)})
	}
	for _, db := range dbs {
		erwarteTreffer(t, db, In("Mail", "a@example.org", "neu0@example.org", "neu1@example.org"), "a", "neu0", "neu1")
		erwarteFormate(t, db, 0, 4)
	}
}

func startenZugleich(t *testing.T, store func() Driver) []*DB {
	t.Helper()
	dbs := make([]*DB, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range dbs {
		db, err := Open(store(), Encryption(schluesselbund("k1")))
		mussOk(t, err)
		t.Cleanup(func() { db.Close() })
		aboSetup(db)
		dbs[i] = db
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = db.Migrate(context.Background())
		}()
	}
	wg.Wait()
	mussOk(t, errors.Join(errs...))
	return dbs
}

func startFehler(t *testing.T, store func() Driver, keys KeyProvider) {
	t.Helper()
	_, err := startDB(t, store, aboSetup, Encryption(keys))
	if err == nil || !strings.Contains(err.Error(), "Indexschlüssel") {
		t.Errorf("Fehler zum Indexschlüssel erwartet, bekommen: %v", err)
	}
}

func umschlaege(t *testing.T, db *DB) int {
	t.Helper()
	var n int
	mussOk(t, db.q().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM ormpp_lookup_key`).Scan(&n))
	return n
}

// Ein neuer Indexschlüssel entsteht nie stillschweigend.
func TestIndexschluesselWirdNichtErsetzt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "a@example.org"})
	var gut []byte
	mussOk(t, db.q().QueryRowContext(context.Background(), `SELECT "wrapped" FROM ormpp_lookup_key`).Scan(&gut))

	kaputt := bytes.Clone(gut)
	kaputt[len(kaputt)-1] ^= 1
	mustExec(t, db, `UPDATE ormpp_lookup_key SET "wrapped" = ?`, kaputt)
	startFehler(t, store, schluesselbund("k1"))
	var jetzt []byte
	mussOk(t, db.q().QueryRowContext(context.Background(), `SELECT "wrapped" FROM ormpp_lookup_key`).Scan(&jetzt))
	if !bytes.Equal(jetzt, kaputt) {
		t.Error("Umschlag verändert")
	}

	mustExec(t, db, `DELETE FROM ormpp_lookup_key`)
	startFehler(t, store, schluesselbund("k1"))
	if n := umschlaege(t, db); n != 0 {
		t.Errorf("%d Umschläge nach dem Fehler", n)
	}
}

// Ein falscher Hauptschlüssel beim Update darf den Indexschlüssel nicht verpacken.
func TestIndexschluesselNichtMitFremdemHauptschluessel(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	altbestand(t, store, StaticKey(testKey(1)), &Abo{Owner: "a", Mail: "a@example.org"})
	startFehler(t, store, StaticKey(testKey(2)))
	db := aboStart(t, store, StaticKey(testKey(1)))
	erwarteTreffer(t, db, Eq("Mail", "a@example.org"), "a")
}

// Fertig ist eine Tabelle nach der Wartezeit; dann zählt nur noch das neue Format.
func TestSuchindexNachAbschlussEinWert(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	altbestand(t, store, schluesselbund("k1"), &Abo{Owner: "a", Mail: "a@example.org"})
	db := aboStart(t, store, schluesselbund("k1"))
	a, err := Query[Abo](db, einzeln).First()
	mussOk(t, err)
	// Ein Nachzügler im alten Format zeigt, ob noch beide Formate gesucht werden.
	alsAlt := func(db *DB) {
		setzeRohwert(t, db, "abo", "mail_lookup", a.ID.String(), altwert(testKey(1), "a@example.org"))
	}
	alsAlt(db)
	erwarteTreffer(t, db, Eq("Mail", "a@example.org"), "a")
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k1")) // stellt den Nachzügler um
	gestern := nowUTC().Add(-2 * reformatSettle).Format(timeFormat)
	mustExec(t, db, `UPDATE ormpp_migration_progress SET "last_key" = ? WHERE "step" = 'lookup-key:abo'`, gestern)
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k1"))
	erwarteTreffer(t, db, Eq("Mail", "a@example.org"), "a")
	alsAlt(db)
	erwarteTreffer(t, db, Eq("Mail", "a@example.org"))

	// Taucht wieder eine alte Instanz auf, werden beide Formate gesucht und später umgestellt.
	alteInstanz(t, db)
	mussOk(t, db.Close())
	db = aboStart(t, store, schluesselbund("k1"))
	erwarteTreffer(t, db, Eq("Mail", "a@example.org"), "a")
	alteInstanzEnde(t, db)
	mussOk(t, db.Close())
	db = aboStart(t, store, schluesselbund("k1"))
	erwarteFormate(t, db, 0, 1)
}

// Verschwindet die alte Instanz schon während des Starts, gilt trotzdem nichts als fertig.
func TestSuchindexAlteInstanzEndetBeimStart(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "neu", Mail: "neu@example.org"})
	alteInstanz(t, db)
	endetBeimEintragen(t, db)
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "alt", Mail: "alt@example.org"})
	mussOk(t, db.heartbeat(context.Background()))
	erwarteTreffer(t, db, In("Mail", "neu@example.org", "alt@example.org"), "alt", "neu")
	mussOk(t, db.Close())
	db = aboStart(t, store, schluesselbund("k1"))
	erwarteFormate(t, db, 0, 2)
}

// endetBeimEintragen meldet die alte Instanz ab, sobald sich die nächste einträgt.
func endetBeimEintragen(t *testing.T, db *DB) {
	t.Helper()
	const abmelden = `DELETE FROM ormpp_instances WHERE instance_id = 'alt'`
	if db.dial.name() == "sqlite" {
		mustExec(t, db, `CREATE TRIGGER alt_weg AFTER INSERT ON ormpp_instances BEGIN `+abmelden+`; END`)
		return
	}
	mustExec(t, db, `CREATE FUNCTION alt_weg_fn() RETURNS trigger LANGUAGE plpgsql AS
		$$ BEGIN DELETE FROM ormpp_instances WHERE instance_id = 'alt'; RETURN NULL; END $$`)
	mustExec(t, db, `CREATE TRIGGER alt_weg AFTER INSERT ON ormpp_instances
		FOR EACH ROW EXECUTE FUNCTION alt_weg_fn()`)
}

// Wo nie ein alter Suchwert lag, wird von Anfang an nur das neue Format gesucht.
func TestSuchindexNeueAnlageSuchtEinFormat(t *testing.T) {
	t.Parallel()
	db := aboStart(t, newTestStore(t), schluesselbund("k1"))
	a := &Abo{Owner: "a", Mail: "a@example.org"}
	mussEinfuegen(t, db, einzeln, a)
	setzeRohwert(t, db, "abo", "mail_lookup", a.ID.String(), altwert(testKey(1), "a@example.org"))
	erwarteTreffer(t, db, Eq("Mail", "a@example.org"))
}

func TestSuchindexImportInAnderenTenant(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	quelle := aboStart(t, newTestStore(t), schluesselbund("k1"))
	von, err := quelle.Tenants().Create(bg, TenantInfo{Name: "von"})
	mussOk(t, err)
	mussEinfuegen(t, quelle, WithTenant(bg, von.ID), &Abo{Owner: "a", Mail: "a@example.org"})
	var strom bytes.Buffer
	mussOk(t, quelle.Tenants().Export(bg, von.ID, &strom))

	ziel := aboStart(t, newTestStore(t), schluesselbund("k2"))
	nach, err := ziel.Tenants().Create(bg, TenantInfo{Name: "nach"})
	mussOk(t, err)
	mussOk(t, ziel.Tenants().Import(bg, nach.ID, &strom))
	if got := finde(t, ziel, WithTenant(bg, nach.ID), Eq("Mail", "a@example.org")); !slices.Equal(got, []string{"a"}) {
		t.Errorf("nach Import: %q", got)
	}
}

func TestSuchindexUmstellungMitRegionen(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	store := newTestStore(t)
	setup := func(db *DB) {
		Register[Abo](db, CRUD())
		Topology(db, Region("eu"), Region("na"))
	}
	db := mussStarten(t, store, setup, siegelSchluessel)
	alteInstanz(t, db)
	mussOk(t, db.Close())
	db = mussStarten(t, store, setup, siegelSchluessel)
	tenant, err := db.Tenants().Create(bg, TenantInfo{Name: "acme"})
	mussOk(t, err)
	eu := WithGeo(WithTenant(bg, tenant.ID), "eu")
	na := WithGeo(WithTenant(bg, tenant.ID), "na")
	mussEinfuegen(t, db, eu, &Abo{Owner: "eu", Mail: "eu@example.org"})
	mussEinfuegen(t, db, na, &Abo{Owner: "na", Mail: "na@example.org"})
	alteInstanzEnde(t, db)
	mussOk(t, db.Close())

	db = mussStarten(t, store, setup, siegelSchluessel)
	erwarteFormate(t, db, 0, 2)
	if got := finde(t, db, eu, Eq("Mail", "eu@example.org")); !slices.Equal(got, []string{"eu"}) {
		t.Errorf("eu: %q", got)
	}
	erwarteDublette(t, Repo[Abo](db).Insert(na, &Abo{Owner: "x", Mail: "NA@example.org"}))
}

// Lief zwischendurch wieder eine ältere Version, liegen in einer fertigen
// Tabelle neue Zeilen im alten Format. Der nächste Start stellt sie um.
func TestSuchindexNachRueckschrittVollstaendig(t *testing.T) {
	t.Parallel()
	store, keys := newTestStore(t), schluesselbund("k1")
	db := aboStart(t, store, keys)
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "a@example.org"}, &Abo{Owner: "b", Mail: "b@example.org"})
	mustExec(t, db, `UPDATE abo SET mail_lookup = ? WHERE owner = 'b'`, altwert(testKey(1), "b@example.org"))
	mussOk(t, db.Close())

	db = aboStart(t, store, keys)
	erwarteTreffer(t, db, Eq("Mail", "b@example.org"), "b")
	erwarteDublette(t, Repo[Abo](db).Insert(einzeln, &Abo{Owner: "c", Mail: "b@example.org"}))
	erwarteFormate(t, db, 0, 2)
}

// Startet neben einer laufenden Instanz eine ältere, sucht die laufende wieder
// in beiden Formaten und schreibt, was die ältere findet.
func TestSuchindexAeltereInstanzStartetSpaeter(t *testing.T) {
	t.Parallel()
	db := aboStart(t, newTestStore(t), schluesselbund("k1"))
	if db.searchesBoth(db.lookupModels()[0]) {
		t.Fatal("neue Anlage sucht in beiden Formaten")
	}
	alteInstanz(t, db)
	mussOk(t, db.heartbeat(context.Background()))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "a@example.org"})
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "b", Mail: "b@example.org"})
	erwarteFormate(t, db, 2, 0)
	erwarteTreffer(t, db, In("Mail", "a@example.org", "b@example.org"), "a", "b")

	alteInstanzEnde(t, db)
	mussOk(t, db.heartbeat(context.Background()))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "c", Mail: "c@example.org"})
	erwarteFormate(t, db, 2, 1)
	erwarteDublette(t, Repo[Abo](db).Insert(einzeln, &Abo{Owner: "d", Mail: "a@example.org"}))
}

// Eine vorhandene Dublette hindert nicht daran, andere Felder zu ändern.
func TestSuchindexDubletteBleibtAenderbar(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := aboStart(t, store, schluesselbund("k1"))
	alteInstanz(t, db)
	mussOk(t, db.Close())
	db = aboStart(t, store, schluesselbund("k1"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "a", Mail: "x@example.org"})
	mussOk(t, db.Close())
	db = aboStart(t, store, schluesselbund("k2"))
	mussEinfuegen(t, db, einzeln, &Abo{Owner: "b", Mail: "x@example.org"}, &Abo{Owner: "c", Mail: "c@example.org"})
	alteInstanzEnde(t, db)
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k2"))
	erwarteFormate(t, db, 1, 2)
	all, err := Query[Abo](db, einzeln).OrderBy("Owner", Asc).All()
	mussOk(t, err)
	a, c := all[0], all[2]
	a.Alias = "neu"
	mussOk(t, Repo[Abo](db).Update(einzeln, a))
	mussOk(t, Repo[Abo](db).Upsert(einzeln, a))
	c.Mail = "x@example.org"
	erwarteDublette(t, Repo[Abo](db).Update(einzeln, c))
	erwarteDublette(t, Repo[Abo](db).Upsert(einzeln, c))
}

type Doppelregel struct {
	ID   ID     `orm:"pk"`
	Mail string `orm:"encrypted,lookup,unique"`
	Nr   int64
}

// Dieselbe Regel darf mehrfach deklariert sein.
func TestSuchindexGleicheRegelMehrfach(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	setup := func(db *DB) {
		Register[Doppelregel](db, CRUD(), Unique("Mail"), Unique("Mail", "Nr"), Unique("Nr", "Mail"))
	}
	db := mussStarten(t, store, setup, Encryption(schluesselbund("k1")))
	alteInstanz(t, db)
	mussOk(t, db.Close())
	db = mussStarten(t, store, setup, Encryption(schluesselbund("k1")))
	mussOk(t, Repo[Doppelregel](db).InsertMany(einzeln, []*Doppelregel{{Mail: "a@b"}, {Mail: "c@d"}}))
	erwarteDublette(t, Repo[Doppelregel](db).InsertMany(einzeln, []*Doppelregel{{Mail: "e@f"}, {Mail: "E@f", Nr: 2}}))
}

// Einzelne unlesbare Werte verhindern den ersten Start nicht, solange der
// Hauptschlüssel andere öffnet.
func TestIndexschluesselTrotzUnlesbarerWerte(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	var rows []*Abo
	for i := range lookupSampleBatch + 3 {
		rows = append(rows, &Abo{Owner: "kaputt", Mail: fmt.Sprintf("k%d@example.org", i)})
	}
	rows = append(rows, &Abo{Owner: "gut", Mail: "gut@example.org"})
	altbestand(t, store, schluesselbund("k1"), rows...)
	db, err := Open(store())
	mussOk(t, err)
	mustExec(t, db, `UPDATE abo SET mail = (SELECT mail FROM abo WHERE owner = 'gut'), alias = (SELECT alias FROM abo WHERE owner = 'gut') WHERE owner = 'kaputt'`)
	mussOk(t, db.Close())

	db = aboStart(t, store, schluesselbund("k1"))
	erwarteTreffer(t, db, Eq("Mail", "gut@example.org"), "gut")
}
