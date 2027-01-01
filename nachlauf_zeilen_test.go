package orm

import (
	"context"
	"errors"
	"testing"
)

type NlKonto struct {
	ID    ID     `orm:"pk"`
	Name  string `orm:"required"`
	Stand int64  `orm:"version"`
}

type NlZettel struct {
	ID        ID `orm:"pk"`
	AccountID ID `orm:"ref=Account,ondelete=cascade"`
}

type NlBeleg struct {
	ID        ID `orm:"pk"`
	AccountID ID `orm:"ref=Account"`
}

type NlMarke struct {
	ID        ID  `orm:"pk"`
	AccountID *ID `orm:"ref=Account,ondelete=setnull"`
}

func nlMandant(t *testing.T, db *DB, name string) context.Context {
	t.Helper()
	info, err := db.Tenants().Create(context.Background(), TenantInfo{Name: name})
	mussOk(t, err)
	return WithTenant(context.Background(), info.ID)
}

func nlRegionen(setup func(*DB), names ...string) func(*DB) {
	return func(db *DB) {
		setup(db)
		for _, name := range names {
			Topology(db, Region(name))
		}
	}
}

func nlFehlt[T any](t *testing.T, db *DB, ctx context.Context, id ID) {
	t.Helper()
	if e, err := Repo[T](db).Get(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get: %+v, %v, erwartet ErrNotFound", e, err)
	}
}

func TestNachlaufNurImEigenenTenant(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	alt := mussStarten(t, store, kundenGen1())
	neu := mussStarten(t, store, kundenGen2())
	a, b := nlMandant(t, neu, "a"), nlMandant(t, neu, "b")
	fremd := &Account{Name: "bleibt"}
	mussEinfuegen(t, neu, b, fremd)

	gleich := &Customer{ID: fremd.ID, Name: "anders"}
	mussEinfuegen(t, alt, a, gleich)
	nlNachlauf(t, neu)

	if got := mussLesen[Account](t, neu, b, fremd.ID); got.Name != "bleibt" {
		t.Fatalf("Zeile des anderen Tenants: %+v", got)
	}
	nlFehlt[Account](t, neu, a, fremd.ID)
	if st, err := neu.MigrationStatus(bg); err != nil || st.Deferred != 1 {
		t.Fatalf("zurückgestellt: %+v, %v", st, err)
	}

	mussOk(t, Repo[Customer](alt).Delete(a, fremd.ID))
	mussOk(t, alt.Close())
	mussOk(t, neu.FinalizeMigration(bg, 2))

	mussLesen[Account](t, neu, b, fremd.ID)
}

// Auf partitionierten Tabellen darf dieselbe ID in zwei Regionen vorkommen.
func TestNachlaufGleicheIDInZweiRegionen(t *testing.T) {
	t.Parallel()
	brauchtServer(t)
	store := newTestStore(t)
	alt := mussStarten(t, store, nlRegionen(kundenGen1(), "eu", "us"))
	neu := mussStarten(t, store, nlRegionen(kundenGen2(), "eu", "us"))
	a := WithGeo(nlMandant(t, neu, "a"), "eu")
	b := WithGeo(nlMandant(t, neu, "b"), "us")
	x := &Customer{Name: "a"}
	mussEinfuegen(t, alt, a, x)
	mussEinfuegen(t, alt, b, &Customer{ID: x.ID, Name: "b"})
	nlNachlauf(t, neu)

	mussOk(t, Repo[Customer](alt).Delete(a, x.ID))
	nlNachlauf(t, neu)

	nlFehlt[Account](t, neu, a, x.ID)
	if got := mussLesen[Account](t, neu, b, x.ID); got.Name != "b" {
		t.Fatalf("Zeile der anderen Region: %+v", got)
	}
}

func TestNachlaufLegtGeloeschtesNichtWiederAn(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	c := &Customer{Name: "c"}
	mussEinfuegen(t, alt, ctx, c)
	neu := mussStarten(t, store, kundenGen2())

	mussOk(t, Repo[Account](neu).Delete(ctx, c.ID))
	c.City = "Ulm"
	mussOk(t, Repo[Customer](alt).Update(ctx, c))
	nlNachlauf(t, neu)

	nlFehlt[Account](t, neu, ctx, c.ID)
}

func TestNachlaufZaehltVersionWeiter(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]ModelOption{"einfach": nil, "versiegelt": {Verified()}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			ctx := WithTenant(context.Background(), SingleTenant)
			alt := mussStarten(t, store, kundenGen1(opts...), siegelSchluessel)
			c := &Customer{Name: "c"}
			mussEinfuegen(t, alt, ctx, c)
			neu := mussStarten(t, store, func(db *DB) {
				Register[NlKonto](db, CRUD(), opts...)
				SchemaVersion(db, 2)
				MigrationTo(db, 2, ReplaceModel[CustomerV1, NlKonto](func(_ context.Context, old CustomerV1) (NlKonto, error) {
					return NlKonto{Name: old.Name}, nil
				}))
			}, siegelSchluessel)

			gelesen := mussLesen[NlKonto](t, neu, ctx, c.ID)
			c.Name = "von alt"
			mussOk(t, Repo[Customer](alt).Update(ctx, c))
			nlNachlauf(t, neu)

			gelesen.Name = "veraltet"
			if err := Repo[NlKonto](neu).Update(ctx, gelesen); !errors.Is(err, ErrVersionConflict) {
				t.Fatalf("Update mit altem Stand: %v", err)
			}
			if got := mussLesen[NlKonto](t, neu, ctx, c.ID); got.Name != "von alt" || got.Stand != 1 {
				t.Fatalf("nach Nachlauf: %+v", got)
			}
		})
	}
}

// Das nachgeholte Löschen wirkt wie Repository.Delete, auch ohne Fremdschlüssel.
func TestNachlaufLoeschtMitFolgen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, nlRegionen(kundenGen1(), "eu"))
	neu := mussStarten(t, store, nlRegionen(func(db *DB) {
		kundenGen2()(db)
		Register[NlZettel](db, CRUD())
		Register[NlBeleg](db, CRUD())
	}, "eu"))
	frei, belegt := &Customer{Name: "frei"}, &Customer{Name: "belegt"}
	mussEinfuegen(t, alt, ctx, frei, belegt)
	nlNachlauf(t, neu)
	zettel := &NlZettel{AccountID: frei.ID}
	mussEinfuegen(t, neu, ctx, zettel)
	mussEinfuegen(t, neu, ctx, &NlBeleg{AccountID: belegt.ID})

	mussOk(t, Repo[Customer](alt).Delete(ctx, frei.ID))
	mussOk(t, Repo[Customer](alt).Delete(ctx, belegt.ID))
	nlNachlauf(t, neu)

	nlFehlt[NlZettel](t, neu, ctx, zettel.ID)
	nlFehlt[Account](t, neu, ctx, frei.ID)
	mussLesen[Account](t, neu, ctx, belegt.ID)
	if st, err := neu.MigrationStatus(bg); err != nil || st.Deferred != 1 {
		t.Fatalf("restrict nicht zurückgestellt: %+v, %v", st, err)
	}
}

// Ein Regionswechsel erscheint auf partitionierten Tabellen als Löschen und
// Anlegen, ist aber eine Änderung.
func TestNachlaufRegionswechsel(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, nlRegionen(kundenGen1(), "eu", "us"), siegelSchluessel)
	neu := mussStarten(t, store, nlRegionen(func(db *DB) {
		kundenGen2()(db)
		Register[NlMarke](db, CRUD(), Verified())
	}, "eu", "us"), siegelSchluessel)
	eu := WithGeo(ctx, "eu")
	bleibt, weg := &Customer{Name: "bleibt"}, &Customer{Name: "weg"}
	mussEinfuegen(t, alt, eu, bleibt, weg)
	nlNachlauf(t, neu)
	marke := &NlMarke{AccountID: &bleibt.ID}
	mussEinfuegen(t, neu, eu, marke)
	mussOk(t, Repo[Account](neu).Delete(ctx, weg.ID))

	mussOk(t, Repo[Customer](alt).SetGeo(ctx, bleibt.ID, "us"))
	mussOk(t, Repo[Customer](alt).SetGeo(ctx, weg.ID, "us"))
	nlNachlauf(t, neu)
	nlNachlauf(t, neu)

	if got := mussLesen[NlMarke](t, neu, ctx, marke.ID); got.AccountID == nil || *got.AccountID != bleibt.ID {
		t.Fatalf("Verweis beim Umzug verloren: %+v", got)
	}
	regionen, err := queryStrings(bg, neu.q(), `SELECT geo FROM account`, nil)
	mussOk(t, err)
	if len(regionen) != 1 || regionen[0] != "us" {
		t.Fatalf("Zeilen je Region: %v, erwartet eine in us", regionen)
	}
}

type NlLand struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"required"`
}

type NlGebiet struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"required"`
}

func TestNachlaufOhneTenantSpalte(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	alt := mussStarten(t, store, func(db *DB) { Register[NlLand](db, CRUD(), TenantFree()) })
	neu := mussStarten(t, store, func(db *DB) {
		Register[NlGebiet](db, CRUD(), TenantFree())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, ReplaceModel[NlLand, NlGebiet](func(_ context.Context, old NlLand) (NlGebiet, error) {
			return NlGebiet{Name: old.Name}, nil
		}))
	})
	bleibt, weg := &NlLand{Name: "a"}, &NlLand{Name: "b"}
	mussEinfuegen(t, alt, bg, bleibt, weg)
	nlNachlauf(t, neu)

	bleibt.Name = "c"
	mussOk(t, Repo[NlLand](alt).Update(bg, bleibt))
	mussOk(t, Repo[NlLand](alt).Delete(bg, weg.ID))
	nlNachlauf(t, neu)

	if got := mussLesen[NlGebiet](t, neu, bg, bleibt.ID); got.Name != "c" {
		t.Fatalf("nach Nachlauf: %+v", got)
	}
	nlFehlt[NlGebiet](t, neu, bg, weg.ID)
}

func TestNachlaufEintragWirktEinmal(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	c := &Customer{Name: "c"}
	mussEinfuegen(t, alt, ctx, c)
	neu := mussStarten(t, store, func(db *DB) {
		Register[NlKonto](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, ReplaceModel[CustomerV1, NlKonto](func(_ context.Context, old CustomerV1) (NlKonto, error) {
			return NlKonto{Name: old.Name}, nil
		}))
	})
	c.Name = "neu"
	mussOk(t, Repo[Customer](alt).Update(ctx, c))
	seite, err := neu.queuePage(bg, neu.replaces(), 0, false)
	mussOk(t, err)

	for range 2 {
		mussOk(t, neu.applyEntry(bg, neu.replaces()["customer"], seite[0], stepState{backfilled: true, complete: true}))
	}

	if got := mussLesen[NlKonto](t, neu, ctx, c.ID); got.Stand != 1 {
		t.Fatalf("Version %d nach einem Eintrag", got.Stand)
	}
}

// Eine Warteschlange und Einträge früherer Bibliotheksstände kennen weder
// Tenant noch Region.
func TestNachlaufAlteWarteschlange(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	for _, stmt := range []string{`DROP TABLE ormpp_dualwrite_queue`,
		`CREATE TABLE ormpp_dualwrite_queue (id ` + alt.dial.autoPK() + `,
			tbl TEXT NOT NULL, pk TEXT NOT NULL, op TEXT NOT NULL, changed_at TEXT NOT NULL)`} {
		_, err := alt.q().ExecContext(bg, stmt)
		mussOk(t, err)
	}
	neu := mussStarten(t, store, kundenGen2())
	bleibt, weg := &Customer{Name: "a"}, &Customer{Name: "b"}
	mussEinfuegen(t, alt, ctx, bleibt, weg)
	nlNachlauf(t, neu)
	mussOk(t, Repo[Customer](alt).Delete(ctx, weg.ID))
	bleibt.City = "Ulm"
	mussOk(t, Repo[Customer](alt).Update(ctx, bleibt))
	_, err := neu.q().ExecContext(bg, `DELETE FROM ormpp_dualwrite_queue`)
	mussOk(t, err)
	for id, op := range map[ID]string{bleibt.ID: "upsert", weg.ID: "delete"} {
		_, err := neu.q().ExecContext(bg, `INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, changed_at)
			VALUES ('customer', ?, ?, '')`, id.String(), op)
		mussOk(t, err)
	}

	nlNachlauf(t, neu)

	if got := mussLesen[Account](t, neu, ctx, bleibt.ID); got.Address != ", Ulm" {
		t.Fatalf("nach Nachlauf: %+v", got)
	}
	nlFehlt[Account](t, neu, ctx, weg.ID)
}

// Flexible Zeilen liegen nicht zwingend in der Region ihrer Verweise.
func TestNachlaufLoeschenPrueftAlleRegionen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	alt := mussStarten(t, store, nlRegionen(kundenGen1(), "eu", "us"))
	neu := mussStarten(t, store, nlRegionen(func(db *DB) {
		Register[Account](db, CRUD(), GeoFlexible())
		Register[NlBeleg](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, ReplaceModel[CustomerV1, Account](func(_ context.Context, old CustomerV1) (Account, error) {
			return Account{Name: old.Name}, nil
		}))
	}, "eu", "us"))
	ctx := nlMandant(t, neu, "a")
	c := &Customer{Name: "c"}
	mussEinfuegen(t, alt, WithGeo(ctx, "us"), c)
	nlNachlauf(t, neu)
	mussEinfuegen(t, neu, WithGeo(ctx, "eu"), &NlBeleg{AccountID: c.ID})

	mussOk(t, Repo[Customer](alt).Delete(ctx, c.ID))
	nlNachlauf(t, neu)

	mussLesen[Account](t, neu, ctx, c.ID)
	if st, err := neu.MigrationStatus(bg); err != nil || st.Deferred != 1 {
		t.Fatalf("restrict nicht zurückgestellt: %+v, %v", st, err)
	}
}
