package orm

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

// Ein Verweis, den eine spätere Version ergänzt, hat keinen Fremdschlüssel. Die
// Löschregeln gelten trotzdem, wie in einer neu angelegten Datenbank.

type NtAkte struct {
	ID   ID `orm:"pk"`
	Name string
}

type NtAnhang struct {
	ID   ID `orm:"pk"`
	Akte ID `orm:"ref=NtAkte,ondelete=cascade"`
}

type NtSeite struct {
	ID     ID  `orm:"pk"`
	Anhang *ID `orm:"ref=NtAnhang,ondelete=cascade"`
}

type NtVermerk struct {
	ID   ID  `orm:"pk"`
	Akte *ID `orm:"ref=NtAkte,ondelete=setnull"`
}

type NtSiegel struct {
	ID   ID  `orm:"pk"`
	Akte *ID `orm:"ref=NtAkte,ondelete=setnull"`
}

type NtPfand struct {
	ID   ID  `orm:"pk"`
	Akte *ID `orm:"ref=NtAkte"`
}

func ntOhneVerweise(db *DB) {
	type NtAnhang struct {
		ID ID `orm:"pk"`
	}
	type NtSeite struct {
		ID ID `orm:"pk"`
	}
	type NtVermerk struct {
		ID ID `orm:"pk"`
	}
	type NtSiegel struct {
		ID ID `orm:"pk"`
	}
	type NtPfand struct {
		ID ID `orm:"pk"`
	}
	Register[NtAkte](db, CRUD())
	Register[NtAnhang](db, CRUD())
	Register[NtSeite](db, CRUD())
	Register[NtVermerk](db, CRUD())
	Register[NtSiegel](db, CRUD(), Verified())
	Register[NtPfand](db, CRUD())
}

func ntMitVerweisen(db *DB) {
	Register[NtAkte](db, CRUD())
	Register[NtAnhang](db, CRUD())
	Register[NtSeite](db, CRUD())
	Register[NtVermerk](db, CRUD())
	Register[NtSiegel](db, CRUD(), Verified())
	Register[NtPfand](db, CRUD())
}

// ntStart öffnet eine App-Generation in der Schema-Version version.
func ntStart(t *testing.T, store func() Driver, version int, setup func(*DB)) *DB {
	t.Helper()
	return mussStarten(t, store, func(db *DB) {
		setup(db)
		SchemaVersion(db, version)
	}, siegelSchluessel)
}

// ntNachgeruestet legt die Tabellen ohne Verweise an und ergänzt sie danach.
func ntNachgeruestet(t *testing.T) (*DB, func() Driver) {
	t.Helper()
	store := newTestStore(t)
	ntStart(t, store, 1, ntOhneVerweise).Close()
	return ntStart(t, store, 2, ntMitVerweisen), store
}

type ntBaum struct {
	akte    *NtAkte
	anhang  *NtAnhang
	seite   *NtSeite
	vermerk *NtVermerk
	siegel  *NtSiegel
}

func ntPflanzen(t *testing.T, db *DB, ctx context.Context) ntBaum {
	t.Helper()
	b := ntBaum{akte: &NtAkte{Name: "alt"}}
	mussEinfuegen(t, db, ctx, b.akte)
	b.anhang = &NtAnhang{Akte: b.akte.ID}
	mussEinfuegen(t, db, ctx, b.anhang)
	b.seite = &NtSeite{Anhang: &b.anhang.ID}
	mussEinfuegen(t, db, ctx, b.seite)
	b.vermerk = &NtVermerk{Akte: &b.akte.ID}
	mussEinfuegen(t, db, ctx, b.vermerk)
	b.siegel = &NtSiegel{Akte: &b.akte.ID}
	mussEinfuegen(t, db, ctx, b.siegel)
	return b
}

func (b ntBaum) mussAbgeraeumtSein(t *testing.T, db *DB, ctx context.Context) {
	t.Helper()
	mussFehlen[NtAkte](t, db, ctx, b.akte.ID)
	mussFehlen[NtAnhang](t, db, ctx, b.anhang.ID)
	mussFehlen[NtSeite](t, db, ctx, b.seite.ID)
	if v := mussLesen[NtVermerk](t, db, ctx, b.vermerk.ID); v.Akte != nil {
		t.Errorf("Vermerk zeigt noch auf %v", v.Akte)
	}
	if s := mussLesen[NtSiegel](t, db, ctx, b.siegel.ID); s.Akte != nil {
		t.Errorf("Siegel zeigt noch auf %v", s.Akte)
	}
}

func (b ntBaum) mussStehen(t *testing.T, db *DB, ctx context.Context) {
	t.Helper()
	mussLesen[NtAkte](t, db, ctx, b.akte.ID)
	mussLesen[NtAnhang](t, db, ctx, b.anhang.ID)
	mussLesen[NtSeite](t, db, ctx, b.seite.ID)
	if v := mussLesen[NtVermerk](t, db, ctx, b.vermerk.ID); v.Akte == nil {
		t.Error("Vermerk hat seinen Verweis verloren")
	}
}

func mussFehlen[T any](t *testing.T, db *DB, ctx context.Context, id ID) {
	t.Helper()
	if _, err := Repo[T](db).Get(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Errorf("%T %s: %v, erwartet ErrNotFound", new(T), id, err)
	}
}

// loeschWege sind die beiden Arten, eine Zeile zu löschen.
func loeschWege[T any]() map[string]func(*DB, context.Context, ID) error {
	return map[string]func(*DB, context.Context, ID) error{
		"Repository": func(db *DB, ctx context.Context, id ID) error { return Repo[T](db).Delete(ctx, id) },
		"Query": func(db *DB, ctx context.Context, id ID) error {
			n, err := Query[T](db, ctx).Where(Eq("ID", id)).Delete()
			if err == nil && n != 1 {
				return ErrNotFound
			}
			return err
		},
	}
}

func ntMandanten(t *testing.T, db *DB) (a, b context.Context) {
	t.Helper()
	return WithTenant(context.Background(), neuerTenant(t, db, "A")),
		WithTenant(context.Background(), neuerTenant(t, db, "B"))
}

func TestNachgetragenerVerweisWirktBeimLoeschen(t *testing.T) {
	t.Parallel()
	for name, loeschen := range loeschWege[NtAkte]() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, _ := ntNachgeruestet(t)
			a, b := ntMandanten(t, db)
			weg, bleibt := ntPflanzen(t, db, a), ntPflanzen(t, db, b)
			mussOk(t, loeschen(db, a, weg.akte.ID))
			weg.mussAbgeraeumtSein(t, db, a)
			bleibt.mussStehen(t, db, b)
			ohneFunde(t, db)
		})
	}
}

func TestNachgetragenerVerweisHaeltDasLoeschenAuf(t *testing.T) {
	t.Parallel()
	for name, loeschen := range loeschWege[NtAkte]() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, _ := ntNachgeruestet(t)
			a, _ := ntMandanten(t, db)
			baum := ntPflanzen(t, db, a)
			mussEinfuegen(t, db, a, &NtPfand{Akte: &baum.akte.ID})
			if err := loeschen(db, a, baum.akte.ID); !errors.Is(err, ErrReferenceInUse) {
				t.Fatalf("Löschen: %v, erwartet ErrReferenceInUse", err)
			}
			baum.mussStehen(t, db, a)
		})
	}
}

// Eine Instanz, die den Schemalauf nicht selbst gemacht hat, kennt den Stand auch.
func TestZweiteInstanzKenntDieFehlendenFremdschluessel(t *testing.T) {
	t.Parallel()
	db, store := ntNachgeruestet(t)
	zweite := ntStart(t, store, 2, ntMitVerweisen)
	a, _ := ntMandanten(t, db)
	baum := ntPflanzen(t, db, a)
	mussOk(t, Repo[NtAkte](zweite).Delete(a, baum.akte.ID))
	baum.mussAbgeraeumtSein(t, zweite, a)
}

func TestNeuAngelegteTabellenBrauchenKeineEigenePruefung(t *testing.T) {
	t.Parallel()
	db := ntStart(t, newTestStore(t), 1, ntMitVerweisen)
	for _, m := range db.reg.ordered {
		if db.enforcesRefs(m) {
			t.Errorf("%s: ORM++ prüft selbst, obwohl es den Fremdschlüssel gibt", m.name)
		}
		for _, f := range m.fields {
			if db.locksRef(f) {
				t.Errorf("%s.%s: Ziel wird gesperrt, obwohl es den Fremdschlüssel gibt", m.name, f.name)
			}
		}
	}
}

// Die Kaskade der Datenbank darf die Regeln darunter nicht verdecken.
func TestRegelUnterNativerKaskade(t *testing.T) {
	t.Parallel()
	alt := func(db *DB) {
		type NtSeite struct {
			ID ID `orm:"pk"`
		}
		type NtPfandSeite struct {
			ID ID `orm:"pk"`
		}
		Register[NtAkte](db, CRUD())
		Register[NtAnhang](db, CRUD())
		Register[NtSeite](db, CRUD())
		Register[NtPfandSeite](db, CRUD())
	}
	type NtPfandSeite struct {
		ID    ID  `orm:"pk"`
		Seite *ID `orm:"ref=NtSeite"`
	}
	neu := func(db *DB) {
		Register[NtAkte](db, CRUD())
		Register[NtAnhang](db, CRUD())
		Register[NtSeite](db, CRUD())
		Register[NtPfandSeite](db, CRUD())
	}
	for name, loeschen := range loeschWege[NtAkte]() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			ntStart(t, store, 1, alt).Close()
			db := ntStart(t, store, 2, neu)
			a, _ := ntMandanten(t, db)
			akte := &NtAkte{}
			mussEinfuegen(t, db, a, akte)
			anhang := &NtAnhang{Akte: akte.ID}
			mussEinfuegen(t, db, a, anhang)
			seite := &NtSeite{Anhang: &anhang.ID}
			mussEinfuegen(t, db, a, seite)
			pfand := &NtPfandSeite{Seite: &seite.ID}
			mussEinfuegen(t, db, a, pfand)

			if err := loeschen(db, a, akte.ID); !errors.Is(err, ErrReferenceInUse) {
				t.Fatalf("Löschen mit Pfand: %v, erwartet ErrReferenceInUse", err)
			}
			mussLesen[NtSeite](t, db, a, seite.ID)
			mussOk(t, Repo[NtPfandSeite](db).Delete(a, pfand.ID))
			mussOk(t, loeschen(db, a, akte.ID))
			mussFehlen[NtSeite](t, db, a, seite.ID)
		})
	}
}

type NtKnoten struct {
	ID     ID  `orm:"pk"`
	Eltern *ID `orm:"ref=NtKnoten,ondelete=cascade"`
}

func TestNachgetragenerSelbstverweisKaskadiert(t *testing.T) {
	t.Parallel()
	alt := func(db *DB) {
		type NtKnoten struct {
			ID ID `orm:"pk"`
		}
		Register[NtKnoten](db, CRUD())
	}
	neu := func(db *DB) { Register[NtKnoten](db, CRUD()) }
	for name, loeschen := range loeschWege[NtKnoten]() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			ntStart(t, store, 1, alt).Close()
			db := ntStart(t, store, 2, neu)
			a, _ := ntMandanten(t, db)
			wurzel := &NtKnoten{}
			mussEinfuegen(t, db, a, wurzel)
			kind := &NtKnoten{Eltern: &wurzel.ID}
			mussEinfuegen(t, db, a, kind)
			enkel := &NtKnoten{Eltern: &kind.ID}
			mussEinfuegen(t, db, a, enkel)
			wurzel.Eltern = &enkel.ID // Ringschluss
			mussOk(t, Repo[NtKnoten](db).Update(a, wurzel))

			mussOk(t, loeschen(db, a, wurzel.ID))
			for _, id := range []ID{wurzel.ID, kind.ID, enkel.ID} {
				mussFehlen[NtKnoten](t, db, a, id)
			}
		})
	}
}

// Ein vorhandener Fremdschlüssel mit anderer Löschregel: die deklarierte gilt,
// nur ein strengerer Fremdschlüssel behält recht.
func TestGeaenderteLoeschregel(t *testing.T) {
	t.Parallel()
	for name, fall := range ntRegelFaelle() {
		for weg, loeschen := range loeschWege[NtAkte]() {
			t.Run(name+"/"+weg, func(t *testing.T) {
				t.Parallel()
				fall.pruefe(t, loeschen)
			})
		}
	}
}

type ntRegelFall struct {
	alt, neu func(*DB)
	// erwartet: "weg" (Blatt gelöscht), "leer" (Verweis geleert), "bleibt" (Fehler)
	erwartet string
}

func (f ntRegelFall) pruefe(t *testing.T, loeschen func(*DB, context.Context, ID) error) {
	t.Helper()
	store := newTestStore(t)
	ntStart(t, store, 1, f.alt).Close()
	db := ntStart(t, store, 2, f.neu)
	a, _ := ntMandanten(t, db)
	akte := &NtAkte{}
	mussEinfuegen(t, db, a, akte)
	blatt := NewID()
	_, err := db.q().ExecContext(context.Background(),
		`INSERT INTO nt_blatt ("id", "akte", tenant_id) VALUES (?, ?, ?)`, blatt.String(), akte.ID.String(), tenantAus(a))
	mussOk(t, err)

	err = loeschen(db, a, akte.ID)
	rest, qerr := queryStrings(context.Background(), db.q(), `SELECT COALESCE("akte", '') FROM nt_blatt`, nil)
	mussOk(t, qerr)
	switch f.erwartet {
	case "weg":
		if err != nil || len(rest) != 0 {
			t.Errorf("Löschen: %v, Blätter %q, erwartet keine", err, rest)
		}
	case "leer":
		if err != nil || len(rest) != 1 || rest[0] != "" {
			t.Errorf("Löschen: %v, Blätter %q, erwartet ein leerer Verweis", err, rest)
		}
	case "bleibt":
		if !errors.Is(err, ErrReferenceInUse) || len(rest) != 1 || rest[0] != akte.ID.String() {
			t.Errorf("Löschen: %v, Blätter %q, erwartet ErrReferenceInUse", err, rest)
		}
	}
}

func tenantAus(ctx context.Context) string {
	t, _ := tenantFrom(ctx)
	return t.String()
}

func ntBlattCascade(db *DB) {
	type NtBlatt struct {
		ID   ID  `orm:"pk"`
		Akte *ID `orm:"ref=NtAkte,ondelete=cascade"`
	}
	Register[NtAkte](db, CRUD())
	Register[NtBlatt](db, CRUD())
}

func ntBlattSetNull(db *DB) {
	type NtBlatt struct {
		ID   ID  `orm:"pk"`
		Akte *ID `orm:"ref=NtAkte,ondelete=setnull"`
	}
	Register[NtAkte](db, CRUD())
	Register[NtBlatt](db, CRUD())
}

func ntBlattRestrict(db *DB) {
	type NtBlatt struct {
		ID   ID  `orm:"pk"`
		Akte *ID `orm:"ref=NtAkte"`
	}
	Register[NtAkte](db, CRUD())
	Register[NtBlatt](db, CRUD())
}

func ntRegelFaelle() map[string]ntRegelFall {
	return map[string]ntRegelFall{
		"cascade-zu-restrict": {ntBlattCascade, ntBlattRestrict, "bleibt"},
		"cascade-zu-setnull":  {ntBlattCascade, ntBlattSetNull, "leer"},
		"setnull-zu-cascade":  {ntBlattSetNull, ntBlattCascade, "weg"},
		"setnull-zu-restrict": {ntBlattSetNull, ntBlattRestrict, "bleibt"},
		"restrict-zu-cascade": {ntBlattRestrict, ntBlattCascade, "bleibt"},
		"restrict-zu-setnull": {ntBlattRestrict, ntBlattSetNull, "bleibt"},
	}
}

// Verwaiste Verweise aus dem Bestand halten weder Migrate noch andere Zugriffe auf.
func TestVerwaisterBestandStoertNicht(t *testing.T) {
	t.Parallel()
	alt := func(db *DB) {
		type NtVermerk struct {
			ID   ID `orm:"pk"`
			Akte *ID
		}
		Register[NtAkte](db, CRUD())
		Register[NtVermerk](db, CRUD())
	}
	neu := func(db *DB) {
		Register[NtAkte](db, CRUD())
		Register[NtVermerk](db, CRUD())
	}
	store := newTestStore(t)
	db := ntStart(t, store, 1, alt)
	tenant := neuerTenant(t, db, "A")
	ctx := WithTenant(context.Background(), tenant)
	fehlt, waise := NewID(), NewID()
	_, err := db.q().ExecContext(context.Background(),
		`INSERT INTO nt_vermerk ("id", "akte", tenant_id) VALUES (?, ?, ?)`, waise.String(), fehlt.String(), tenant.String())
	mussOk(t, err)
	db.Close()

	db = ntStart(t, store, 2, neu)
	akte := &NtAkte{}
	mussEinfuegen(t, db, ctx, akte)
	mussOk(t, Repo[NtAkte](db).Delete(ctx, akte.ID))
	if v := mussLesen[NtVermerk](t, db, ctx, waise); v.Akte == nil || *v.Akte != fehlt {
		t.Errorf("Verweis ohne Ziel: %v", v.Akte)
	}
	var sicherung bytes.Buffer
	mussOk(t, db.Tenants().Export(context.Background(), tenant, &sicherung))
	mussOk(t, db.Tenants().Archive(context.Background(), tenant))
	mussOk(t, db.Tenants().Import(context.Background(), tenant, &sicherung))
	mussLesen[NtVermerk](t, db, ctx, waise)
	mussOk(t, Repo[NtVermerk](db).Delete(ctx, waise))
}

// Verweise von Event-Modellen haben nie einen Fremdschlüssel.
func TestVerweisEinesEventModellsHaeltBeideLoeschwegeAuf(t *testing.T) {
	t.Parallel()
	for name, loeschen := range loeschWege[Halter]() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ctx, halter, _ := vorgangDB(t)
			_, err := New[Vorgang](db).Append(ctx, VorgangZugeordnet{Halter: halter})
			mussOk(t, err)
			if err := loeschen(db, ctx, halter); !errors.Is(err, ErrReferenceInUse) {
				t.Fatalf("Löschen: %v, erwartet ErrReferenceInUse", err)
			}
			mussLesen[Halter](t, db, ctx, halter)
		})
	}
}

type NtArt struct {
	ID ID `orm:"pk"`
}

type NtPosten struct {
	ID  ID  `orm:"pk"`
	Art *ID `orm:"ref=NtArt,ondelete=cascade"`
}

type NtMerker struct {
	ID  ID  `orm:"pk"`
	Art *ID `orm:"ref=NtArt"`
}

// Auf ein Ziel ohne Mandant zeigen Zeilen aller Mandanten und Regionen.
func TestZielOhneMandantGiltInAllenRegionen(t *testing.T) {
	t.Parallel()
	modelle := func(db *DB) {
		Register[NtArt](db, CRUD(), TenantFree(), GeoGlobal())
		Register[NtPosten](db, CRUD())
		Register[NtMerker](db, CRUD())
		Topology(db, syncRegionen...)
	}
	store := newTestStore(t)
	ntStart(t, store, 1, func(db *DB) {
		type NtPosten struct {
			ID ID `orm:"pk"`
		}
		type NtMerker struct {
			ID ID `orm:"pk"`
		}
		Register[NtArt](db, CRUD(), TenantFree(), GeoGlobal())
		Register[NtPosten](db, CRUD())
		Register[NtMerker](db, CRUD())
		Topology(db, syncRegionen...)
	}).Close()
	db := ntStart(t, store, 2, modelle)
	a, b := ntMandanten(t, db)
	hier, dort := WithGeo(a, "eu-central"), WithGeo(b, "na")
	art := &NtArt{}
	mussEinfuegen(t, db, hier, art)
	posten := &NtPosten{Art: &art.ID}
	mussEinfuegen(t, db, dort, posten)
	merker := &NtMerker{Art: &art.ID}
	mussEinfuegen(t, db, dort, merker)

	if err := Repo[NtArt](db).Delete(hier, art.ID); !errors.Is(err, ErrReferenceInUse) {
		t.Fatalf("Löschen mit Verweis in fremder Region: %v, erwartet ErrReferenceInUse", err)
	}
	mussOk(t, Repo[NtMerker](db).Delete(dort, merker.ID))
	mussOk(t, Repo[NtArt](db).Delete(hier, art.ID))
	mussFehlen[NtPosten](t, db, dort, posten.ID)
}

// Zwischen Prüfung und Schreiben darf das Ziel nicht verschwinden.
func TestNachgetragenerVerweisSperrtSeinZiel(t *testing.T) {
	t.Parallel()
	db, _ := ntNachgeruestet(t)
	if db.dial.forKeyShare() == "" {
		t.Skip("SQLite lässt Transaktionen nicht nebeneinander schreiben")
	}
	a, _ := ntMandanten(t, db)
	akte, andere := &NtAkte{}, &NtAkte{}
	mussEinfuegen(t, db, a, akte, andere)

	anhang := &NtAnhang{Akte: akte.ID}
	mussOk(t, nebenOffenerTx(t, db, a,
		func(tx Tx) error { return Repo[NtAnhang](tx).Insert(a, anhang) },
		func() error { return Repo[NtAkte](db).Delete(a, akte.ID) }))
	mussFehlen[NtAnhang](t, db, a, anhang.ID)

	err := nebenOffenerTx(t, db, a,
		func(tx Tx) error { return Repo[NtAkte](tx).Delete(a, andere.ID) },
		func() error { return Repo[NtAnhang](db).Insert(a, &NtAnhang{Akte: andere.ID}) })
	if !errors.Is(err, ErrInvalidReference) {
		t.Errorf("Insert neben dem Löschen: %v, erwartet ErrInvalidReference", err)
	}
}

// Die geänderte Regel gilt auch eine Ebene unter einer Kaskade der Datenbank.
func TestGeaenderteLoeschregelUnterNativerKaskade(t *testing.T) {
	t.Parallel()
	seiteKaskadiert := func(db *DB) {
		Register[NtAkte](db, CRUD())
		Register[NtAnhang](db, CRUD())
		Register[NtSeite](db, CRUD())
	}
	seiteHaelt := func(db *DB) {
		type NtSeite struct {
			ID     ID  `orm:"pk"`
			Anhang *ID `orm:"ref=NtAnhang"`
		}
		Register[NtAkte](db, CRUD())
		Register[NtAnhang](db, CRUD())
		Register[NtSeite](db, CRUD())
	}
	seiteBleibt := func(db *DB) {
		type NtSeite struct {
			ID     ID  `orm:"pk"`
			Anhang *ID `orm:"ref=NtAnhang,ondelete=setnull"`
		}
		Register[NtAkte](db, CRUD())
		Register[NtAnhang](db, CRUD())
		Register[NtSeite](db, CRUD())
	}
	for name, fall := range map[string]struct {
		alt, neu func(*DB)
		fehler   error
		seiten   []string // Verweise der übrigen Seiten; %s steht für den Anhang
	}{
		"cascade-zu-restrict": {seiteKaskadiert, seiteHaelt, ErrReferenceInUse, []string{"%s"}},
		"cascade-zu-setnull":  {seiteKaskadiert, seiteBleibt, nil, []string{""}},
		"setnull-zu-cascade":  {seiteBleibt, seiteKaskadiert, nil, nil},
	} {
		for weg, loeschen := range loeschWege[NtAkte]() {
			t.Run(name+"/"+weg, func(t *testing.T) {
				t.Parallel()
				store := newTestStore(t)
				ntStart(t, store, 1, fall.alt).Close()
				db := ntStart(t, store, 2, fall.neu)
				a, _ := ntMandanten(t, db)
				akte := &NtAkte{}
				mussEinfuegen(t, db, a, akte)
				anhang := &NtAnhang{Akte: akte.ID}
				mussEinfuegen(t, db, a, anhang)
				_, err := db.q().ExecContext(context.Background(),
					`INSERT INTO nt_seite ("id", "anhang", tenant_id) VALUES (?, ?, ?)`, NewID().String(), anhang.ID.String(), tenantAus(a))
				mussOk(t, err)

				if err := loeschen(db, a, akte.ID); !errors.Is(err, fall.fehler) {
					t.Errorf("Löschen: %v, erwartet %v", err, fall.fehler)
				}
				rest, err := queryStrings(context.Background(), db.q(), `SELECT COALESCE("anhang", '') FROM nt_seite`, nil)
				mussOk(t, err)
				var soll []string
				for _, s := range fall.seiten {
					soll = append(soll, strings.ReplaceAll(s, "%s", anhang.ID.String()))
				}
				if !slices.Equal(rest, soll) {
					t.Errorf("Seiten %q, erwartet %q", rest, soll)
				}
			})
		}
	}
}

// Wird ein partitioniertes Ziel GeoGlobal, bleiben verwaiste Zeilen ohne
// Fremdschlüssel, und die Löschregel gilt weiter.
func TestUmbauAufGeoGlobalMitVerwaistenZeilen(t *testing.T) {
	t.Parallel()
	modelle := func(opts ...ModelOption) func(*DB) {
		return func(db *DB) {
			Register[NtAkte](db, CRUD(), opts...)
			Register[NtAnhang](db, CRUD())
			Topology(db, syncRegionen...)
		}
	}
	store := newTestStore(t)
	db := ntStart(t, store, 1, modelle())
	if !partitioniert(db) {
		t.Skip("nur PostgreSQL und YugabyteDB partitionieren")
	}
	tenant := neuerTenant(t, db, "A")
	ctx := WithGeo(WithTenant(context.Background(), tenant), "eu-central")
	_, err := db.q().ExecContext(context.Background(),
		`INSERT INTO nt_anhang ("id", "akte", tenant_id, geo) VALUES (?, ?, ?, 'eu-central')`,
		NewID().String(), NewID().String(), tenant.String())
	mussOk(t, err)
	db.Close()

	db = ntStart(t, store, 2, modelle(GeoGlobal()))
	akte := &NtAkte{}
	mussEinfuegen(t, db, ctx, akte)
	anhang := &NtAnhang{Akte: akte.ID}
	mussEinfuegen(t, db, ctx, anhang)
	mussOk(t, Repo[NtAkte](db).Delete(ctx, akte.ID))
	mussFehlen[NtAnhang](t, db, ctx, anhang.ID)
}

// Ein Umbau für die Topologie rüstet keinen Fremdschlüssel nach.
func TestUmbauPartitionierterTabellenMitVerwaistenZeilen(t *testing.T) {
	t.Parallel()
	modelle := func(topologie ...RegionDecl) func(*DB) {
		return func(db *DB) {
			Register[NtAkte](db, CRUD(), GeoGlobal())
			Register[NtAnhang](db, CRUD())
			Topology(db, topologie...)
		}
	}
	store := newTestStore(t)
	ntStart(t, store, 1, func(db *DB) {
		type NtAnhang struct {
			ID ID `orm:"pk"`
		}
		Register[NtAkte](db, CRUD(), GeoGlobal())
		Register[NtAnhang](db, CRUD())
	}).Close()
	db := ntStart(t, store, 2, modelle())
	tenant := neuerTenant(t, db, "A")
	ctx := WithGeo(WithTenant(context.Background(), tenant), "eu-central")
	_, err := db.q().ExecContext(context.Background(),
		`INSERT INTO nt_anhang ("id", "akte", tenant_id) VALUES (?, ?, ?)`,
		NewID().String(), NewID().String(), tenant.String())
	mussOk(t, err)
	db.Close()

	db = ntStart(t, store, 2, modelle(syncRegionen...))
	akte := &NtAkte{}
	mussEinfuegen(t, db, ctx, akte)
	anhang := &NtAnhang{Akte: akte.ID}
	mussEinfuegen(t, db, ctx, anhang)
	mussOk(t, Repo[NtAkte](db).Delete(ctx, akte.ID))
	mussFehlen[NtAnhang](t, db, ctx, anhang.ID)
}
