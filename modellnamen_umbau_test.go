package orm

import (
	"context"
	"strings"
	"testing"
)

// Wege weg von vergebenen Namen über ReplaceModel.

func ersetzt[Alt, Neu any]() MigrationStep {
	return ReplaceModel[Alt, Neu](func(context.Context, Alt) (neu Neu, err error) { return neu, nil })
}

// Eine Alt-Tabelle mit der Endung eines Zwischenstands hielte der Umbau für seinen Rest.
func TestAltTabelleDarfNichtWieEinZwischenstandHeissen(t *testing.T) {
	t.Parallel()
	type Bestellung struct {
		ID ID `orm:"pk"`
	}
	type OrderOrmppneuV1 struct {
		ID ID `orm:"pk"`
	}
	type OrderOrmppwegV1 struct {
		ID ID `orm:"pk"`
	}
	type OrderVorgeo struct {
		ID ID `orm:"pk"`
	}
	type OrderVorglobalV1 struct {
		ID ID `orm:"pk"`
	}
	type PgStandV1 struct {
		ID ID `orm:"pk"`
	}
	for tabelle, schritt := range map[string]MigrationStep{
		"order_ormppneu":  ersetzt[OrderOrmppneuV1, Bestellung](),
		"order_ormppweg":  ersetzt[OrderOrmppwegV1, Bestellung](),
		"order_vorgeo":    ersetzt[OrderVorgeo, Bestellung](),
		"order_vorglobal": ersetzt[OrderVorglobalV1, Bestellung](),
	} {
		db := &DB{}
		MigrationTo(db, 2, schritt)
		err := db.checkMigrationSteps()
		hinweis := `ALTER TABLE "` + tabelle + `" RENAME TO`
		if err == nil || !strings.Contains(err.Error(), hinweis) {
			t.Errorf("%s: %v, erwartet %s", tabelle, err, hinweis)
		}
	}
	db := &DB{}
	MigrationTo(db, 2, ersetzt[PgStandV1, Bestellung]())
	mussOk(t, db.checkMigrationSteps())
}

func TestAltTabelleAlsZwischenstandWirdVorJederAenderungAbgelehnt(t *testing.T) {
	t.Parallel()
	type OrderLegacy struct {
		ID ID `orm:"pk"`
		Nr string
	}
	type OrderLegacyV1 struct {
		ID ID `orm:"pk"`
		Nr string
	}
	type OrderVorgeoV1 struct {
		ID ID `orm:"pk"`
		Nr string
	}
	type Bestellung struct {
		ID ID `orm:"pk"`
		Nr string
	}
	mit := func(schritt MigrationStep) func(*DB) {
		return func(db *DB) {
			Register[Bestellung](db, CRUD())
			SchemaVersion(db, 2)
			MigrationTo(db, 2, schritt)
		}
	}
	store := newTestStore(t)
	bg := context.Background()
	ctx := einMandant(bg)
	alt := mussStarten(t, store, crudModell[OrderLegacy]())
	zeile := &OrderLegacy{Nr: "A-1"}
	mussEinfuegen(t, alt, ctx, zeile)
	umbenennen := func(von, nach string) {
		_, err := alt.q().ExecContext(bg, `ALTER TABLE "`+von+`" RENAME TO "`+nach+`"`)
		mussOk(t, err)
	}
	umbenennen("order_legacy", "order_vorgeo")

	_, err := startDB(t, store, mit(ersetzt[OrderVorgeoV1, Bestellung]()))
	if err == nil || !strings.Contains(err.Error(), "RENAME TO") {
		t.Fatalf("Migrate: %v, erwartet Ablehnung", err)
	}
	spalten, err := alt.dial.tableColumns(alt.q(), "bestellung")
	mussOk(t, err)
	if len(spalten) != 0 || spalte(t, alt, "order_vorgeo", "nr", zeile.ID) != "A-1" {
		t.Fatalf("Migrate hat vor der Ablehnung etwas geändert: %v", spalten)
	}

	umbenennen("order_vorgeo", "order_legacy")
	neu := mussStarten(t, store, mit(ReplaceModel[OrderLegacyV1, Bestellung](
		func(_ context.Context, o OrderLegacyV1) (Bestellung, error) { return Bestellung{Nr: o.Nr}, nil })))
	if got := mussLesen[Bestellung](t, neu, ctx, zeile.ID); got.Nr != "A-1" {
		t.Fatalf("Nr = %q", got.Nr)
	}
}

// Ein Feld Xmin ließ sich bisher nur auf SQLite anlegen. ReplaceModel führt davon weg.
func TestReplaceModelFuehrtVonSystemspalteWeg(t *testing.T) {
	t.Parallel()
	type Konto struct {
		ID   ID `orm:"pk"`
		Name string
	}
	type KontoV1 struct {
		ID   ID `orm:"pk"`
		Name string
		Xmin int64
	}
	type Buchungskonto struct {
		ID    ID `orm:"pk"`
		Name  string
		Stand int64
	}
	store := newTestStore(t)
	bg := context.Background()
	ctx := einMandant(bg)
	alt := mussStarten(t, store, crudModell[Konto]())
	if alt.dial.name() != "sqlite" {
		t.Skip("nur SQLite kennt eine Spalte xmin neben der Systemspalte")
	}
	konto := &Konto{Name: "Kasse"}
	mussEinfuegen(t, alt, ctx, konto)
	_, err := alt.q().ExecContext(bg, `ALTER TABLE "konto" ADD COLUMN "xmin" INTEGER NOT NULL DEFAULT 7`)
	mussOk(t, err)

	neu := mussStarten(t, store, func(db *DB) {
		Register[Buchungskonto](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, ReplaceModel[KontoV1, Buchungskonto](
			func(_ context.Context, k KontoV1) (Buchungskonto, error) {
				return Buchungskonto{Name: k.Name, Stand: k.Xmin}, nil
			}))
	})
	if got := mussLesen[Buchungskonto](t, neu, ctx, konto.ID); got.Stand != 7 || got.Name != "Kasse" {
		t.Fatalf("übernommen: %+v", got)
	}
}
