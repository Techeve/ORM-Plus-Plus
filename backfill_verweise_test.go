package orm

import (
	"context"
	"testing"
)

type NlOrdner struct {
	ID     ID `orm:"pk"`
	Eltern *ID
}

type NlOrdnerV1 struct {
	ID     ID `orm:"pk"`
	Eltern *ID
}

type NlMappe struct {
	ID     ID  `orm:"pk"`
	Eltern *ID `orm:"ref=NlMappe"`
}

func nlOrdnerGen1(db *DB) { Register[NlOrdner](db, CRUD()) }

func nlMappeGen2(db *DB) {
	Register[NlMappe](db, CRUD())
	SchemaVersion(db, 2)
	MigrationTo(db, 2, ReplaceModel[NlOrdnerV1, NlMappe](func(_ context.Context, old NlOrdnerV1) (NlMappe, error) {
		return NlMappe{Eltern: old.Eltern}, nil
	}))
}

func nlVerschiebe(t *testing.T, db *DB, ctx context.Context, kind *NlOrdner, eltern ID) {
	t.Helper()
	kind.Eltern = &eltern
	mussOk(t, Repo[NlOrdner](db).Update(ctx, kind))
}

func nlMappeLiegtIn(t *testing.T, db *DB, ctx context.Context, kind, eltern ID) {
	t.Helper()
	if m := mussLesen[NlMappe](t, db, ctx, kind); m.Eltern == nil || *m.Eltern != eltern {
		t.Fatalf("Mappe %s: Eltern %v, erwartet %s", kind, m.Eltern, eltern)
	}
}

// Ein Ordner darf in einem jüngeren liegen, im selben Stapel oder erst in einem späteren.
func TestBackfillSelbstverweisAufJuengereZeile(t *testing.T) {
	t.Parallel()
	for name, stapel := range map[string]int{"ein Stapel": 1000, "je Zeile": 1} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			alt := mussStarten(t, store, nlOrdnerGen1)
			a, b, c := &NlOrdner{}, &NlOrdner{}, &NlOrdner{}
			mussEinfuegen(t, alt, einzeln, a, b, c)
			nlVerschiebe(t, alt, einzeln, a, c.ID)
			nlVerschiebe(t, alt, einzeln, b, a.ID)

			neu := nlMigriere(t, store, nlMappeGen2, MigrationPlan{BatchSize: stapel}, nil)

			nlMappeLiegtIn(t, neu, einzeln, a.ID, c.ID)
			nlMappeLiegtIn(t, neu, einzeln, b.ID, a.ID)
			nlNurZurueckgestellt(t, neu, 0)
		})
	}
}

func TestNachlaufSelbstverweiseImKreis(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, nlOrdnerGen1)
	neu := mussStarten(t, store, nlMappeGen2)
	a, b := &NlOrdner{}, &NlOrdner{}
	mussEinfuegen(t, alt, einzeln, a, b)
	nlVerschiebe(t, alt, einzeln, a, b.ID)
	nlVerschiebe(t, alt, einzeln, b, a.ID)

	nlNurZurueckgestellt(t, neu, 0)

	nlMappeLiegtIn(t, neu, einzeln, a.ID, b.ID)
	nlMappeLiegtIn(t, neu, einzeln, b.ID, a.ID)
}

func TestBackfillSelbstverweisNurImEigenenTenant(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, nlOrdnerGen1)
	a, b := nlMandant(t, alt, "a"), nlMandant(t, alt, "b")
	fremd, eigen := &NlOrdner{}, &NlOrdner{}
	mussEinfuegen(t, alt, b, fremd)
	mussEinfuegen(t, alt, a, eigen)
	nlVerschiebe(t, alt, a, eigen, fremd.ID)

	neu := nlMigriere(t, store, nlMappeGen2, MigrationPlan{}, nil)

	if m, err := Repo[NlMappe](neu).Get(a, eigen.ID); err == nil && m.Eltern != nil {
		t.Fatalf("Verweis in den anderen Tenant übernommen: %s", m.Eltern)
	}
	if st, err := neu.MigrationStatus(context.Background()); err != nil || st.Deferred != 1 {
		t.Fatalf("zurückgestellt: %+v, %v", st, err)
	}
}

type NlKnoten struct {
	ID     ID `orm:"pk"`
	Eltern ID
}

type NlKnotenV1 struct {
	ID     ID `orm:"pk"`
	Eltern ID
}

type NlAst struct {
	ID     ID `orm:"pk"`
	Eltern ID `orm:"ref=NlAst"`
}

// Ein Pflichtverweis lässt sich nicht leer anlegen: Das Ziel kommt zuerst.
func TestBackfillPflichtverweisAufJuengereZeile(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, func(db *DB) { Register[NlKnoten](db, CRUD()) })
	kind, mitte, wurzel := &NlKnoten{ID: NewID()}, &NlKnoten{ID: NewID()}, &NlKnoten{ID: NewID()}
	kind.Eltern, mitte.Eltern, wurzel.Eltern = mitte.ID, wurzel.ID, wurzel.ID
	mussEinfuegen(t, alt, einzeln, kind, mitte, wurzel)

	neu := nlMigriere(t, store, func(db *DB) {
		Register[NlAst](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, ReplaceModel[NlKnotenV1, NlAst](func(_ context.Context, old NlKnotenV1) (NlAst, error) {
			return NlAst{Eltern: old.Eltern}, nil
		}))
	}, MigrationPlan{BatchSize: 1}, nil)

	nlNurZurueckgestellt(t, neu, 0)
	for _, k := range []*NlKnoten{kind, mitte, wurzel} {
		if got := mussLesen[NlAst](t, neu, einzeln, k.ID); got.Eltern != k.Eltern {
			t.Fatalf("Ast %s: Eltern %s, erwartet %s", k.ID, got.Eltern, k.Eltern)
		}
	}
}

type NlBestellung struct {
	ID    ID `orm:"pk"`
	Kunde ID
}

type NlBestellungV1 struct {
	ID    ID `orm:"pk"`
	Kunde ID
}

type NlKauf struct {
	ID    ID `orm:"pk"`
	Konto ID `orm:"ref=Account"`
}

func nlKaufGen1(db *DB) {
	Register[Customer](db, CRUD())
	Register[NlBestellung](db, CRUD())
}

func nlKaufGen2(db *DB) {
	kundenGen2()(db)
	Register[NlKauf](db, CRUD())
	MigrationTo(db, 2, ReplaceModel[NlBestellungV1, NlKauf](func(_ context.Context, old NlBestellungV1) (NlKauf, error) {
		return NlKauf{Konto: old.Kunde}, nil
	}))
}

// Entsteht ein Ziel, während seine Tabelle schon übertragen ist, liegt es nur in der
// Warteschlange: Der folgende Schritt wendet sie vorher an.
func TestBackfillWendetFertigeTabellenZuerstAn(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := mussStarten(t, store, nlKaufGen1)
	kunde := &Customer{Name: "alt"}
	mussEinfuegen(t, alt, einzeln, kunde)
	mussEinfuegen(t, alt, einzeln, &NlBestellung{Kunde: kunde.ID})
	spaeter := &Customer{Name: "spaeter"}
	var bestellung *NlBestellung

	neu := nlMigriere(t, store, nlKaufGen2, MigrationPlan{}, func() {
		if bestellung == nil {
			mussEinfuegen(t, alt, einzeln, spaeter)
			bestellung = &NlBestellung{Kunde: spaeter.ID}
			mussEinfuegen(t, alt, einzeln, bestellung)
		}
	})

	nlNurZurueckgestellt(t, neu, 0)
	if got := mussLesen[NlKauf](t, neu, einzeln, bestellung.ID); got.Konto != spaeter.ID {
		t.Fatalf("Kauf: %+v", got)
	}
}
