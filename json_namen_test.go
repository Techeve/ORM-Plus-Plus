package orm

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

// Gleiche JSON-Namen auf oberster Ebene: Ein Tag nimmt dem Feld dieses Namens den Platz,
// encoding/json lässt es dann aus.
type Karteikarte struct {
	ID       ID     `orm:"pk"`
	Eins     string `json:"Zwei"`
	Zwei     string
	Drei     string
	Verdeckt string `orm:"-" json:"Drei"`
}

func TestGleicheJSONNamenUeberstehenExportUndImport(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), crudModell[Karteikarte]())
	bg := context.Background()
	mandant, err := db.Tenants().Create(bg, TenantInfo{Name: "Kartei"})
	mussOk(t, err)
	ctx := WithTenant(bg, mandant.ID)
	karte := Karteikarte{Eins: "eins", Zwei: "zwei", Drei: "drei"}
	mussEinfuegen(t, db, ctx, &karte)

	var strom bytes.Buffer
	mussOk(t, db.Tenants().Export(bg, mandant.ID, &strom))
	// Archiviert ersetzt der Import den Bestand.
	mussOk(t, db.Tenants().Archive(bg, mandant.ID))
	mussOk(t, db.Tenants().Import(bg, mandant.ID, &strom))

	if got := mussLesen[Karteikarte](t, db, ctx, karte.ID); *got != karte {
		t.Fatalf("nach dem Import %+v, vorher %+v", *got, karte)
	}
}

type RegalBefuellt struct{ Links, Rechts string }

type Regal struct {
	Aggregate

	Links  string `json:"Rechts"`
	Rechts string
}

func (m *Regal) Apply(e Event) error {
	if b, ok := e.Payload.(RegalBefuellt); ok {
		m.Links, m.Rechts = b.Links, b.Rechts
	}
	return nil
}

func TestGleicheJSONNamenUeberstehenDenSnapshot(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[Regal](db, EventSourced(), SnapshotEvery(1), Events(E[RegalBefuellt]("regal.befuellt")))
	})
	bg := context.Background()
	ctx := einMandant(bg)
	regal := New[Regal](db)
	_, err := regal.Append(ctx, RegalBefuellt{Links: "l", Rechts: "r"})
	mussOk(t, err)
	m := modelVon[Regal](db)
	mussOk(t, db.maybeSnapshot(bg, m, ""))

	geladen, err := Load[Regal](ctx, db, regal.ID())
	mussOk(t, err)
	if geladen.Links != "l" || geladen.Rechts != "r" {
		t.Fatalf("aus dem Snapshot: %q, %q", geladen.Links, geladen.Rechts)
	}
	// Ein früherer Stand ohne den Zusatz heilt: Er wird aus den Ereignissen neu aufgebaut.
	if err := restoreSnapshot(m, &Regal{}, []byte(`{}`)); !errors.Is(err, errSnapshotIncomplete) {
		t.Fatalf("Stand ohne Zusatz: %v", err)
	}
}

type OrdnerOhneSpalte struct {
	Aggregate

	Titel  string `json:"Merker"`
	Merker string `orm:"-"`
}

func (o *OrdnerOhneSpalte) Apply(Event) error { return nil }

type OrdnerTiefDoppelt struct {
	Aggregate

	Tief []struct {
		A string `json:"B"`
		B string
	} `orm:"-"`
}

func (o *OrdnerTiefDoppelt) Apply(Event) error { return nil }

type ordnerEbene struct {
	Merker string `orm:"-"`
}

// Das Feld der oberen Ebene schlägt das gleich benannte darunter.
type OrdnerVerdeckt struct {
	Aggregate
	*ordnerEbene `orm:"-"`

	Merker string
}

func (o *OrdnerVerdeckt) Apply(Event) error { return nil }

func TestZustandMitGleichenJSONNamenBekommtKeineSnapshots(t *testing.T) {
	t.Parallel()
	ereignisse := Events(E[RegalBefuellt]("regal.befuellt"))
	db := mussStarten(t, newTestStore(t), func(db *DB) {
		Register[OrdnerOhneSpalte](db, EventSourced(), ereignisse)
		Register[OrdnerTiefDoppelt](db, EventSourced(), ereignisse)
	})
	for name, m := range map[string]*model{
		"Feld ohne Spalte":  modelVon[OrdnerOhneSpalte](db),
		"tiefer im Zustand": modelVon[OrdnerTiefDoppelt](db),
	} {
		if m.snapshots() {
			t.Errorf("%s: der Snapshot verlöre ein Feld", name)
		}
	}
}

type DoppelterName struct {
	A string `json:"B"`
	B string
}

type Grundlage struct{ Name string }
type linkerZweig struct{ Grundlage }
type rechterZweig struct{ Grundlage }

type EreignisVerdeckt struct {
	Grundlage
	Name string
}

type EreignisZweigleisig struct {
	linkerZweig
	rechterZweig
}

type jsonRing struct {
	Naechster *jsonRing
	Kinder    map[string][]jsonRing
}

// eigeneForm schreibt sich selbst, ihre Feldnamen zählen nicht.
type eigeneForm struct{ DoppelterName }

func (eigeneForm) MarshalJSON() ([]byte, error) { return []byte(`{}`), nil }

type EreignisUnbedenklich struct {
	Ring     jsonRing
	Eigen    eigeneForm
	Aus      string `json:"-"`
	Klein    string `json:"aus"`
	Gross    string `json:"Aus"`
	Strich   string `json:"-,"` //nolint:staticcheck // ungewöhnlicher Name, Absicht
	verdeckt string //nolint:unused // gehört zur geprüften Form
}

func TestGleicheJSONNamenInJSONFeldernUndEreignissenWerdenAbgelehnt(t *testing.T) {
	t.Parallel()
	type Direkt struct {
		ID     ID            `orm:"pk"`
		Inhalt DoppelterName `orm:"json"`
	}
	type Liste struct {
		ID     ID              `orm:"pk"`
		Inhalt []DoppelterName `orm:"json"`
	}
	type Karte struct {
		ID     ID                           `orm:"pk"`
		Inhalt map[string]*[2]DoppelterName `orm:"json"`
	}
	type Verschachtelt struct {
		ID     ID                                    `orm:"pk"`
		Inhalt *struct{ Tief []EreignisZweigleisig } `orm:"json"`
	}
	ereignis := func(e EventDecl) func(*DB) {
		return func(db *DB) { Register[AkteES](db, EventSourced(), Events(e)) }
	}
	for name, fall := range map[string]struct {
		modell func(*DB)
		teile  []string
	}{
		"json-Feld":      {crudModell[Direkt](), []string{"Inhalt.A", "Inhalt.B"}},
		"in einer Liste": {crudModell[Liste](), []string{"Inhalt.A", "Inhalt.B"}},
		"in einer Karte": {crudModell[Karte](), []string{"Inhalt.A", "Inhalt.B"}},
		"zwei Zweige":    {crudModell[Verschachtelt](), []string{"Grundlage.Name"}},
		"Ereignis":       {ereignis(E[DoppelterName]("x")), []string{`"x"`, ".A", ".B"}},
		"tiefer im Ereignis": {ereignis(E[struct{ Inhalt DoppelterName }]("x")),
			[]string{"Inhalt.A", "Inhalt.B"}},
		"verdecktes Feld": {ereignis(E[EreignisVerdeckt]("x")), []string{"Grundlage.Name"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := deklariert(fall.modell)
			for _, teil := range append(fall.teile, `json:"-"`) {
				if err == nil || !strings.Contains(err.Error(), teil) {
					t.Fatalf("Meldung %v, erwartet Ablehnung mit %q", err, teil)
				}
			}
		})
	}
}

func TestEindeutigeJSONNamenBleibenErlaubt(t *testing.T) {
	t.Parallel()
	type Beleg struct {
		ID     ID                   `orm:"pk"`
		Inhalt EreignisUnbedenklich `orm:"json"`
	}
	mussOk(t, deklariert(crudModell[Beleg](), func(db *DB) {
		Register[AkteES](db, EventSourced(), Events(E[EreignisUnbedenklich]("akte.angelegt")))
	}))
}
