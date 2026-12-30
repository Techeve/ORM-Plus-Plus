package orm

import (
	"context"
	"strings"
	"testing"
)

type MitGeo struct {
	ID  ID `orm:"pk"`
	Geo string
}

type MitReplikaten struct {
	ID          ID `orm:"pk"`
	GeoReplicas string
}

type MitMandantenfeld struct {
	ID       ID `orm:"pk"`
	TenantID ID
}

type MitSuchkollision struct {
	ID          ID     `orm:"pk"`
	Mail        string `orm:"encrypted,lookup"`
	Mail_Lookup string
}

type AkteMitGeo struct {
	Aggregate

	Geo string
}

func (a *AkteMitGeo) Apply(Event) error { return nil }

type AkteMitMandant struct {
	Aggregate

	TenantID ID
}

func (a *AkteMitMandant) Apply(Event) error { return nil }

func TestFeldAufSpalteDerEngineWirdAbgelehnt(t *testing.T) {
	t.Parallel()
	ereignisse := Events(E[EreignisKlar]("akte.angelegt"))
	for name, register := range map[string]func(*DB){
		"geo":                func(db *DB) { Register[MitGeo](db, CRUD()) },
		"geo ohne Mandant":   func(db *DB) { Register[MitGeo](db, CRUD(), TenantFree()) },
		"geo im Aggregat":    func(db *DB) { Register[AkteMitGeo](db, EventSourced(), ereignisse) },
		"geo_replicas":       func(db *DB) { Register[MitReplikaten](db, CRUD(), GeoFlexible()) },
		"tenant_id":          func(db *DB) { Register[MitMandantenfeld](db, CRUD()) },
		"tenant_id Aggregat": func(db *DB) { Register[AkteMitMandant](db, EventSourced(), ereignisse) },
		"Suchspalte doppelt": func(db *DB) { Register[MitSuchkollision](db, CRUD()) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := anlage(t, newTestStore(t), 1, register, Encryption(StaticKey(testKey(1))))
			if err == nil || !strings.Contains(err.Error(), "Spalte") {
				t.Fatalf("Migrate: %v, erwartet Ablehnung der Spalte", err)
			}
		})
	}
}

func TestMandantenfreiesModellDarfTenantIDTragen(t *testing.T) {
	t.Parallel()
	db := mussAnlage(t, newTestStore(t), 1, func(db *DB) {
		Register[MitMandantenfeld](db, CRUD(), TenantFree())
		Register[MitReplikaten](db, CRUD())
	})
	ctx := context.Background()
	fuer := NewID()
	repo := Repo[MitMandantenfeld](db)
	if err := repo.Insert(ctx, &MitMandantenfeld{TenantID: fuer}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	treffer, err := repo.Query(ctx).Where(Eq("TenantID", fuer)).All()
	if err != nil || len(treffer) != 1 || treffer[0].TenantID != fuer {
		t.Fatalf("All: %v, %v", treffer, err)
	}
	if err := Repo[MitReplikaten](db).Insert(einMandant(ctx), &MitReplikaten{GeoReplicas: "x"}); err != nil {
		t.Fatalf("Insert geo_replicas: %v", err)
	}
}
