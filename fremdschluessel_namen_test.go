package orm

import (
	"context"
	"slices"
	"testing"
)

// Lange Tabellen- und Spaltennamen: Zwei Schlüssel dürfen nicht gekürzt gleich heißen.
func TestLangeFremdschluesselNamenBleibenVerschieden(t *testing.T) {
	t.Parallel()
	type Halterin struct {
		ID ID `orm:"pk"`
	}
	type CustomerBillingAccountHistory struct {
		ID                                  ID  `orm:"pk"`
		PrimaryContactPersonReferenceId     *ID `orm:"ref=Halterin,ondelete=setnull"`
		PrimaryContactPersonReferenceBackup *ID `orm:"ref=Halterin,ondelete=setnull"`
	}
	setup := func(version int, global, topologie bool) func(*DB) {
		return func(db *DB) {
			var opts []ModelOption
			if global {
				opts = append(opts, GeoGlobal())
			}
			Register[Halterin](db, CRUD(), opts...)
			Register[CustomerBillingAccountHistory](db, CRUD())
			if topologie {
				Topology(db, Region("eu"), Region("na"))
			}
			SchemaVersion(db, version)
		}
	}
	faelle := map[string][2]func(*DB){
		// Ziel wird global: Die Schlüssel kommen nachträglich dazu.
		"nachgezogen": {setup(1, false, true), setup(2, true, true)},
		// Die verweisende Tabelle wird neu gebaut und behält ihre Schlüssel.
		"umgebaut": {setup(1, true, false), setup(2, true, true)},
	}
	for name, stufen := range faelle {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			db := mussStarten(t, store, stufen[0])
			ctx := einMandant(context.Background())
			if db.geoPartitioned() || len(db.regions) > 0 {
				ctx = WithGeo(ctx, "eu")
			}
			h := &Halterin{}
			mussEinfuegen(t, db, ctx, h)
			k := &CustomerBillingAccountHistory{PrimaryContactPersonReferenceId: &h.ID, PrimaryContactPersonReferenceBackup: &h.ID}
			mussEinfuegen(t, db, ctx, k)
			mussOk(t, db.Close())

			mussOk(t, mussStarten(t, store, stufen[1]).Close())
			db = mussStarten(t, store, stufen[1])
			spalten := verweisSpalten(t, db, "customer_billing_account_history", "halterin")
			soll := []string{"primary_contact_person_reference_backup", "primary_contact_person_reference_id"}
			if !slices.Equal(spalten, soll) {
				t.Fatalf("Fremdschlüssel auf %v, erwartet %v", spalten, soll)
			}
			mussOk(t, Repo[Halterin](db).Delete(einMandant(context.Background()), h.ID))
			stand, err := Repo[CustomerBillingAccountHistory](db).Get(WithGeo(einMandant(context.Background()), "eu"), k.ID)
			mussOk(t, err)
			if stand.PrimaryContactPersonReferenceId != nil || stand.PrimaryContactPersonReferenceBackup != nil {
				t.Fatalf("Verweise nach dem Löschen: %+v", stand)
			}
		})
	}
}

// verweisSpalten nennt je vorhandenem Fremdschlüssel von table auf target seine Spalte.
func verweisSpalten(t *testing.T, db *DB, table, target string) []string {
	t.Helper()
	found, err := db.dial.foreignKeys(context.Background(), db.q())
	mussOk(t, err)
	var out []string
	for _, fk := range found {
		if fk.table == table && fk.target == target {
			out = append(out, fk.column)
		}
	}
	slices.Sort(out)
	return out
}
