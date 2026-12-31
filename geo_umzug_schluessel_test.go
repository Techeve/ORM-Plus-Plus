package orm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

// Ein Umzug, der an einem belegten Schlüssel scheitern würde, beginnt gar nicht.

func TestUmzugPrueftBelegteSchluesselVorDerErstenAenderung(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, _ := regionTestDB(t, newTestStore(t), umbauRegionen...)
	if !partitioniert(db) {
		t.Skip("ohne Partitionen ist der Schlüssel über alle Regionen eindeutig")
	}
	zieht, fremd := neuerTenant(t, db, "Zieht"), neuerTenant(t, db, "Fremd")
	alt := inRegion(zieht, "eu-central")
	tk := ticketMitNotiz(t, db, alt)
	firma := &GeoFirma{Name: "Eigene"}
	mussOk(t, Repo[GeoFirma](db).Insert(alt, firma))
	mussOk(t, Repo[GeoFirma](db).Insert(inRegion(fremd, "na"), &GeoFirma{ID: firma.ID, Name: "Fremde"}))

	err := db.MoveTenant(bg, zieht, "na")
	if !errors.Is(err, ErrUniqueConflict) || !strings.Contains(err.Error(), "GeoFirma "+firma.ID.String()) {
		t.Fatalf("MoveTenant: %v, erwartet Model und ID", err)
	}
	if geos := regionenVon(t, db, tk.ID()); !slices.Equal(geos, []string{"eu-central"}) {
		t.Errorf("trotz Abbruch verlegt: %v", geos)
	}
}
