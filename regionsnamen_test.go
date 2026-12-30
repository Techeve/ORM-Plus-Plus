package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// Regionen und Tablespaces mit Anführungszeichen bleiben in der DDL ein
// einziger Bezeichner.
func TestBezeichnerMitAnfuehrungszeichen(t *testing.T) {
	t.Parallel()
	region := regionPlacement{name: `eu"x`, placement: `ts"y`}
	for _, dialect := range []string{"postgres", "yugabyte"} {
		d := pgDialect{n: dialect}
		adopt := d.adoptRegionSQL("note", []string{"id"}, region)
		stmts := append(d.partitionSQL("note", []regionPlacement{region}), adopt.prepare...)
		stmts = append(stmts, adopt.dropStale, adopt.move)
		for _, s := range append(stmts, adopt.attach...) {
			if strings.Contains(s, `eu\"x`) || strings.Contains(s, `ts\"y`) {
				t.Errorf("%s: %s", dialect, s)
			}
		}
		if !strings.Contains(stmts[1], `"note_geo_eu""x"`) || !strings.Contains(stmts[1], `TABLESPACE "ts""y"`) {
			t.Errorf("%s: %s", dialect, stmts[1])
		}
	}
}

// RemoveRegion fasst nur an, was im Register steht.
func TestRemoveRegionNurRegistrierte(t *testing.T) {
	t.Parallel()
	db, _ := geoTestDB(t, newTestStore(t), Region("eu-central"))
	for _, name := range []string{"asia", `x"; DROP TABLE note; --`, "default"} {
		if err := db.RemoveRegion(context.Background(), name); !errors.Is(err, ErrRegionNotActive) {
			t.Errorf("RemoveRegion(%q): %v", name, err)
		}
	}
}
