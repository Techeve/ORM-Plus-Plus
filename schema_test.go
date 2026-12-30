package orm

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// Eine nachtraeglich ergaenzte Pflichtspalte MIT deklarierter Vorgabe bekam
// zwei DEFAULT-Klauseln: die fuer die Bestandszeilen und die deklarierte.
// PostgreSQL und YugabyteDB lehnen das ab ("multiple default values
// specified for column"), SQLite nimmt es klaglos — der Fehler fiel
// deshalb erst beim Ausrollen auf (2026-09-08, DNS-Editor Account.Scope:
// jeder Knoten startete in eine Schleife).
//
// Der deklarierte Wert ist ohnehin der richtige: Bestandszeilen sollen
// nicht den Nullwert des Typs tragen, sondern das, was das Modell sagt.
func TestAlterColumnHasSingleDefault(t *testing.T) {
	t.Parallel()
	f := &field{
		column:     "scope",
		goType:     reflect.TypeFor[string](),
		defaultVal: "project",
		hasDefault: true,
		enum:       []string{"project", "organisation"},
	}
	ddl := columnDDL(sqliteDialect{}, f, false)
	if n := strings.Count(ddl, "DEFAULT"); n != 1 {
		t.Fatalf("%d DEFAULT-Klauseln in %q, erwartet genau eine", n, ddl)
	}
	if !strings.Contains(ddl, "DEFAULT 'project'") {
		t.Fatalf("die deklarierte Vorgabe fehlt: %q", ddl)
	}
	if !strings.Contains(ddl, "NOT NULL") {
		t.Fatalf("NOT NULL fehlt: %q", ddl)
	}

	// Ohne eigene Vorgabe bleibt es beim Nullwert des Typs — sonst
	// scheiterte ALTER ADD COLUMN an den Bestandszeilen.
	ohne := &field{column: "note", goType: reflect.TypeFor[string]()}
	ddl = columnDDL(sqliteDialect{}, ohne, false)
	if !strings.Contains(ddl, "NOT NULL DEFAULT ''") {
		t.Fatalf("Nullwert-Vorgabe fehlt: %q", ddl)
	}
}

// Eine an ihre Region gebundene Partition darf auf YugabyteDB nicht im
// gemeinsamen Tablet einer Colocation-Datenbank landen.
func TestPlacementSchliesstColocationAus(t *testing.T) {
	t.Parallel()
	regions := []regionPlacement{{name: "eu", placement: "ts_eu"}, {name: "frei"}}
	for dialect, want := range map[string]string{
		"yugabyte": ` WITH (COLOCATION = false) TABLESPACE "ts_eu"`,
		"postgres": ` TABLESPACE "ts_eu"`,
	} {
		d := pgDialect{n: dialect}
		// Die Vorgabe davor legt die Indizes der Partition in dieselbe Region.
		const prefix = `SET LOCAL default_tablespace = 'ts_eu'; `
		stmts := d.partitionSQL("note", regions)
		if len(stmts) != 3 || !strings.HasPrefix(stmts[1], prefix+"CREATE TABLE ") ||
			!strings.HasSuffix(stmts[1], "('eu')"+want) ||
			strings.Contains(stmts[0]+stmts[2], "SET LOCAL") || strings.Contains(stmts[2], "TABLESPACE") {
			t.Errorf("%s: %q", dialect, stmts)
		}
		adopt := d.adoptRegionSQL("note", []string{"id"}, regions[0])
		if !strings.HasSuffix(adopt.prepare[0], want) {
			t.Errorf("%s: %q", dialect, adopt.prepare[0])
		}
		if attach := adopt.attach[0]; !strings.HasPrefix(attach, prefix+`ALTER TABLE "note" ATTACH PARTITION`) {
			t.Errorf("%s: %q", dialect, attach)
		}
		frei := d.adoptRegionSQL("note", []string{"id"}, regions[1])
		if strings.Contains(strings.Join(append(frei.prepare, frei.attach...), " "), "SET LOCAL") {
			t.Errorf("%s: %q", dialect, frei)
		}
	}
}

// Eine gleichzeitig startende Instanz war schneller: auch mit der Vorgabe
// davor gilt "existiert bereits" als erledigt.
func TestVorgabeVorDDLWirdUeberlesen(t *testing.T) {
	t.Parallel()
	stmt := pgDialect{n: "postgres"}.partitionSQL("note", []regionPlacement{{name: "eu", placement: "ts's;"}})[1]
	if !alreadyApplied(stmt, errors.New(`relation "note_geo_eu" already exists`)) {
		t.Errorf("alreadyApplied(%q) = false", stmt)
	}
	if g := createTableStmt.FindStringSubmatch(ddlBody(stmt)); g == nil || g[1] != "note_geo_eu" {
		t.Errorf("Tabelle in %q nicht erkannt: %v", stmt, g)
	}
}
