package orm

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// Namen, die Datenbank und Engine selbst vergeben, und Namen, die auf dasselbe
// zeigen. Migrate lehnt sie vor jeder DDL ab, auf allen Backends gleich.

// reservedPrefixes: Tabellen der Engine, von PostgreSQL und von SQLite.
var reservedPrefixes = []string{"ormpp_", "pg_", "sqlite_"}

// rebuildMarks sind die Endungen der Zwischenstände eines Umbaus; healSwaps räumt sie auf.
var rebuildMarks = []string{asideNew, asideOld, asideGeo, asideGlobal}

// reservedColumns sind die Systemspalten von PostgreSQL und YugabyteDB.
var reservedColumns = []string{"tableoid", "xmin", "cmin", "xmax", "cmax", "ctid", "ybctid"}

// checkNames prüft nur die registrierten Modelle: Vom Alt-Struct eines
// ReplaceModel muss ein vergebener Name wegführen.
func (r *registry) checkNames() {
	for _, m := range r.ordered {
		r.checkReserved(m)
		r.checkSameColumns(m)
		r.checkStoredJSON(m)
	}
}

func (r *registry) checkReserved(m *model) {
	for _, prefix := range reservedPrefixes {
		if strings.HasPrefix(m.table, prefix) {
			r.errf("%s: die Tabelle %q beginnt mit %q, so heißen Tabellen der Datenbank und der Engine — Model umbenennen",
				m.name, m.table, prefix)
		}
	}
	if mark := rebuildMark(m.table); mark != "" {
		r.errf("%s: die Tabelle %q endet auf %q, so heißen Zwischenstände eines Umbaus — Model umbenennen",
			m.name, m.table, mark)
	}
	for _, f := range m.fields {
		if slices.Contains(reservedColumns, f.column) {
			r.errf("%s.%s: die Spalte %q ist eine Systemspalte von PostgreSQL oder YugabyteDB — Feld umbenennen",
				m.name, f.name, f.column)
		}
	}
}

func rebuildMark(table string) string {
	for _, mark := range rebuildMarks {
		if strings.HasSuffix(table, mark) {
			return mark
		}
	}
	return ""
}

// checkOldTable: healSwaps hielte eine Alt-Tabelle mit solcher Endung für den Rest eines Umbaus.
func checkOldTable(rs *replaceStep) error {
	table := oldTableName(rs.oldType.Name())
	mark := rebuildMark(table)
	if mark == "" {
		return nil
	}
	return fmt.Errorf("orm: ReplaceModel: die Tabelle %q von %s endet auf %q, so heißen Zwischenstände eines Umbaus — "+
		"vorher ALTER TABLE %q RENAME TO … ausführen und das Alt-Struct passend benennen",
		table, rs.oldType.Name(), mark, table)
}

// checkSameColumns: Jede Spalte gehört zu einem Feld. PostgreSQL kürzt lange Namen.
func (r *registry) checkSameColumns(m *model) {
	owners := map[string]string{}
	claim := func(column, owner string) {
		short := clipName(column, pgMaxName)
		if other, taken := owners[short]; taken {
			r.errf("%s: %s und %s stehen beide in der Spalte %q — eines der Felder umbenennen",
				m.name, other, owner, short)
			return
		}
		owners[short] = owner
	}
	for _, f := range m.fields {
		claim(f.column, f.name)
	}
	for _, f := range m.fields {
		if f.lookup {
			claim(f.lookupColumn(), "die Suchspalte von "+f.name)
		}
	}
}

// checkStoredJSON: Was in JSON-Spalten und Ereignissen steht, schreibt allein encoding/json.
func (r *registry) checkStoredJSON(m *model) {
	for _, f := range m.fields {
		if !f.json {
			continue
		}
		if err := lostInJSON(f.goType, f.name, map[reflect.Type]bool{}); err != nil {
			r.errf("%s: %w", m.name, err)
		}
	}
	if m.es == nil {
		return
	}
	for _, e := range m.es.decls {
		if err := lostInJSON(e.goType, e.goType.Name(), map[reflect.Type]bool{}); err != nil {
			r.errf("%s: Event %q: %w", m.name, e.name, err)
		}
	}
}

// checkTableNames: Jede Tabelle gehört einem Model, und kein Index oder
// Primärschlüssel heißt wie sie. Alle teilen sich einen Namensraum.
func (d *DB) checkTableNames() error {
	tables, err := d.tableOwners()
	if err != nil {
		return err
	}
	for _, m := range d.reg.ordered {
		for _, rel := range d.relationNames(m) {
			// Den eigenen Schlüssel nennt die Datenbank bei Gleichstand selbst anders.
			if t, taken := tables[rel.name]; taken && t.table != rel.table {
				return fmt.Errorf("orm: %s: die Tabelle %s heißt wie %s von Model %s — eines der Modelle umbenennen",
					t.model, t.table, rel.what, m.name)
			}
		}
	}
	return nil
}

type tableOwner struct{ model, table string }

// tableOwners ordnet jeder Tabelle, wie PostgreSQL sie nennt, ihr Model zu.
// PostgreSQL kürzt lange Namen, ohne dass das Anlegen scheiterte.
func (d *DB) tableOwners() (map[string]tableOwner, error) {
	owned := map[string]tableOwner{}
	for _, m := range d.reg.ordered {
		for _, name := range d.tableNames(m) {
			short := clipName(name, pgMaxName)
			other, taken := owned[short]
			if taken && other.table != name {
				return nil, fmt.Errorf("orm: %s: Modellname zu lang — %s und %s hießen auf PostgreSQL beide %s",
					m.name, other.table, name, short)
			}
			if taken && other.model != m.name {
				return nil, fmt.Errorf("orm: %s und %s beanspruchen beide die Tabelle %s — eines der Modelle umbenennen",
					other.model, m.name, name)
			}
			owned[short] = tableOwner{m.name, name}
		}
	}
	return owned, nil
}

// tableNames sind alle Tabellen eines Models samt Partitionen.
func (d *DB) tableNames(m *model) []string {
	names := []string{m.table}
	if m.kind == kindEventSourced {
		names = append(names, esEventsTable(m), esSnapsTable(m), esArchiveTable(m))
	}
	var parted []string
	switch {
	case d.geoEngine(m):
		parted = slices.Clone(names)
	case m.kind == kindEventSourced:
		// Den Event-Log partitionieren PostgreSQL und YugabyteDB immer.
		parted = []string{esEventsTable(m)}
	}
	for _, table := range parted {
		names = append(names, geoPartName(table, geoDefaultRegion))
		for _, r := range d.regionPlacements() {
			names = append(names, geoPartName(table, r.name))
		}
	}
	return names
}

type relation struct{ name, table, what string }

// relationNames sind die Indizes und Primärschlüssel zu den Tabellen eines Models.
func (d *DB) relationNames(m *model) []relation {
	var out []relation
	for _, table := range d.tableNames(m) {
		out = append(out, relation{pkeyName(table), table, "der Primärschlüssel der Tabelle " + table})
	}
	indexes := modelIndexes(m, false)
	if m.kind == kindEventSourced {
		indexes = append(indexes, eventIndexes(m)...)
	}
	for _, ix := range indexes {
		out = append(out, relation{ix.name, ix.table, "ein Index der Tabelle " + ix.table})
	}
	return out
}
