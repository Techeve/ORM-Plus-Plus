package orm

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// Prüfungen der Deklaration: was die Engine nicht einlösen kann, lehnt sie ab.

// losesFields: das eingebettete Struct hat Felder, die nirgends gespeichert würden.
func losesFields(sf reflect.StructField) bool {
	return sf.Type != aggregateType && sf.Tag.Get("orm") != "-" &&
		hasExportedFields(sf.Type, map[reflect.Type]bool{})
}

func hasExportedFields(t reflect.Type, seen map[reflect.Type]bool) bool {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || seen[t] {
		return false
	}
	seen[t] = true
	for i := range t.NumField() {
		sf := t.Field(i)
		switch {
		case sf.Tag.Get("orm") == "-":
		case sf.Anonymous && isStructOrPointer(sf.Type):
			if hasExportedFields(sf.Type, seen) {
				return true
			}
		case sf.IsExported():
			return true
		}
	}
	return false
}

func isStructOrPointer(t reflect.Type) bool {
	return t.Kind() == reflect.Struct || t.Kind() == reflect.Pointer && t.Elem().Kind() == reflect.Struct
}

// embeddedHint sagt, wohin die Felder eines eingebetteten Structs gehören.
func embeddedHint(sf reflect.StructField) string {
	if path := secretField(sf.Type, map[reflect.Type]bool{}); path != "" {
		return fmt.Sprintf("Felder direkt ins Model schreiben: %s.%s ist encrypted oder lookup, das wirkt nur dort", sf.Name, path)
	}
	return `Felder direkt ins Model schreiben, als benanntes Feld mit orm:"json" führen oder mit orm:"-" ausschließen`
}

// checkJSONSecrets: ein json-Feld wird als Ganzes geschrieben, ein Geheimnis darin stünde im Klartext.
func (r *registry) checkJSONSecrets(m *model, sf reflect.StructField) {
	if path := secretField(sf.Type, map[reflect.Type]bool{}); path != "" {
		r.errf("%s.%s.%s ist encrypted oder lookup, ein json-Feld steht aber im Klartext in der Datenbank — "+
			`Geheimnis als eigenes Feld ins Model schreiben oder mit json:"-" ausschließen`, m.name, sf.Name, path)
	}
}

// secretField nennt das erste Feld unter t, das verschlüsselt werden soll, aber
// als JSON im Klartext gespeichert würde; "" wenn es keines gibt.
func secretField(t reflect.Type, seen map[reflect.Type]bool) string {
	if seen[t] {
		return ""
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return secretField(t.Elem(), seen)
	case reflect.Map:
		if path := secretField(t.Key(), seen); path != "" {
			return path
		}
		return secretField(t.Elem(), seen)
	case reflect.Struct:
		return secretStructField(t, seen)
	}
	return ""
}

func secretStructField(t reflect.Type, seen map[reflect.Type]bool) string {
	for i := range t.NumField() {
		sf := t.Field(i)
		// Nur was encoding/json schreibt, wird gespeichert.
		if !sf.IsExported() && !sf.Anonymous || sf.Tag.Get("json") == "-" {
			continue
		}
		if asksForSecrecy(sf.Tag.Get("orm")) {
			return sf.Name
		}
		if path := secretField(sf.Type, seen); path != "" {
			return sf.Name + "." + path
		}
	}
	return ""
}

func asksForSecrecy(tag string) bool {
	for _, part := range strings.Split(tag, ",") {
		key, _, _ := strings.Cut(part, "=")
		if key = strings.TrimSpace(key); key == "encrypted" || key == "lookup" {
			return true
		}
	}
	return false
}

// checkRules: Unique und Index brauchen Felder, deren Spalten vergleichbar sind.
func (r *registry) checkRules(m *model, rule string, sets [][]string) {
	for _, set := range sets {
		if len(set) == 0 {
			r.errf("%s: orm.%s ohne Felder", m.name, rule)
		}
		for _, name := range set {
			switch f := m.fieldByName(name); {
			case f == nil:
				r.errf("%s: orm.%s nennt unbekanntes Feld %q", m.name, rule, name)
			case f.encrypted && !f.lookup:
				r.errf("%s: orm.%s über %s: encrypted braucht dafür lookup (Ciphertext ist nicht vergleichbar)", m.name, rule, name)
			}
		}
	}
}

// checkColumns: kein Feld darf auf eine Spalte der Engine oder auf eine Suchspalte fallen.
func (r *registry) checkColumns(m *model) {
	engine := map[string]bool{
		"geo":          true,
		"geo_replicas": m.kind == kindCRUD && m.opts.geoMode == geoFlexible,
		"tenant_id":    m.tenanted(),
	}
	for _, f := range m.fields {
		if engine[f.column] {
			r.errf("%s.%s: die Spalte %q gehört der Engine — Feld umbenennen", m.name, f.name, f.column)
		}
		if f.lookup && m.fieldByColumn(f.lookupColumn()) != nil {
			r.errf("%s.%s: die Spalte %q ist schon die Suchspalte von %s — eines der Felder umbenennen",
				m.name, m.fieldByColumn(f.lookupColumn()).name, f.lookupColumn(), f.name)
		}
	}
}

// checkTableNames: Keine zwei Modelle teilen sich eine Tabelle, Neben- und
// Partitionstabellen eingeschlossen. PostgreSQL kürzt lange Namen, ohne dass das Anlegen scheiterte.
func (d *DB) checkTableNames() error {
	type owner struct{ model, table string }
	owned := map[string]owner{}
	for _, m := range d.reg.ordered {
		for _, name := range d.tableNames(m) {
			short := clipName(name, pgMaxName)
			other, taken := owned[short]
			if taken && other.table != name {
				return fmt.Errorf("orm: %s: Modellname zu lang — %s und %s hießen auf PostgreSQL beide %s",
					m.name, other.table, name, short)
			}
			if taken && other.model != m.name {
				return fmt.Errorf("orm: %s und %s beanspruchen beide die Tabelle %s", other.model, m.name, name)
			}
			owned[short] = owner{m.name, name}
		}
	}
	return nil
}

// tableNames sind alle Tabellen eines Models samt Partitionen.
func (d *DB) tableNames(m *model) []string {
	names := []string{m.table}
	if m.kind == kindEventSourced {
		names = append(names, esEventsTable(m), esSnapsTable(m), esArchiveTable(m))
	}
	if !d.geoEngine(m) {
		return names
	}
	for _, table := range slices.Clone(names) {
		names = append(names, geoPartName(table, geoDefaultRegion))
		for _, r := range d.regionPlacements() {
			names = append(names, geoPartName(table, r.name))
		}
	}
	return names
}
