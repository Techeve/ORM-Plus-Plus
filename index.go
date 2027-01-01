package orm

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// indexSpec beschreibt einen Index, den eine Tabelle tragen soll.
type indexSpec struct {
	name, table string
	cols        []string
	prefix      string // Spalte, deren Präfix-Schlüssel hinter cols folgt
	unique      bool
	contested   bool // eine andere Regel des Models hieß genauso
}

// columns sind alle Spalten, auf denen der Index liegt.
func (s indexSpec) columns() []string {
	if s.prefix == "" {
		return s.cols
	}
	return append(slices.Clip(s.cols), s.prefix)
}

// catalogCols sind sie, wie der Katalog sie nennt: "" für den Ausdruck.
func (s indexSpec) catalogCols() []string {
	if s.prefix == "" {
		return s.cols
	}
	return append(slices.Clip(s.cols), "")
}

func (s indexSpec) createSQL(dial dialect) string { return s.sqlOn(dial, "", quoteIdent(s.table)) }

// sqlOn: how steht vor dem Namen (CONCURRENTLY), on ist das fertige Ziel.
func (s indexSpec) sqlOn(dial dialect, how, on string) string {
	kind := "INDEX"
	if s.unique {
		kind = "UNIQUE INDEX"
	}
	keys := quoteAll(s.cols...)
	if s.prefix != "" {
		if keys != "" {
			keys += ", "
		}
		// ASC: steht der Ausdruck vorn, hashte YugabyteDB ihn sonst.
		keys += dial.prefixKey(s.prefix) + " ASC"
	}
	return fmt.Sprintf("CREATE %s %s%s ON %s (%s)", kind, how, quoteIdent(s.name), on, keys)
}

func createIndexSQL(dial dialect, specs []indexSpec) []string {
	stmts := make([]string, len(specs))
	for i, s := range specs {
		stmts[i] = s.createSQL(dial)
	}
	return stmts
}

// modelIndexes sind die Indizes, die die Tabelle eines Models tragen soll.
func modelIndexes(m *model, part bool) []indexSpec {
	unique := uniqueIndexes(m, part)
	lookup, single, refs := fieldIndexes(m)
	sets, prefixes := setIndexes(m), prefixIndexes(m)
	others := slices.Concat(unique, lookup, single, sets, prefixes)
	// Ein Verweis, mit dem schon ein Schlüssel beginnt, braucht keinen eigenen Index.
	refs = slices.DeleteFunc(refs, func(ref indexSpec) bool {
		return ref.cols[0] == m.pkColumn() || anyStartsWith(others, ref.cols[0])
	})
	all := slices.Concat(unique, lookup, single, refs, sets, prefixes)
	if m.tenanted() && !anyStartsWith(all, "tenant_id") {
		all = append(all, indexOn(m, []string{"tenant_id"}, "tenant_id", m.pkColumn()))
	}
	specs := asCatalogNames(all)
	for i, s := range specs {
		if m.indexClash[s.name] {
			specs[i] = s.ownName()
		}
	}
	return specs
}

// ownName weicht auf einen Namen aus, der nur zu dieser Tabelle gehört.
func (s indexSpec) ownName() indexSpec {
	s.name = hashedName(s.name+"@"+s.table, pgMaxName)
	return s
}

// besides weicht aus, wenn schon eine andere Tabelle einen Index dieses Namens
// trägt: Namen gelten im ganzen Schema, und der fremde Index bleibt stehen.
func (s indexSpec) besides(have map[string]indexState) indexSpec {
	if st, ok := have[s.name]; ok && !sameName(st.table, s.table) {
		return s.ownName()
	}
	return s
}

// sameName vergleicht Namen, wie PostgreSQL sie ablegt.
func sameName(a, b string) bool { return clipName(a, pgMaxName) == clipName(b, pgMaxName) }

// markIndexClashes: "user"."role_name" und "user_role"."name" ergeben denselben
// Indexnamen. Die erste Tabelle behält ihn, nach Namen und nicht nach der
// Reihenfolge der Registrierung, damit er zwischen zwei Ausgaben nicht wandert.
func (r *registry) markIndexClashes() {
	models := slices.SortedFunc(slices.Values(r.ordered), func(a, b *model) int { return strings.Compare(a.table, b.table) })
	owned := map[string]bool{}
	for _, m := range models {
		m.indexClash = nil
		clash := map[string]bool{}
		for _, s := range modelIndexes(m, false) {
			clash[s.name] = owned[s.name]
			owned[s.name] = true
		}
		m.indexClash = clash
	}
}

// uniqueIndexes: Eindeutigkeit gilt pro Tenant. Auf partitionierten Tabellen
// verlangt der Partitionsschlüssel zusätzlich geo; was die Engine
// darüber hinaus prüft, steht bei checkUniques.
func uniqueIndexes(m *model, part bool) []indexSpec {
	var sets [][]string
	for _, f := range m.fields {
		if f.unique {
			sets = append(sets, columnsOf(m, []string{f.name}))
		}
	}
	for _, set := range m.opts.uniques {
		sets = append(sets, columnsOf(m, set))
	}
	var out []indexSpec
	for _, cols := range sets {
		full := tenantFirst(m, cols...)
		if part {
			full = append(slices.Clip(full), "geo")
		}
		out = append(out, indexSpec{
			name: "ux_" + m.table + "_" + strings.Join(cols, "_"), table: m.table, cols: full, unique: true,
		})
	}
	return out
}

// fieldIndexes: die nicht eindeutigen Indizes aus den Feld-Tags.
func fieldIndexes(m *model) (lookup, single, refs []indexSpec) {
	for _, f := range m.fields {
		switch {
		case f.lookup:
			// Die Ciphertext-Spalte bleibt indexfrei, gesucht wird über die Blind-Index-Spalte.
			if !f.unique {
				lc := f.lookupColumn()
				lookup = append(lookup, indexOn(m, []string{lc}, tenantFirst(m, lc)...))
			}
		case f.refModel != "":
			// Ohne Tenant voran: die Datenbank sucht beim Löschen des Ziels nur nach dem Verweis.
			refs = append(refs, indexOn(m, []string{f.column}, f.column))
		case f.indexed && !f.unique:
			single = append(single, indexOn(m, []string{f.column}, tenantFirst(m, f.column)...))
		}
	}
	return lookup, single, refs
}

func setIndexes(m *model) []indexSpec {
	var out []indexSpec
	for _, set := range m.opts.indexes {
		cols := columnsOf(m, set)
		out = append(out, indexOn(m, cols, tenantFirst(m, cols...)...))
	}
	return out
}

// prefixIndexes: Tenant voran, dann der Präfix-Schlüssel der Spalte.
func prefixIndexes(m *model) []indexSpec {
	var out []indexSpec
	for _, f := range m.fields {
		if f.prefix {
			out = append(out, indexSpec{
				name: "px_" + m.table + "_" + f.column, table: m.table, cols: tenantFirst(m), prefix: f.column,
			})
		}
	}
	return out
}

// indexOn ist ein nicht eindeutiger Index über cols, benannt nach key.
func indexOn(m *model, key []string, cols ...string) indexSpec {
	return indexSpec{name: "ix_" + m.table + "_" + strings.Join(key, "_"), table: m.table, cols: cols}
}

func tenantFirst(m *model, cols ...string) []string {
	if !m.tenanted() {
		return cols
	}
	return append([]string{"tenant_id"}, cols...)
}

func anyStartsWith(specs []indexSpec, col string) bool {
	return slices.ContainsFunc(specs, func(s indexSpec) bool {
		return len(s.cols) > 0 && s.cols[0] == col
	})
}

// asCatalogNames wirft doppelte Regeln weg und kürzt Namen wie PostgreSQL.
// Heißen verschiedene Regeln gleich, behält die erste den Namen, die anderen
// bekommen einen Hash; fallen Namen erst beim Kürzen zusammen, ebenso.
func asCatalogNames(specs []indexSpec) []indexSpec {
	holder := map[string]int{} // deklarierter Name → Stelle in out
	seen, taken := map[string]bool{}, map[string]bool{}
	var out []indexSpec
	for _, s := range specs {
		declared, rule := s.name, s.name+"@"+s.rule()
		if seen[rule] {
			continue
		}
		seen[rule] = true
		if first, dup := holder[declared]; dup {
			out[first].contested, s.contested = true, true
			s.name = withHash(declared, rule, pgMaxName)
		} else {
			holder[declared] = len(out)
			if s.name = clipName(declared, pgMaxName); taken[s.name] {
				s.name = hashedName(declared, pgMaxName)
			}
		}
		taken[s.name] = true
		out = append(out, s)
	}
	return out
}

// rule sind die Schlüssel des Index ohne die Partitionsspalte: der Name bleibt
// damit beim Umbau auf Partitionen derselbe.
func (s indexSpec) rule() string {
	keys := slices.DeleteFunc(slices.Clone(s.cols), func(c string) bool { return c == "geo" })
	return strings.Join(keys, ",") + "|" + s.prefix
}

// constraintName kürzt nur Namen, die die Datenbank sonst selbst und damit doppeldeutig kürzte.
func constraintName(name string) string {
	if len(name) <= pgMaxName {
		return name
	}
	return hashedName(name, pgMaxName)
}

// hashedName kürzt auf n Bytes und bleibt über einen Hash des ganzen Namens eindeutig.
func hashedName(name string, n int) string { return withHash(name, name, n) }

// withHash hängt an name den Hash von key an und bleibt bei höchstens n Bytes.
func withHash(name, key string, n int) string {
	sum := sha256.Sum256([]byte(key))
	suffix := "_" + hex.EncodeToString(sum[:4])
	return clipName(name, n-len(suffix)) + suffix
}

// clipName kürzt auf höchstens n Bytes, ohne ein Zeichen zu teilen.
func clipName(name string, n int) string {
	if len(name) <= n {
		return name
	}
	for !utf8.RuneStart(name[n]) {
		n--
	}
	return name[:n]
}

// eventIndexes sind die Indizes auf Event-Log und Archiv eines ES-Models.
func eventIndexes(m *model) []indexSpec {
	onGeoSeq := func(prefix, table string, unique bool) indexSpec {
		return indexSpec{
			name:  clipName(prefix+table+"_geo_seq", pgMaxName),
			table: table, cols: []string{"geo", "seq"}, unique: unique,
		}
	}
	return []indexSpec{
		onGeoSeq("ux_", esEventsTable(m), true),
		onGeoSeq("ix_", esArchiveTable(m), false),
	}
}

// columnsOf bildet Feldnamen auf ihre Query-Spalten ab — bei lookup-Feldern
// die Index-Spalte (Model-Uniques/-Indizes vergleichen den Blind-Index).
func columnsOf(m *model, fieldNames []string) []string {
	cols := make([]string, len(fieldNames))
	for i, fn := range fieldNames {
		f := m.fieldByName(fn)
		if f.lookup {
			cols[i] = f.lookupColumn()
		} else {
			cols[i] = f.column
		}
	}
	return cols
}
