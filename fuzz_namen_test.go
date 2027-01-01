package orm

import (
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

// pruefeGekuerzt: höchstens n Byte, kein Zeichen geteilt.
func pruefeGekuerzt(t *testing.T, was, name string, n int) {
	t.Helper()
	if len(name) > n || !utf8.ValidString(name) {
		t.Fatalf("%s: %q (%d Byte, erlaubt %d)", was, name, len(name), n)
	}
}

func pruefeClip(t *testing.T, name string, n int) {
	t.Helper()
	got := clipName(name, n)
	pruefeGekuerzt(t, "clipName", got, n)
	if !strings.HasPrefix(name, got) || len(name) <= n && got != name || len(name) > n && len(got) <= n-utf8.UTFMax {
		t.Fatalf("clipName(%q, %d) = %q", name, n, got)
	}
}

// pruefeEindeutig: Verschiedene Namen bleiben verschieden und in der Grenze.
func pruefeEindeutig(t *testing.T, was string, kuerze func(string) string, a, b string) {
	t.Helper()
	ka, kb := kuerze(a), kuerze(b)
	pruefeGekuerzt(t, was, ka, pgMaxName)
	pruefeGekuerzt(t, was, kb, pgMaxName)
	if ka != kuerze(a) || a != b && ka == kb {
		t.Fatalf("%s: %q und %q ergeben %q und %q", was, a, b, ka, kb)
	}
}

func pruefeNebentabellen(t *testing.T, a, b string) {
	t.Helper()
	for _, mark := range []string{asideNew, asideOld, asideGeo, asideGlobal} {
		aside := func(name string) string { return asideName(name, mark) }
		pruefeEindeutig(t, "asideName"+mark, aside, a, b)
		if !strings.HasSuffix(aside(a), mark) {
			t.Fatalf("asideName(%q, %q) = %q", a, mark, aside(a))
		}
	}
}

// pruefeIndexNamen: Aus beliebigen Tabellen- und Spaltennamen entstehen je Regel
// ein Name, alle verschieden und bei jedem Lauf dieselben.
func pruefeIndexNamen(t *testing.T, table, a, b string) {
	t.Helper()
	spec := func(key string, cols ...string) indexSpec {
		return indexSpec{name: "ix_" + table + "_" + key, table: table, cols: cols}
	}
	specs := []indexSpec{spec(a, "t", a), spec(b, "t", b), spec(a, a), spec(a+"x", a+"x"), spec(a, "t", a)}
	regeln := map[string]bool{}
	for _, s := range specs {
		regeln[s.name+"@"+s.rule()] = true
	}
	got := asCatalogNames(specs)
	var namen []string
	for _, s := range got {
		pruefeGekuerzt(t, "asCatalogNames", s.name, pgMaxName)
		namen = append(namen, s.name)
	}
	slices.Sort(namen)
	if len(got) != len(regeln) || len(slices.Compact(namen)) != len(got) {
		t.Fatalf("%d Regeln, Namen %q", len(regeln), namen)
	}
	for i, s := range asCatalogNames(specs) {
		if s.name != got[i].name {
			t.Fatalf("Name wechselt: %q und %q", got[i].name, s.name)
		}
	}
}

// pruefeTeilIndex: Ein vergebener Name wird nicht noch einmal verwendet.
func pruefeTeilIndex(t *testing.T, partition, column string) {
	t.Helper()
	s := indexSpec{name: "ix_" + column, cols: []string{"tenant_id", column}}
	vergeben := map[string]indexState{}
	for range 3 {
		name := partIndexName(partition, s, vergeben)
		pruefeGekuerzt(t, "partIndexName", name, pgMaxName)
		if _, doppelt := vergeben[name]; doppelt {
			t.Fatalf("partIndexName(%q, %q) wiederholt %q", partition, column, name)
		}
		vergeben[name] = indexState{}
	}
}

func FuzzNamensKuerzung(f *testing.F) {
	lang := strings.Repeat("a", 62)
	f.Add("zone", "name", "record", uint8(3))
	f.Add(lang+"bc", lang+"bd", lang, uint8(63))
	f.Add(lang, lang+"a", lang+"aa", uint8(62))
	f.Add(strings.Repeat("ä", 40), strings.Repeat("ä", 39)+"ö", strings.Repeat("€", 30), uint8(31))
	f.Add(strings.Repeat("🙂", 16), strings.Repeat("🙂", 16)+"x", "x", uint8(54))
	f.Add(strings.Repeat("x", 54), strings.Repeat("x", 55), strings.Repeat("y", 200), uint8(0))
	f.Add("ux_"+lang[:50]+"_name", "ux_"+lang[:50]+"_kind", "", uint8(9))
	f.Fuzz(func(t *testing.T, a, b, c string, n uint8) {
		// Namen stammen aus Go-Bezeichnern und sind damit gültiges UTF-8.
		if !utf8.ValidString(a) || !utf8.ValidString(b) || !utf8.ValidString(c) {
			return
		}
		pruefeClip(t, a, int(n))
		pruefeEindeutig(t, "hashedName", func(s string) string { return hashedName(s, pgMaxName) }, a, b)
		pruefeEindeutig(t, "constraintName", constraintName, a, b)
		pruefeNebentabellen(t, a, b)
		pruefeIndexNamen(t, c, a, b)
		pruefeTeilIndex(t, a, b)
		if len(a) <= pgMaxName && constraintName(a) != a {
			t.Fatalf("constraintName kürzt %q ohne Grund", a)
		}
	})
}
