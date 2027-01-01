package orm

import (
	"path"
	"strconv"
	"strings"
	"testing"
)

func esMitEreignissen(prefix string, namen ...string) *esInfo {
	es := &esInfo{prefix: prefix, byName: map[string]*eventDecl{}}
	for _, name := range namen {
		decl := &eventDecl{name: name, version: 1}
		es.decls, es.byName[name] = append(es.decls, decl), decl
	}
	return es
}

// pruefeTypRueckweg: Aus dem vollen Typ kommen Name und Version wieder heraus.
func pruefeTypRueckweg(t *testing.T, es *esInfo, name string, version int) {
	t.Helper()
	full := es.fullType(name, version)
	got, v, ok := es.parseType(full)
	if !ok || got != name || v != version || !es.declares(full) {
		t.Fatalf("%q: %q v%d %v, erwartet %q v%d", full, got, v, ok, name, version)
	}
}

// pruefeFremdesPraefix: Unter einem früheren Präfix wird genau dieses erkannt.
func pruefeFremdesPraefix(t *testing.T, es *esInfo, frueher, name string, version int) {
	t.Helper()
	if frueher == "" || frueher == es.prefix {
		return
	}
	full := esMitEreignissen(frueher, name).fullType(name, version)
	if got := es.oldPrefix(full); got != frueher {
		t.Fatalf("%q: früheres Präfix %q, erwartet %q", full, got, frueher)
	}
}

// pruefeFremderTyp: Was parseType annimmt, besteht aus Präfix, Name und Version.
func pruefeFremderTyp(t *testing.T, es *esInfo, full string) {
	t.Helper()
	name, v, ok := es.parseType(full)
	if !ok {
		return
	}
	zahl, passt := strings.CutPrefix(full, es.prefix+"."+name+".v")
	if n, err := strconv.Atoi(zahl); !passt || err != nil || n != v || v < 1 {
		t.Fatalf("%q als %q v%d gelesen", full, name, v)
	}
}

func FuzzEreignisTypen(f *testing.F) {
	f.Add("app.dns", "zone.created", "alt.paket", uint16(0), "app.dns.zone.created.v1")
	f.Add("", "a", "p", uint16(1), ".a.v1")
	f.Add("p", "a.v1", "p.a", uint16(2), "p.a.v1.v3")
	f.Add("p", ".v", "q", uint16(9), "p.x.v0")
	f.Add("p.v1", "v2", "p", uint16(65535), "p.v1.x.v-1")
	f.Add("github.com.a.b", "Ümlaut 🙂", "x", uint16(3), "github.com.a.b.n.v+2")
	f.Add("p", "n", "p.n", uint16(0), "p.n.v99999999999999999999")
	f.Add("p", "n", "", uint16(0), "p.n.v01")
	f.Fuzz(func(t *testing.T, prefix, name, frueher string, version uint16, full string) {
		if name == "" { // lehnt Register ab
			return
		}
		es := esMitEreignissen(prefix, name)
		pruefeTypRueckweg(t, es, name, int(version)+1)
		pruefeFremdesPraefix(t, es, frueher, name, int(version)+1)
		pruefeFremderTyp(t, es, full)
	})
}

// woertlich maskiert die Sonderzeichen eines Glob-Musters.
func woertlich(name string) string {
	return strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`).Replace(name)
}

func passtAufMuster(t *testing.T, muster, name string) bool {
	t.Helper()
	ok, err := (&reactor{name: "k", pattern: muster}).matches(name)
	if err != nil {
		t.Fatalf("Muster %q, Name %q: %v", muster, name, err)
	}
	return ok
}

// pruefeGueltigesMuster: Ein beim Start angenommenes Muster scheitert auch später
// an keinem Ereignisnamen, sonst liefe der Merkposten still weiter.
func pruefeGueltigesMuster(t *testing.T, muster, name string) {
	t.Helper()
	r := &reactor{name: "k", pattern: muster}
	if _, beimStart := r.matches(""); beimStart != nil {
		return
	}
	passtAufMuster(t, muster, name)
}

func FuzzOnEventMuster(f *testing.F) {
	for _, muster := range []string{"*", "zone.*", "zone.created", "?", "[a-z]*", "[^z]*", "[", "[]", "a[", `\`, `a\`,
		"*[", "x*[", "a*b[", "[a-", "[-a]", `[\]`, "**?[a]", "", "a/b", "*/*"} {
		f.Add(muster, "zone.created")
		f.Add(muster, "a")
	}
	f.Add("*", `a*b?c[d]\e`)
	f.Fuzz(func(t *testing.T, muster, name string) {
		pruefeGueltigesMuster(t, muster, name)
		genau := woertlich(name)
		if !passtAufMuster(t, genau, name) || passtAufMuster(t, genau, name+"x") {
			t.Fatalf("wörtliches Muster %q trifft nicht genau %q", genau, name)
		}
		// path.Match liest ungültiges UTF-8 zeichenweise, und * endet an "/".
		if !utf8Gueltig(name) || strings.Contains(name, "/") {
			return
		}
		if !passtAufMuster(t, "*", name) || !passtAufMuster(t, genau+".*", name+".x") {
			t.Fatalf("%q: * oder Präfixmuster trifft nicht", name)
		}
		if _, err := path.Match(genau+".*", name); err != nil {
			t.Fatalf("%q: %v", genau, err)
		}
	})
}
