package orm

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"modernc.org/sqlite"
)

// importZiel ist der Tenant, in den der Fuzz-Test einspielt.
type importZiel struct {
	db     *DB
	tenant ID
	basis  []byte // gültiger Auszug ohne Unterschrift
	stand  []byte // Datenzeilen, die der Tenant gerade hält
}

// auszug ist Export mit testing.TB, ohne die Unterschrift.
func (z *importZiel) auszug(t testing.TB) []byte {
	t.Helper()
	var out bytes.Buffer
	if err := z.db.Tenants().Export(context.Background(), z.tenant, &out); err != nil {
		t.Fatalf("Export: %v", err)
	}
	return ohneUnterschrift(out.Bytes())
}

// datenZeilen sind die Sätze ohne Kopf- und Schlusszeile.
func datenZeilen(strom []byte) []byte {
	zeilen := bytes.SplitAfter(strom, []byte("\n"))
	return bytes.Join(zeilen[1:max(len(zeilen)-2, 1)], nil)
}

func (z *importZiel) spieleEin(strom []byte) error {
	bg := context.Background()
	if err := z.db.Tenants().Archive(bg, z.tenant); err != nil {
		return err
	}
	return z.db.Tenants().Import(bg, z.tenant, bytes.NewReader(strom), AllowUnsigned())
}

func neuesImportZiel(f *testing.F) *importZiel {
	f.Helper()
	db, tenant, ctx := sonderDB(f)
	titel, zeit := "Ä\"\\", time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
	rows := []*Sonderblatt{
		{Text: "a\n€🙂", OptText: &titel, Int64: -1 << 63, Float64: 1e300, Bytes: []byte{0, 255}, Zeit: zeit,
			Frei: map[string]any{"a": []any{1.5, nil}}, Geheim: "g", Suche: "Such"},
		{Kurz: "k", OptZeit: &zeit, Liste: []string{}, Form: Sonderform{Max: 1<<64 - 1}},
	}
	if err := Repo[Sonderblatt](db).InsertMany(ctx, rows); err != nil {
		f.Fatalf("InsertMany: %v", err)
	}
	akte := New[Sonderakte](db)
	if _, err := akte.Append(ctx, Vermerkt{Inhalt: "eins", Am: zeit}, Vermerkt{Extra: []string{"zwei"}}); err != nil {
		f.Fatalf("Append: %v", err)
	}
	z := &importZiel{db: db, tenant: tenant}
	z.basis = z.auszug(f)
	z.stand = datenZeilen(z.basis)
	return z
}

// startfaelle sind der gültige Auszug und typische Beschädigungen davon.
func (z *importZiel) startfaelle() [][]byte {
	zeilen := bytes.SplitAfter(z.basis, []byte("\n"))
	kopf, ende := zeilen[0], zeilen[len(zeilen)-2]
	mit := func(saetze ...[]byte) []byte { return bytes.Join(append(append([][]byte{kopf}, saetze...), ende), nil) }
	daten := zeilen[1 : len(zeilen)-2]
	ersetzt := func(alt, neu string) []byte { return bytes.Replace(z.basis, []byte(alt), []byte(neu), 1) }
	return [][]byte{
		z.basis, mit(), mit(daten[0]), mit(daten[0], daten[0]), mit(daten[len(daten)-1]), kopf,
		z.basis[:len(z.basis)/2], ende, []byte("x"), []byte("{}\n"), nil,
		ersetzt(`"Int64":-9223372036854775808`, `"Int64":9223372036854775808`),
		ersetzt(`"Text":"a`, `"Text":"\u0000`), ersetzt(`9999-12-31`, `10000-01-01`),
		ersetzt(`"aggregateseq":2`, `"aggregateseq":7`), ersetzt(`"Frei":{`, `"Frei":{"n":1e999,`),
		ersetzt(`"type":"row"`, `"type":"snapshot"`), ersetzt(`"ID":[`, `"ID":[1,`),
		ersetzt(`.akte.vermerkt.v1`, `.akte.vermerkt.v2`), ersetzt(`"Suche":"Such"`, `"Suche":null`),
	}
}

// pruefe: Ein angenommener Strom lässt sich wieder ausgeben und einspielen, ein
// abgelehnter ändert nichts oder lässt den Tenant erkennbar unvollständig.
func (z *importZiel) pruefe(t *testing.T, strom []byte) {
	t.Helper()
	if err := z.spieleEin(strom); err != nil {
		z.pruefeAblehnung(t, err)
		return
	}
	erster := z.auszug(t)
	if err := z.spieleEin(erster); err != nil {
		t.Fatalf("eigener Auszug abgelehnt: %v", err)
	}
	z.stand = datenZeilen(z.auszug(t))
	if !bytes.Equal(z.stand, datenZeilen(erster)) {
		t.Fatalf("Hin- und Rückweg:\n%s\n%s", datenZeilen(erster), z.stand)
	}
}

func (z *importZiel) pruefeAblehnung(t *testing.T, err error) {
	t.Helper()
	// Was erst die Datenbank ablehnt, hat die Prüfung vorher durchgelassen.
	var roh *sqlite.Error
	if errors.As(err, &roh) {
		t.Fatalf("Fehler der Datenbank statt der Prüfung: %v", err)
	}
	info, getErr := z.db.Tenants().Get(context.Background(), z.tenant)
	if getErr != nil {
		t.Fatalf("Get: %v", getErr)
	}
	if info.Status == "importing" {
		if err := z.spieleEin(z.basis); err != nil {
			t.Fatalf("neuer Import nach Abbruch: %v", err)
		}
		z.stand = datenZeilen(z.auszug(t))
		return
	}
	if got := datenZeilen(z.auszug(t)); !bytes.Equal(got, z.stand) {
		t.Fatalf("abgelehnt (%v), aber verändert:\n%s\n%s", err, z.stand, got)
	}
}

func FuzzImport(f *testing.F) {
	z := neuesImportZiel(f)
	for _, strom := range z.startfaelle() {
		f.Add(strom)
	}
	f.Fuzz(func(t *testing.T, strom []byte) { z.pruefe(t, strom) })
}
