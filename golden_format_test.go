package orm

// Formate, die lange lesbar bleiben müssen. Jeder Test schreibt mit der
// Bibliothek gegen die Vorlage und liest außerdem die gespeicherte Datei: Was
// einmal in einer Datenbank oder Sicherung liegt, muss lesbar bleiben.

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

const goldenPlain = "geheim"

// storedGolden vergleicht got mit der Vorlage und liefert deren Inhalt.
func storedGolden(t *testing.T, name string, got []byte) []byte {
	t.Helper()
	checkGolden(t, "formats/"+name, got)
	return readGolden(t, "formats/"+name)
}

func hexLine(b []byte) []byte { return []byte(hex.EncodeToString(b) + "\n") }

func unhex(t *testing.T, line []byte) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.TrimSpace(string(line)))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// --- Ciphertext ---

// goldenGCM rechnet das Layout unabhängig von crypto.go nach:
// Version, Länge der Key-ID, Key-ID, Nonce, AES-256-GCM.
func goldenGCM(t *testing.T) cipher.AEAD {
	t.Helper()
	block, err := aes.NewCipher(goldenKey)
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	return gcm
}

// goldenAAD bindet an Tabelle, Spalte, Tenant und Zeile, jeweils mit Länge.
func goldenAAD(cell cellRef, column string) []byte {
	aad := []byte{0x02}
	for _, part := range []string{cell.table, column, cell.tenant, cell.pk} {
		aad = append(binary.BigEndian.AppendUint32(aad, uint32(len(part))), part...)
	}
	return aad
}

const goldenHeader = 2 + len("static") // Version, Länge, Key-ID

func TestGoldenCiphertext(t *testing.T) {
	cell := cellRef{table: "golden_secret", tenant: goldenTenant.String(), pk: goldenID(6).String()}
	nonce := bytes.Repeat([]byte{0x24}, 12)
	for _, c := range []struct {
		name    string
		version byte
		aad     []byte
	}{
		{"cipher_bound.hex", 0x02, goldenAAD(cell, "memo")},
		{"cipher_unbound.hex", 0x01, nil}, // Bestand älterer Stände
	} {
		t.Run(c.name, func(t *testing.T) {
			head := append([]byte{c.version, 6}, "static"...)
			built := goldenGCM(t).Seal(append(head, nonce...), nonce, []byte(goldenPlain), c.aad)
			stored := unhex(t, storedGolden(t, c.name, hexLine(built)))
			plain, err := decryptValue(StaticKey(goldenKey), stored, cell, "memo")
			if err != nil || string(plain) != goldenPlain {
				t.Fatalf("gespeicherter Wert: %q, %v", plain, err)
			}
		})
	}
}

// TestGoldenCiphertextWritten: Nonce und damit Inhalt sind zufällig, der
// Aufbau ist fest.
func TestGoldenCiphertextWritten(t *testing.T) {
	cell := cellRef{table: "golden_secret", tenant: goldenTenant.String(), pk: goldenID(6).String()}
	blob, err := encryptValue(StaticKey(goldenKey), []byte(goldenPlain), cell, "memo")
	if err != nil {
		t.Fatal(err)
	}
	if want := "\x02\x06static"; string(blob[:goldenHeader]) != want {
		t.Fatalf("Kopf %q statt %q", blob[:goldenHeader], want)
	}
	nonce, sealed := blob[goldenHeader:goldenHeader+12], blob[goldenHeader+12:]
	plain, err := goldenGCM(t).Open(nil, nonce, sealed, goldenAAD(cell, "memo"))
	if err != nil || string(plain) != goldenPlain {
		t.Fatalf("Aufbau weicht ab: %q, %v", plain, err)
	}
}

// --- Prüfwert einer Zeile ---

// goldenSealed liefert die Werte einer Verified-Zeile, wie Insert sie bindet.
func goldenSealed(t *testing.T, g *goldenRun) []any {
	t.Helper()
	r := &repo[GoldenLedger]{h: g.d, m: g.model(GoldenLedger{})}
	vals, err := r.prepareWrite(g.ctx, goldenLedger(), goldenTenant, "local")
	g.must(err)
	return vals
}

func goldenRowMAC(m *model, vals []any) []byte {
	var out strings.Builder
	for i := range m.macCols {
		fmt.Fprintf(&out, "%s = %s\n", m.macCols[i].name, goldenValue(vals[i]))
	}
	fmt.Fprintf(&out, "row_mac = %x\n", vals[len(vals)-1])
	return []byte(out.String())
}

func TestGoldenRowMAC(t *testing.T) {
	for _, dial := range goldenDialects {
		t.Run(dial.name, func(t *testing.T) {
			g := newGoldenRun(t, dial.dial, false)
			m := g.model(GoldenLedger{})
			vals := goldenSealed(t, g)
			stored := storedGolden(t, "row_mac_"+dial.name+".txt", goldenRowMAC(m, vals))
			_, mac, _ := strings.Cut(string(stored), "row_mac = ")
			raws := append(vals[:len(m.macCols):len(m.macCols)], unhex(t, []byte(mac)))
			cell := m.cell(goldenTenant, goldenID(4).String())
			if _, err := g.d.verifyRow(m, cell, raws); err != nil {
				t.Fatalf("gespeicherter Prüfwert: %v", err)
			}
		})
	}
}

// --- Suchindex ---

func TestGoldenLookupIndex(t *testing.T) {
	g := newGoldenRun(t, sqliteDialect{}, false)
	m := g.model(GoldenSecret{})
	g.d.lookup.key.Store(&goldenKey)
	cell := m.cell(goldenTenant, goldenID(6).String())
	keyed, err := g.d.lookupValue(cell, m.fieldByName("Token"), "  Ada@Example.Test ")
	g.must(err)
	out := fmt.Sprintf("keyed  = %x\nlegacy = %x\n", keyed, legacyIndex(goldenKey, normalizeLookup("  Ada@Example.Test ")))
	storedGolden(t, "lookup_index.txt", []byte(out))
}

// --- Prüfsumme der Modelle ---

// TestGoldenModelsChecksum: Ändert sich die Rechnung, meldet jede bestehende
// Anlage beim Start eine Abweichung ihres Schemas.
func TestGoldenModelsChecksum(t *testing.T) {
	g := newGoldenRun(t, sqliteDialect{}, false)
	storedGolden(t, "models_checksum.txt", []byte(g.d.reg.checksum()+"\n"))
}

// --- Snapshot ---

func goldenState() *GoldenOrder {
	return &GoldenOrder{Customer: goldenID(2), Total: 12, State: "placed", Secret: "nur intern"}
}

func TestGoldenSnapshot(t *testing.T) {
	g := newGoldenRun(t, sqliteDialect{}, false)
	m := g.model(GoldenOrder{})
	state, err := marshalSnapshot(m, goldenState())
	g.must(err)
	stored := bytes.TrimSuffix(storedGolden(t, "snapshot.json", append(state, '\n')), []byte("\n"))
	var restored GoldenOrder
	g.must(restoreSnapshot(m, &restored, stored))
	if want := goldenState(); !reflect.DeepEqual(&restored, want) {
		t.Fatalf("gelesen %+v, erwartet %+v", restored, *want)
	}
}

// --- Export ---

// goldenExportRows sind die Antworten der Datenbank auf die Abfragen des Exports.
func goldenExportRows(t *testing.T, g *goldenRun) {
	t.Helper()
	at := goldenWhen.Format(timeFormat)
	tenant, order, user := goldenTenant.String(), goldenID(0x21).String(), goldenID(2).String()
	memo := unhex(t, readGolden(t, "formats/cipher_bound.hex"))
	g.rec.on("FROM ormpp_tenants t", row(tenant, "Beispiel", "active", at))
	g.rec.on(`FROM "golden_user"`, row(user, "a@b.test", "Ada"))
	g.rec.on(`FROM "golden_project"`, row(goldenID(1).String(), "Plan", "draft", user, nil, `["a","b"]`, "Notiz",
		int64(1), 1.5, int64(1), []byte{1, 2, 3}, int64(3), at, at))
	cell := cellRef{table: "golden_secret", tenant: tenant, pk: goldenID(6).String()}
	nonce := bytes.Repeat([]byte{0x25}, 12)
	token := goldenGCM(t).Seal(append([]byte("\x02\x06static"), nonce...), nonce, []byte("abc"), goldenAAD(cell, "token"))
	g.rec.on(`FROM "golden_secret"`, row(goldenID(6).String(), token, memo))
	g.rec.on(`FROM "golden_place"`, row(goldenID(5).String(), "Hafen"))
	g.rec.on(`FROM "golden_order" WHERE`, row(user, int64(12), "placed", "nur intern", order, int64(2)))
	g.rec.on(`FROM "golden_order_snapshots"`, row(order, int64(1), at, []byte{0xff, 0x00}), // binärer Stand
		row(order, int64(2), at, []byte(`{"state":"placed"}`)))
	g.rec.on(`"golden_order_events"`,
		row(order, int64(1), "local", int64(7), goldenID(0x22).String(), at, int64(1),
			goldenPlacedJSON(t), tenant),
		row(order, int64(2), "local", int64(9), goldenID(0x23).String(), at, int64(2), `{"Carrier":"post"}`, tenant))
}

// goldenPlacedJSON ist die gespeicherte Form eines Ereignisses.
func goldenPlacedJSON(t *testing.T) string {
	t.Helper()
	data, err := json.Marshal(GoldenPlaced{Customer: goldenID(2), Total: 12})
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func goldenExport(t *testing.T) []byte {
	t.Helper()
	g := newGoldenRun(t, sqliteDialect{}, false)
	g.d.migrated = true
	goldenExportRows(t, g)
	var out bytes.Buffer
	g.must(g.d.tenants.Export(g.ctx, goldenTenant, &out))
	return goldenResigned(t, g, out.Bytes())
}

// goldenResigned setzt den Zeitpunkt des Exports fest und unterschreibt neu,
// nachdem die Unterschrift des Originals geprüft ist.
func goldenResigned(t *testing.T, g *goldenRun, export []byte) []byte {
	t.Helper()
	cut := bytes.LastIndexByte(bytes.TrimSuffix(export, []byte("\n")), '\n') + 1
	body, last := export[:cut], export[cut:]
	var end exportEnd
	g.must(json.Unmarshal(last, &end))
	digest := sha256.Sum256(body)
	g.must(g.d.checkSeal(end.exportSeal, goldenTenant, digest[:], false))
	body = goldenTime.ReplaceAllFunc(body, func(at []byte) []byte {
		if bytes.HasPrefix(at, []byte("2001-")) {
			return at
		}
		return []byte(goldenWhen.Format(timeFormat))
	})
	signer, err := g.d.exportSigner()
	g.must(err)
	digest = sha256.Sum256(body)
	last, err = json.Marshal(exportEnd{Type: "end", exportSeal: signer.seal(goldenTenant, digest[:])})
	g.must(err)
	return append(append(body, last...), '\n')
}

// goldenImported liest einen Auszug so weit, wie Import ihn vor dem Schreiben
// prüft, und schreibt auf, was dabei ankommt.
func goldenImported(t *testing.T, export []byte, opts ...ImportOption) []byte {
	t.Helper()
	g := newGoldenRun(t, sqliteDialect{}, false)
	g.d.lookup.key.Store(&goldenKey) // wie nach Migrate
	job, err := g.d.tenants.newImportJob(context.Background(), goldenTenant, opts)
	g.must(err)
	stream := job.stream(bytes.NewReader(export))
	var out strings.Builder
	g.must(stream.batches(func(p *pending) error {
		for _, r := range p.rows {
			fmt.Fprintf(&out, "row %s: %s\n", r.m.name, goldenValues(r.vals))
		}
		for _, e := range p.events {
			fmt.Fprintf(&out, "event %s %s/%d %s v%d %s %+v\n", e.m.name, e.aggID, e.aggSeq, e.event.Type,
				e.event.Version, e.occurred, e.event.Payload)
		}
		return nil
	}))
	g.must(g.d.checkSeal(stream.seal, stream.tenant, stream.digest.Sum(nil), job.cfg.allowUnsigned))
	return []byte(steady(out.String()))
}

func TestGoldenExport(t *testing.T) {
	stored := storedGolden(t, "export.jsonl", goldenExport(t))
	storedGolden(t, "export_read.txt", goldenImported(t, stored))
}

// TestGoldenExportWithoutHeader: Auszüge vor v1.2.0 tragen weder Schemastand
// noch Schlusszeile. Die Datei ist fest und wird nie neu geschrieben.
func TestGoldenExportWithoutHeader(t *testing.T) {
	old := readGolden(t, "formats/export_v1_1.jsonl")
	storedGolden(t, "export_v1_1_read.txt", goldenImported(t, old, AllowSchemaDrift(), AllowUnsigned()))
}
