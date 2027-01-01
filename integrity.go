package orm

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"reflect"
	"slices"
	"sync"
)

// Verifizierungshash: bei Verified-Modellen trägt jede Zeile in row_mac einen
// HMAC, den nur ORM++ mit dem Schlüssel berechnen kann.
//
// Aufbau: Version | Schlüsselquelle | len(keyID) | keyID | uint16 Anzahl |
// je Spalte Kennung + Prüfwert | HMAC-SHA-256 über alles davor und die Stelle
// (Tabelle, Tenant, Primärschlüssel). Die Prüfwerte je Spalte erlauben, dass
// Spalten dazukommen und entfallen, ohne neu zu versiegeln.
const (
	rowMACColumn = "row_mac"
	rowMACFormat = 0x01

	macTagLen    = 8
	macCheckLen  = 16
	macEntryLen  = macTagLen + macCheckLen
	macMinKeyLen = 32

	// HKDF-Kennungen der beiden aus dem Hauptschlüssel abgeleiteten Schlüssel.
	rowKeyInfo   = "ormpp-row-mac-v1"
	fieldKeyInfo = "ormpp-row-field-v1"
)

// Schlüsselquelle: woher der Hauptschlüssel eines Hashes stammt.
const (
	keyFromEncryption byte = iota
	keyFromIntegrity
)

// macCol ist eine vom Hash erfasste Spalte.
type macCol struct {
	name string
	tag  [macTagLen]byte
	kind decKind
	def  []byte // Normalform dessen, was ALTER ADD COLUMN in Bestandszeilen einträgt
	// zero gilt neben def, wenn das Feld beim Ergänzen noch ein Pflichtfeld gewesen sein kann.
	zero []byte
	// textOnly: ORM++ schreibt hier nur Text.
	textOnly bool
	form     formRule // was am Wert über den Hash hinaus gilt
}

func newMACCol(name string, kind decKind) macCol {
	sum := sha256.Sum256([]byte(name))
	c := macCol{name: name, kind: kind}
	copy(c.tag[:], sum[:])
	return c
}

// compileMACCols legt die erfassten Spalten fest: alle Felder, dann die
// Suchindex-Spalten — dieselbe Reihenfolge wie in selectList und insert.
func compileMACCols(fields []*field) []macCol {
	cols := make([]macCol, 0, len(fields))
	for _, f := range fields {
		c := newMACCol(f.column, macKind(f))
		c.def = addedForm(f, c.kind)
		if f.nullable && !f.hasDefault {
			c.zero = zeroForm(c.kind)
		}
		c.textOnly = f.dk == dString || f.dk == dID || f.dk == dTime
		c.form = fieldRule(f)
		cols = append(cols, c)
	}
	for _, f := range fields {
		if f.lookup {
			c := newMACCol(f.lookupColumn(), dBytes)
			c.def = []byte{formEmpty}
			c.form = lookupRule
			cols = append(cols, c)
		}
	}
	return cols
}

// macKind: Ciphertext zählt wie sein Klartext-Typ, sonst änderte das
// nachträgliche Verschlüsseln leerer Werte die Normalform.
func macKind(f *field) decKind {
	switch {
	case !f.encrypted:
		return f.dk
	case f.goType.Kind() == reflect.String || f.goType.Kind() == reflect.Pointer && f.goType.Elem().Kind() == reflect.String:
		return dString
	}
	return dBytes
}

// addedForm folgt columnDDL: default, sonst NULL oder der Leerwert.
func addedForm(f *field, kind decKind) []byte {
	switch {
	case f.hasDefault:
		return defaultForm(f)
	case f.nullable:
		return []byte{formEmpty}
	}
	return zeroForm(kind)
}

func defaultForm(f *field) []byte {
	form, err := appendForm(nil, f.dk, defaultStored(f))
	if err != nil {
		return nil
	}
	return form
}

func (m *model) macIndex(column string) int {
	return slices.IndexFunc(m.macCols, func(c macCol) bool { return c.name == column })
}

// --- Schlüssel ---

type macKeys struct {
	row    []byte
	fields sync.Pool // *fieldMAC: hmac.New je Zeile wäre teuer
}

// integrityProvider: ohne eigenen Schlüssel wird aus Encryption abgeleitet.
func (d *DB) integrityProvider() (KeyProvider, byte) {
	if d.opts.integrity != nil {
		return d.opts.integrity, keyFromIntegrity
	}
	return d.opts.keys, keyFromEncryption
}

func (d *DB) deriveMACKeys(master []byte) (*macKeys, error) {
	if len(master) < macMinKeyLen {
		return nil, fmt.Errorf("orm: Schlüssel für den Verifizierungshash hat %d Bytes, braucht %d", len(master), macMinKeyLen)
	}
	if k, ok := d.macKeys.Load(string(master)); ok {
		return k.(*macKeys), nil
	}
	field := deriveKey(master, fieldKeyInfo)
	keepsNaN := d.dial.name() != "sqlite" // SQLite speichert NaN als NULL
	k := &macKeys{row: deriveKey(master, rowKeyInfo)}
	k.fields.New = func() any { return newFieldMAC(field, keepsNaN) }
	d.macKeys.Store(string(master), k)
	return k, nil
}

func (d *DB) currentMACKey() (string, *macKeys, error) {
	p, _ := d.integrityProvider()
	if p == nil {
		return "", nil, fmt.Errorf("orm: Verified braucht orm.Integrity oder orm.Encryption")
	}
	id, master, err := p.CurrentKey()
	if err != nil {
		return "", nil, err
	}
	if len(id) == 0 || len(id) > 255 {
		return "", nil, fmt.Errorf("orm: Key-ID %q muss 1–255 Bytes lang sein", id)
	}
	keys, err := d.deriveMACKeys(master)
	return id, keys, err
}

func (d *DB) macKey(id string) (*macKeys, error) {
	p, _ := d.integrityProvider()
	if p == nil {
		return nil, fmt.Errorf("orm: Verified braucht orm.Integrity oder orm.Encryption")
	}
	master, err := p.Key(id)
	if err != nil {
		return nil, err
	}
	return d.deriveMACKeys(master)
}

// --- Format ---

type macEntry struct {
	tag   [macTagLen]byte
	check [macCheckLen]byte
}

type rowMAC struct {
	source  byte
	keyID   string
	entries []macEntry
	signed  []byte // alles vor dem HMAC
	sum     []byte
}

// encodeRowMAC baut den Teil, über den der HMAC der Zeile läuft.
func encodeRowMAC(source byte, keyID string, entries []macEntry) []byte {
	out := make([]byte, 0, 5+len(keyID)+len(entries)*macEntryLen+sha256.Size)
	out = append(out, rowMACFormat, source, byte(len(keyID)))
	out = append(out, keyID...)
	out = binary.BigEndian.AppendUint16(out, uint16(len(entries)))
	for _, e := range entries {
		out = append(append(out, e.tag[:]...), e.check[:]...)
	}
	return out
}

// parseRowMAC zerlegt row_mac. Der Inhalt ist nicht vertrauenswürdig: jede
// Länge wird geprüft.
func parseRowMAC(blob []byte) (rowMAC, bool) {
	if len(blob) < 3 || blob[0] != rowMACFormat || blob[1] > keyFromIntegrity || blob[2] == 0 {
		return rowMAC{}, false
	}
	idEnd := 3 + int(blob[2])
	if len(blob) < idEnd+2+sha256.Size {
		return rowMAC{}, false
	}
	count := int(binary.BigEndian.Uint16(blob[idEnd:]))
	signed, sum := blob[:len(blob)-sha256.Size], blob[len(blob)-sha256.Size:]
	body := signed[idEnd+2:]
	if len(body) != count*macEntryLen {
		return rowMAC{}, false
	}
	mac := rowMAC{source: blob[1], keyID: string(blob[3:idEnd]), signed: signed, sum: sum,
		entries: make([]macEntry, count)}
	for i := range mac.entries {
		entry := body[i*macEntryLen:]
		copy(mac.entries[i].tag[:], entry[:macTagLen])
		copy(mac.entries[i].check[:], entry[macTagLen:macEntryLen])
	}
	return mac, true
}

func appendLP(out []byte, s string) []byte {
	return append(binary.BigEndian.AppendUint32(out, uint32(len(s))), s...)
}

// rowSum bindet den Hash an seine Stelle.
func rowSum(key, signed []byte, cell cellRef) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(signed)
	mac.Write(appendLP(appendLP(appendLP(nil, cell.table), cell.tenant), cell.pk))
	return mac.Sum(nil)
}

// fieldMAC berechnet die Prüfwerte der Spalten einer Zeile.
type fieldMAC struct {
	mac      hash.Hash
	buf, out []byte
	keepsNaN bool // die Datenbank unterscheidet NaN von NULL
}

func newFieldMAC(key []byte, keepsNaN bool) *fieldMAC {
	return &fieldMAC{mac: hmac.New(sha256.New, key), keepsNaN: keepsNaN}
}

// sum liefert Prüfwert und Normalform; die Normalform gilt bis zum nächsten
// Aufruf.
func (f *fieldMAC) sum(col *macCol, raw any) (check [macCheckLen]byte, form []byte, err error) {
	f.buf = appendLP(f.buf[:0], col.name)
	start := len(f.buf)
	if f.buf, err = appendStored(f.buf, col, raw, f.keepsNaN); err != nil {
		return check, nil, err
	}
	f.mac.Reset()
	f.mac.Write(f.buf)
	f.out = f.mac.Sum(f.out[:0])
	copy(check[:], f.out)
	return check, f.buf[start:], nil
}

// matches prüft einen gelesenen Wert gegen die Einträge des Hashes.
func (f *fieldMAC) matches(col *macCol, raw any, entries []macEntry) bool {
	check, form, err := f.sum(col, raw)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if e.tag == col.tag {
			return hmac.Equal(e.check[:], check[:])
		}
	}
	// Die Spalte kam nach dem Versiegeln dazu.
	return bytes.Equal(form, col.def) || col.zero != nil && bytes.Equal(form, col.zero)
}

// foreignEntries: Einträge für Spalten, die dieses Model nicht kennt (Feld
// entfernt oder neuere Generation). Sie bleiben beim Neuschreiben erhalten.
func foreignEntries(m *model, entries []macEntry) []macEntry {
	var out []macEntry
	for _, e := range entries {
		if !slices.ContainsFunc(m.macCols, func(c macCol) bool { return c.tag == e.tag }) {
			out = append(out, e)
		}
	}
	return out
}

// --- Prüfen ---

// errNoMACKey: der Hash lässt sich gerade nicht prüfen, die Zeile kann echt sein.
var errNoMACKey = errors.New("kein Zugriff auf den Schlüssel")

func integrityError(m *model, pk, reason string) error {
	return fmt.Errorf("%w: %s (%s): %s", ErrIntegrity, m.name, pk, reason)
}

// verifyRow prüft eine gelesene Zeile: raws trägt die erfassten Spalten in
// macCols-Reihenfolge und dahinter row_mac.
func (d *DB) verifyRow(m *model, cell cellRef, raws []any) (rowMAC, error) {
	blob, _ := rawBytes(raws[len(m.macCols)])
	if len(blob) == 0 {
		return rowMAC{}, integrityError(m, cell.pk, "Hash fehlt")
	}
	mac, ok := parseRowMAC(blob)
	if !ok {
		return rowMAC{}, integrityError(m, cell.pk, "Hash unlesbar")
	}
	if _, source := d.integrityProvider(); mac.source != source {
		return rowMAC{}, integrityError(m, cell.pk, "Hash stammt aus einer anderen Schlüsselquelle")
	}
	keys, err := d.macKey(mac.keyID)
	if err != nil {
		return rowMAC{}, fmt.Errorf("%w: %s (%s): %w: %w", ErrIntegrity, m.name, cell.pk, errNoMACKey, err)
	}
	if !hmac.Equal(mac.sum, rowSum(keys.row, mac.signed, cell)) {
		return rowMAC{}, integrityError(m, cell.pk, "Hash passt nicht")
	}
	fields := keys.fields.Get().(*fieldMAC)
	defer keys.fields.Put(fields)
	for i := range m.macCols {
		col := &m.macCols[i]
		if !fields.matches(col, raws[i], mac.entries) || !col.written(raws[i], &m.forms) {
			return rowMAC{}, integrityError(m, cell.pk, "Feld "+m.macCols[i].name+" verändert")
		}
	}
	return mac, nil
}
