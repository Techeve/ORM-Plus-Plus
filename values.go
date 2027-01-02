package orm

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"time"
)

// batchBytes ist das Ziel für Stapel beim Lesen und Schreiben; eine Zeile kommt immer durch.
const batchBytes = 8 << 20

// decKind ist die beim Registrieren kompilierte Kodierungsart eines Feldes.
// Der Hot Path (encode/decode pro Zeile) macht damit nur noch einen
// Integer-Switch — kein Interface-Boxing, um den Typ zu erraten.
type decKind int

const (
	dOther decKind = iota // Fallback über database/sql-Konvertierung
	dJSON
	dEncrypted
	dID
	dTime
	dString
	dBool
	dInt
	dUint
	dFloat
	dBytes
)

func decKindOf(f *field) decKind {
	if f.json {
		return dJSON
	}
	if f.encrypted {
		return dEncrypted
	}
	t := f.goType
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case t == idType:
		return dID
	case t == timeType:
		return dTime
	case t.Kind() == reflect.String:
		return dString
	case t.Kind() == reflect.Bool:
		return dBool
	case t.Kind() >= reflect.Int && t.Kind() <= reflect.Int64:
		return dInt
	case t.Kind() >= reflect.Uint && t.Kind() <= reflect.Uint64:
		return dUint
	case t.Kind() == reflect.Float32 || t.Kind() == reflect.Float64:
		return dFloat
	case t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8:
		return dBytes
	default:
		return dOther
	}
}

// maxJSONDepth ist die größte Verschachtelung in json-Feldern und Payloads.
const maxJSONDepth = 1000

// encodeField wandelt einen Go-Feldwert in einen Treiberwert.
func encodeField(d *DB, f *field, cell cellRef, v reflect.Value) (any, error) {
	if f.dk == dJSON {
		return encodeJSON(f, v, func(name string, data []byte) error { return checkJSON(name, data, v) })
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil, nil
		}
		v = v.Elem()
	}
	if f.dk != dEncrypted { // Chiffrat ist kein Text
		if err := checkStorable(f.name, v); err != nil {
			return nil, err
		}
	}
	switch f.dk {
	case dEncrypted:
		var plain []byte
		if v.Kind() == reflect.String {
			plain = []byte(v.String())
		} else {
			plain = v.Bytes()
		}
		return encryptValue(d.opts.keys, plain, cell, f.column)
	case dID:
		id := v.Interface().(ID)
		if id.IsZero() && !f.notNull {
			return nil, nil
		}
		return id.String(), nil
	case dTime:
		t := v.Interface().(time.Time)
		if t.IsZero() && !f.notNull {
			return nil, nil
		}
		return t.UTC().Format(timeFormat), nil
	case dString:
		return v.String(), nil
	case dBool:
		if v.Bool() {
			return int64(1), nil
		}
		return int64(0), nil
	case dInt:
		return v.Int(), nil
	case dUint:
		return int64(v.Uint()), nil
	case dFloat:
		x := v.Float()
		if x == 0 {
			x = 0 // SQLite speichert -0.0 als 0.0, alle Backends sollen gleich lesen
		}
		return x, nil
	case dBytes:
		if v.IsNil() && f.notNull {
			return []byte{}, nil
		}
		return v.Bytes(), nil
	default:
		return v.Interface(), nil
	}
}

func encodeJSON(f *field, v reflect.Value, check func(string, []byte) error) (any, error) {
	if v.Kind() == reflect.Pointer && v.IsNil() {
		return nil, nil // SQL-NULL statt JSON-null, damit IsNull greift
	}
	b, err := json.Marshal(v.Interface())
	if err != nil {
		return nil, fmt.Errorf("orm: %s als JSON: %w", f.name, err)
	}
	if err := check(f.name, b); err != nil {
		return nil, err
	}
	return string(b), nil
}

// encodeKept kodiert vorhandenen Bestand neu (Import, Umbau, Projektion): Was schon
// gespeichert sein kann, hält ihn nicht auf. Abgelehnt wird nur, was die Datenbank ablehnt.
func encodeKept(d *DB, f *field, cell cellRef, v reflect.Value) (any, error) {
	switch {
	case f.dk == dJSON:
		return encodeJSON(f, v, func(name string, data []byte) error {
			if d.dial.keepsAnyText() {
				return nil
			}
			return checkAccepted(name, data)
		})
	case f.dk == dString && d.dial.keepsAnyText():
		if v = reflect.Indirect(v); !v.IsValid() {
			return nil, nil
		}
		return v.String(), nil
	}
	return encodeField(d, f, cell, v)
}

// checkStorable lehnt Werte ab, die eine Spalte nicht unverändert zurückgäbe.
func checkStorable(field string, v reflect.Value) error {
	if problem := unstorable(v); problem != "" {
		return fmt.Errorf("%w: %s: %s", ErrInvalidValue, field, problem)
	}
	return nil
}

// unstorable nennt, warum sich v nicht speichern lässt; "" wenn es geht.
func unstorable(v reflect.Value) string {
	switch {
	case v.Kind() == reflect.String:
		return textProblem(v.String())
	case v.CanFloat():
		if x := v.Float(); math.IsNaN(x) || math.IsInf(x, 0) {
			return "NaN und ±Inf lassen sich nicht speichern"
		}
	case v.CanUint():
		if v.Uint() > math.MaxInt64 {
			return "die Zahl ist größer als die größte speicherbare (MaxInt64)"
		}
	case v.Kind() == reflect.Struct && v.Type() == timeType:
		if year := v.Interface().(time.Time).UTC().Year(); year < 0 || year > 9999 {
			return "das Jahr (UTC) liegt nicht zwischen 0 und 9999"
		}
	}
	return ""
}

// decodeField schreibt einen Treiberwert zurück in ein Go-Feld.
func decodeField(d *DB, f *field, cell cellRef, target reflect.Value, raw any) error {
	if f.dk == dJSON {
		if raw == nil {
			target.SetZero()
			return nil
		}
		var data []byte
		switch v := raw.(type) {
		case string:
			data = []byte(v)
		case []byte:
			data = v
		default:
			return fmt.Errorf("orm: JSON-Spalte %s: unerwarteter Typ %T", f.column, raw)
		}
		// Leere Zellen zählen wie NULL: ALTER ADD COLUMN befüllte
		// Bestandszeilen vor dem 'null'-Zero-Literal mit '' — das darf
		// beim Lesen nicht scheitern (Zero-Value statt Parse-Fehler).
		if len(data) == 0 {
			target.SetZero()
			return nil
		}
		return json.Unmarshal(data, target.Addr().Interface())
	}

	// Leere Blobs zählen wie NULL: ALTER ADD COLUMN befüllt Bestandszeilen
	// über das Blob-Zero-Literal ('\x' bzw. x'') mit einem leeren
	// Nicht-NULL-Blob — der darf beim Lesen nicht am Ciphertext-Parser
	// scheitern (Zero-Value statt Format-Fehler). Vor der Pointer-Behandlung,
	// damit Pointer-Felder wie bei NULL nil bleiben. Mit RequireBound gilt das
	// nur, bis die Tabelle gefüllt ist (fill_empty.go).
	if f.dk == dEncrypted {
		if b, ok := raw.([]byte); ok && len(b) == 0 {
			if d.rejectsEmpty(cell.table, f) {
				return fmt.Errorf("%w: Spalte %s ist leer", ErrUnboundCiphertext, f.column)
			}
			target.SetZero()
			return nil
		}
	}

	// Ältere Stände befüllten nachträglich ergänzte Pflichtspalten für Zeit
	// und ID mit ''.
	if f.notNull && !f.pk && (f.dk == dTime || f.dk == dID) {
		if s, ok := rawString(raw); ok && s == "" {
			target.SetZero()
			return nil
		}
	}

	// Hinter einem Zeiger sind leere Bytes nicht nil: sonst stünde im Auszug null und
	// nach dem Import NULL.
	var empty []byte
	if target.Kind() == reflect.Pointer {
		if raw == nil {
			target.SetZero()
			return nil
		}
		target.Set(reflect.New(target.Type().Elem()))
		target, empty = target.Elem(), []byte{}
	} else if raw == nil {
		target.SetZero()
		return nil
	}

	switch f.dk {
	case dEncrypted:
		blob, ok := raw.([]byte)
		if !ok {
			return fmt.Errorf("orm: encrypted-Spalte %s: %T statt BLOB", f.column, raw)
		}
		if blob[0] == cipherUnbound && d.rejectsUnbound(cell.table) {
			return fmt.Errorf("%w: Spalte %s", ErrUnboundCiphertext, f.column)
		}
		plain, err := decryptValue(d.opts.keys, blob, cell, f.column)
		if err != nil {
			return fmt.Errorf("orm: Spalte %s: %w", f.column, err)
		}
		if target.Kind() == reflect.String {
			target.SetString(string(plain))
		} else {
			if plain == nil {
				plain = empty
			}
			target.SetBytes(plain)
		}
	case dID:
		id := target.Addr().Interface().(*ID)
		if err := id.Scan(raw); err != nil {
			return err
		}
	case dTime:
		s, ok := rawString(raw)
		if !ok {
			return fmt.Errorf("orm: Zeit-Spalte %s: unerwarteter Typ %T", f.column, raw)
		}
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			return err
		}
		*(target.Addr().Interface().(*time.Time)) = t
	case dString:
		s, ok := rawString(raw)
		if !ok {
			return fmt.Errorf("orm: Spalte %s: %T statt String", f.column, raw)
		}
		target.SetString(s)
	case dBool:
		n, ok := rawInt(raw)
		if !ok {
			return fmt.Errorf("orm: Spalte %s: %T statt Bool", f.column, raw)
		}
		target.SetBool(n != 0)
	case dInt:
		n, ok := rawInt(raw)
		if !ok {
			return fmt.Errorf("orm: Spalte %s: %T statt Integer", f.column, raw)
		}
		if target.OverflowInt(n) {
			return f.tooWide(target.Type())
		}
		target.SetInt(n)
	case dUint:
		n, ok := rawInt(raw)
		if !ok {
			return fmt.Errorf("orm: Spalte %s: %T statt Integer", f.column, raw)
		}
		// Frühere Versionen speicherten uint64 über MaxInt64 negativ: Das bleibt lesbar.
		if target.OverflowUint(uint64(n)) {
			return f.tooWide(target.Type())
		}
		target.SetUint(uint64(n))
	case dFloat:
		var x float64
		switch v := raw.(type) {
		case float64:
			x = v
		case int64:
			x = float64(v)
		default:
			return fmt.Errorf("orm: Spalte %s: %T statt Float", f.column, raw)
		}
		if target.OverflowFloat(x) {
			return f.tooWide(target.Type())
		}
		target.SetFloat(x)
	case dBytes:
		b, ok := raw.([]byte)
		if !ok {
			return fmt.Errorf("orm: Spalte %s: %T statt BLOB", f.column, raw)
		}
		target.SetBytes(append(empty, b...))
	default:
		return fmt.Errorf("orm: Spalte %s: nicht unterstützter Zieltyp %s", f.column, target.Type())
	}
	return nil
}

// tooWide: Gekürzt gelesen stünde ein anderer Wert im Objekt als in der Zeile.
func (f *field) tooWide(t reflect.Type) error {
	return fmt.Errorf("%w: %s.%s: der gespeicherte Wert passt nicht in %s", ErrInvalidValue, f.model, f.column, t)
}

func rawString(raw any) (string, bool) {
	switch v := raw.(type) {
	case string:
		return v, true
	case []byte:
		return string(v), true
	}
	return "", false
}

func rawBytes(raw any) ([]byte, bool) {
	switch v := raw.(type) {
	case []byte:
		return v, true
	case string:
		return []byte(v), true
	}
	return nil, false
}

func rawInt(raw any) (int64, bool) {
	switch v := raw.(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

// rawCell liefert die Stelle einer gelesenen Zeile; raws beginnt mit den
// Feldern in Deklarationsreihenfolge.
func (m *model) rawCell(tenant ID, raws []any) cellRef {
	if !m.hasEncrypted {
		return cellRef{}
	}
	pk, _ := rawString(raws[m.pkPos])
	return m.cell(tenant, pk)
}

// checkRead prüft eine gelesene Zeile vor dem Entschlüsseln und Dekodieren.
func (d *DB) checkRead(m *model, tenant ID, raws []any) error {
	if !m.checksReads() {
		return nil
	}
	pk, _ := rawString(raws[m.pkPos])
	_, err := d.verifyRow(m, m.cell(tenant, pk), raws)
	return err
}

// scanModelRows liest alle Zeilen eines *sql.Rows in Model-Instanzen.
// Die Scan-Puffer werden über die Zeilen hinweg wiederverwendet.
func scanModelRows[T any](h Handle, m *model, tenant ID, rows *sql.Rows) ([]*T, error) {
	defer rows.Close()
	n := m.selectWidth()
	raws := make([]any, n)
	ptrs := make([]any, n)
	for i := range raws {
		ptrs[i] = &raws[i]
	}
	var out []*T
	for rows.Next() {
		e, err := scanModelRowInto[T](h, m, tenant, rows, raws, ptrs)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func scanModelRowInto[T any](h Handle, m *model, tenant ID, rows *sql.Rows, raws, ptrs []any) (*T, error) {
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	if err := h.db().checkRead(m, tenant, raws); err != nil {
		return nil, err
	}
	e := new(T)
	rv := reflect.ValueOf(e).Elem()
	cell := m.rawCell(tenant, raws)
	for i, f := range m.fields {
		if err := decodeField(h.db(), f, cell, rv.FieldByIndex(f.index), raws[i]); err != nil {
			pk, _ := rawString(raws[m.pkPos])
			return nil, m.readError(pk, f, err)
		}
	}
	if m.kind == kindEventSourced {
		var id ID
		if err := id.Scan(raws[len(m.fields)]); err != nil {
			return nil, err
		}
		seq, _ := rawInt(raws[len(m.fields)+1])
		agg := wireAggregate(m, e, h, id)
		agg.version = seq
	}
	return e, nil
}
