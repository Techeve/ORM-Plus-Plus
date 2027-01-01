package orm

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// Grenzen beim Schreiben. An einer vorhandenen Zeile bleibt stehen, was schon so
// gespeichert ist.

// maxIndexedBytes: PostgreSQL fasst je Indexeintrag rund 2700 Byte. Die Grenze
// gilt je Index auf allen Backends und lässt Platz für Tenant, Geo und Schlüssel.
const maxIndexedBytes = 1500

// maxJSONDigits: JSONB gibt jede Zahl voll ausgeschrieben zurück, aus wenigen
// Zeichen würden sonst beliebig viele.
const maxJSONDigits = 400

// hasBigNumber: Im JSON-Text steht eine Zahl außerhalb der Grenze.
func hasBigNumber(js string) bool {
	for i := 0; i < len(js); i++ {
		switch c := js[i]; {
		case c == '"':
			for i++; i < len(js) && js[i] != '"'; i++ {
				if js[i] == '\\' {
					i++
				}
			}
		case c == '-' || c >= '0' && c <= '9':
			end := i + 1
			for end < len(js) && strings.IndexByte("0123456789.eE+-", js[end]) >= 0 {
				end++
			}
			if bigNumber(js[i:end]) {
				return true
			}
			i = end - 1
		}
	}
	return false
}

// bigNumber: außerhalb von float64 oder ausgeschrieben länger als maxJSONDigits.
func bigNumber(n string) bool {
	if len(n) <= maxJSONDigits/2 && !strings.ContainsAny(n, "eE") {
		return false
	}
	if _, err := strconv.ParseFloat(n, 64); err != nil {
		return true
	}
	mantissa, power, _ := strings.Cut(strings.ToLower(n), "e")
	whole, frac, _ := strings.Cut(strings.TrimPrefix(mantissa, "-"), ".")
	exp := 0
	if power != "" {
		var err error
		// float64 rundet winzige Zahlen auf 0, ihre Nullen schriebe die Datenbank aus.
		if exp, err = strconv.Atoi(power); err != nil {
			return true
		}
	}
	return max(len(whole)+exp, 1)+max(len(frac)-exp, 0) > maxJSONDigits
}

func bigNumberValue(f *field, val any) bool {
	text, ok := val.(string)
	return ok && f.dk == dJSON && hasBigNumber(text)
}

// checkIndexEntries prüft beim Import, was die Datenbank in keinen Indexeintrag fasst;
// vals beginnt mit den Feldern. Was sie fasst, darf bleiben, auch über maxIndexedBytes.
func (d *DB) checkIndexEntries(m *model, vals []any) error {
	most := d.dial.maxIndexEntry()
	for _, key := range m.textKeys {
		size := 0
		for _, f := range key {
			text, _ := rawString(vals[slices.Index(m.fields, f)])
			size += len(text)
		}
		if most > 0 && size > most {
			return fmt.Errorf("%w: %s.%s ist zu lang für einen Index", ErrInvalidValue, m.name, key[0].name)
		}
	}
	return nil
}

// textKeys sind je Index die Felder, deren Länge die Anwendung bestimmt.
// Verschlüsselte Felder zählen nicht: Ihre Spalte trägt keinen Index.
func textKeys(m *model) [][]*field {
	var keys [][]*field
	for _, s := range modelIndexes(m, false) {
		var key []*field
		for _, f := range m.fields {
			text := f.dk == dString || f.dk == dBytes || f.dk == dJSON
			if text && (f.column == s.prefix || slices.Contains(s.cols, f.column)) {
				key = append(key, f)
			}
		}
		if len(key) > 0 {
			keys = append(keys, key)
		}
	}
	return keys
}

// indexText ist, was von f in einem Index steht.
func indexText(f *field, v reflect.Value) string {
	if f.dk == dJSON {
		b, _ := json.Marshal(v.Interface())
		return string(b)
	}
	switch v = reflect.Indirect(v); {
	case !v.IsValid():
		return ""
	case v.Kind() == reflect.String:
		return v.String()
	}
	return string(v.Bytes())
}

// longTexts sind die Werte der Felder, deren Indexeintrag zu lang wäre.
func (m *model) longTexts(rv reflect.Value) map[*field]string {
	var long map[*field]string
	for _, key := range m.textKeys {
		size := 0
		for _, f := range key {
			size += len(indexText(f, rv.FieldByIndex(f.index)))
		}
		if size <= maxIndexedBytes {
			continue
		}
		if long == nil {
			long = map[*field]string{}
		}
		for _, f := range key {
			long[f] = indexText(f, rv.FieldByIndex(f.index))
		}
	}
	return long
}

// overLimit sind die Felder, deren neuer Wert über einer Grenze liegt; vals sind
// die kodierten Werte zu fields.
func (m *model) overLimit(rv reflect.Value, fields []*field, vals []any) []*field {
	long := m.longTexts(rv)
	var over []*field
	for i, f := range fields {
		if _, tooLong := long[f]; tooLong || bigNumberValue(f, vals[i]) {
			over = append(over, f)
		}
	}
	return over
}

// checkLimits lehnt Werte über den Grenzen ab. stored: Die Zeile steht
// vielleicht schon da, dann bleibt, was sich nicht ändert.
func (r *repo[T]) checkLimits(ctx context.Context, rv reflect.Value, tenant ID, fields []*field, vals []any, stored bool) error {
	over := r.m.overLimit(rv, fields, vals)
	if len(over) == 0 {
		return nil
	}
	refused := over[0]
	if stored {
		var err error
		if refused, err = r.changedField(ctx, rv, tenant, fields, vals, over); err != nil || refused == nil {
			return err
		}
	}
	return limitError(r.m, refused)
}

func limitError(m *model, f *field) error {
	return fmt.Errorf("%w: %s.%s über der Grenze (indexierter Text je Index höchstens %d Byte, JSON-Zahlen höchstens %d Stellen)",
		ErrInvalidValue, m.name, f.name, maxIndexedBytes, maxJSONDigits)
}

// keptValue lässt einen unzulässigen Wert stehen, wenn er in der Zeile schon so gespeichert
// ist; sonst bleibt es beim Fehler refused.
func (r *repo[T]) keptValue(ctx context.Context, tenant ID, cell cellRef, f *field, fv reflect.Value, refused error) (any, error) {
	if !errors.Is(refused, ErrInvalidValue) {
		return nil, refused
	}
	kept, err := encodeKept(r.h.db(), f, cell, fv)
	if err != nil {
		return nil, refused
	}
	var raw any
	where, args := r.h.db().pkScope(ctx, r.m, cell.pk, tenant)
	query := fmt.Sprintf("SELECT %q FROM %q", f.column, r.m.table) + where
	switch err := readQ(r.h).QueryRowContext(ctx, query, args...).Scan(&raw); {
	case err == sql.ErrNoRows:
		return nil, refused
	case err != nil:
		return nil, err
	case !sameStored(f, kept, raw):
		return nil, refused
	}
	return kept, nil
}

// changedField liefert das erste Feld aus over, das anders gespeichert ist.
func (r *repo[T]) changedField(ctx context.Context, rv reflect.Value, tenant ID, fields []*field, vals []any,
	over []*field) (*field, error) {
	cols, raws, ptrs := make([]string, len(over)), make([]any, len(over)), make([]any, len(over))
	for i, f := range over {
		cols[i], ptrs[i] = f.column, &raws[i]
	}
	id := rv.FieldByIndex(r.m.pk.index).Interface().(ID).String()
	where, args := r.h.db().pkScope(ctx, r.m, id, tenant)
	query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(cols...), r.m.table) + where
	switch err := readQ(r.h).QueryRowContext(ctx, query, args...).Scan(ptrs...); {
	case err == sql.ErrNoRows:
		return over[0], nil
	case err != nil:
		return nil, err
	}
	for i, f := range over {
		if !sameStored(f, vals[slices.Index(fields, f)], raws[i]) {
			return f, nil
		}
	}
	return nil, nil
}

// sameStored: Der gespeicherte Wert ist der neue; in JSON zählt der Inhalt, nicht
// die Schreibweise.
func sameStored(f *field, val, raw any) bool {
	a, _ := rawString(val)
	b, _ := rawString(raw)
	if a == b || f.dk != dJSON {
		return a == b
	}
	x, errX := appendJSONForm(nil, a)
	y, errY := appendJSONForm(nil, b)
	return errX == nil && errY == nil && bytes.Equal(x, y)
}

// checkSetLimits prüft die Zuweisungen von UpdateSet. Nicht zugewiesene Teile
// zusammengesetzter Indizes misst die Datenbank an den getroffenen Zeilen.
func (q *queryBuilder[T]) checkSetLimits(fields []*field, parts []setPart, where string, args []any) error {
	for i, f := range fields {
		if bigNumberValue(f, parts[i].values[0]) {
			return limitError(q.r.m, f)
		}
	}
	for _, key := range q.r.m.textKeys {
		size, touched, rest := 0, (*field)(nil), []*field(nil)
		for _, f := range key {
			if i := slices.Index(fields, f); i >= 0 {
				text, _ := rawString(parts[i].values[0])
				size, touched = size+len(text), f
			} else {
				rest = append(rest, f)
			}
		}
		if touched == nil {
			continue
		}
		over := size > maxIndexedBytes
		if !over && len(rest) > 0 {
			var err error
			if over, err = q.anyLonger(rest, maxIndexedBytes-size, where, args); err != nil {
				return err
			}
		}
		if over {
			return limitError(q.r.m, touched)
		}
	}
	return nil
}

// lengthSQL ist die Länge der Spalten zusammen in Byte.
func lengthSQL(fields []*field) string {
	lengths := make([]string, len(fields))
	for i, f := range fields {
		col := strconv.Quote(f.column)
		if f.dk == dJSON {
			col = "CAST(" + col + " AS TEXT)"
		}
		lengths[i] = "COALESCE(octet_length(" + col + "), 0)"
	}
	return strings.Join(lengths, " + ")
}

// anyLonger: In den getroffenen Zeilen sind die Spalten zusammen länger als budget.
func (q *queryBuilder[T]) anyLonger(fields []*field, budget int, where string, args []any) (bool, error) {
	join := " AND "
	if where == "" {
		join = " WHERE "
	}
	query := fmt.Sprintf("SELECT 1 FROM %q", q.r.m.table) + where + join + lengthSQL(fields) + " > ? LIMIT 1"
	var one int
	err := q.r.h.q().QueryRowContext(q.ctx, query, append(slices.Clip(args), budget)...).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}
