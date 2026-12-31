package orm

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// Grenzen beim Schreiben. An einer vorhandenen Zeile bleibt stehen, was schon so
// gespeichert ist.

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
	exp, _ := strconv.Atoi(power)
	return max(len(whole)+exp, 1)+max(len(frac)-exp, 0) > maxJSONDigits
}

// overLimit sind die Felder, deren neuer Wert über einer Grenze liegt; vals sind
// die kodierten Werte zu fields.
func overLimit(fields []*field, vals []any) []*field {
	var over []*field
	for i, f := range fields {
		if f.dk != dJSON {
			continue
		}
		if text, ok := vals[i].(string); ok && hasBigNumber(text) {
			over = append(over, f)
		}
	}
	return over
}

// checkLimits lehnt Werte über den Grenzen ab. stored: Die Zeile steht
// vielleicht schon da, dann bleibt, was sich nicht ändert.
func (r *repo[T]) checkLimits(ctx context.Context, rv reflect.Value, tenant ID, fields []*field, vals []any, stored bool) error {
	over := overLimit(fields, vals)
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
	return fmt.Errorf("%w: %s.%s: JSON-Zahl mit mehr als %d Stellen", ErrInvalidValue, m.name, f.name, maxJSONDigits)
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
