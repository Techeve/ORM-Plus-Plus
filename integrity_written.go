package orm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
)

// Der Hash fasst Schreibweisen zusammen, die SQL oder das Lesen unterscheiden.
// Zusätzlich gilt deshalb: Am gespeicherten Wert steht eine Form, die ORM++
// selbst schreibt.

type formRule struct {
	binary      bool    // []byte-Feld, Suchwert oder Chiffrat: kein Text
	cipher      bool    // Klartext steht bis zum Ende seiner Verschlüsselung als Text da
	nonEmpty    bool    // ohne Wert steht NULL, nie ein leerer Blob
	filled      bool    // das gilt erst, wenn keine leeren Blobs mehr aufzufüllen sind
	nullJSON    bool    // json-Zeiger, dessen Ziel nie 'null' ergibt
	fixedTime   bool    // Zeit in fester Breite
	defaultText *string // der deklarierte default steht wie geschrieben in der Spalte
}

var lookupRule = formRule{binary: true, nonEmpty: true}

// formState: was erst nach der zugehörigen Umstellung gilt.
type formState struct{ fixedTimes, nullJSON, filled atomic.Bool }

// fixedTimeLen ist die Länge einer Zeit in timeFormat.
const fixedTimeLen = len("2006-01-02T15:04:05.000000000Z")

func fieldRule(f *field) formRule {
	r := formRule{
		binary:    f.encrypted || f.dk == dBytes,
		cipher:    f.encrypted,
		filled:    f.encrypted && f.nullable && macKind(f) == dBytes,
		nullJSON:  neverNull(f),
		fixedTime: f.dk == dTime,
	}
	if f.hasDefault {
		text := fmt.Sprint(defaultStored(f))
		r.defaultText = &text
	}
	return r
}

// neverNull: Ein gesetzter Zeiger auf diesen Typ ergibt nie 'null', ohne Wert
// steht also NULL.
func neverNull(f *field) bool {
	if f.dk != dJSON || !f.nullable || f.hasDefault {
		return false
	}
	target := f.goType.Elem()
	if reflect.PointerTo(target).Implements(reflect.TypeFor[json.Marshaler]()) {
		return false
	}
	switch target.Kind() {
	case reflect.Map, reflect.Slice, reflect.Interface, reflect.Pointer:
		return false
	}
	return true
}

// written meldet, ob raw eine Form ist, die ORM++ in diese Spalte schreibt.
func (c *macCol) written(raw any, state *formState) bool {
	switch v := raw.(type) {
	case string:
		return c.writtenAsText(v, state)
	case []byte:
		if len(v) == 0 && (c.form.nonEmpty || c.form.filled && state.filled.Load()) {
			return false
		}
		return !c.form.nullJSON || !state.nullJSON.Load() || !jsonAbsent(v)
	}
	return true
}

func (c *macCol) writtenAsText(s string, state *formState) bool {
	r := &c.form
	switch {
	case r.defaultText != nil && s == *r.defaultText:
		return true
	case r.binary:
		return r.cipher && !looksEncrypted([]byte(s))
	case r.fixedTime:
		return !state.fixedTimes.Load() || !shortTime(s)
	case r.nullJSON:
		return !state.nullJSON.Load() || !jsonAbsent([]byte(s))
	}
	return true
}

// shortTime: eine Zeit aus älteren Ständen, ohne Nullen am Ende.
func shortTime(s string) bool {
	if len(s) >= fixedTimeLen {
		return false
	}
	_, ok := writtenTime(s)
	return ok
}

// jsonAbsent: der Text steht für keinen Wert.
func jsonAbsent(text []byte) bool {
	text = bytes.TrimSpace(text)
	return len(text) == 0 || string(text) == "null"
}

// unwritten nennt die erste Spalte der Zeile, deren Form ORM++ nicht schreibt.
func (m *model) unwritten(raws []any) (string, bool) {
	for i := range m.macCols {
		if !m.macCols[i].written(raws[i], &m.forms) {
			return m.macCols[i].name, true
		}
	}
	return "", false
}

// --- Zahlen in json-Feldern ---

// fractionalInteger: 1.0 hat denselben Hash wie 1, lässt sich aber nicht in ein
// Ganzzahlfeld lesen.
func fractionalInteger(err error) bool {
	var mismatch *json.UnmarshalTypeError
	if !errors.As(err, &mismatch) {
		return false
	}
	text, number := strings.CutPrefix(mismatch.Value, "number ")
	kind := mismatch.Type.Kind()
	return number && strings.ContainsAny(text, ".eE") && kind >= reflect.Int && kind <= reflect.Uintptr
}

// readError: An einer geprüften Zeile ist eine solche Zahl eine Veränderung.
func (m *model) readError(pk string, f *field, err error) error {
	if m.checksReads() && fractionalInteger(err) {
		return integrityError(m, pk, "Feld "+f.column+" verändert")
	}
	return err
}

// undecodable meldet, was erst beim Dekodieren auffällt.
func (m *model) undecodable(r *sealedRow) error {
	for i, f := range m.fields {
		data, ok := rawBytes(r.raws[i])
		if !f.json || !ok || len(data) == 0 {
			continue
		}
		if err := json.Unmarshal(data, reflect.New(f.goType).Interface()); fractionalInteger(err) {
			return integrityError(m, r.cell.pk, "Feld "+f.column+" verändert")
		}
	}
	return nil
}

// --- Umstellung von 'null' auf NULL ---

// nullReformat: Bis v1.5 schrieb ORM++ für einen nil-Zeiger 'null'. Beides hat
// denselben Hash, die Umstellung lässt also jede row_mac gültig.
func (d *DB) nullReformat() reformat {
	return reformat{
		name:    "json-null",
		applies: func(m *model) bool { return len(m.neverNullColumns()) > 0 },
		convert: d.settleNulls,
	}
}

func (d *DB) settleNulls(ctx context.Context, m *model, batch int) (bool, error) {
	if len(m.neverNullColumns()) == 0 {
		return true, nil
	}
	err := d.fixNulls(ctx, m, batch)
	if err != nil && isDataError(ctx, err) { // etwa eine Spalte, die noch NOT NULL ist
		slog.Warn("orm: 'null' lässt sich nicht auf NULL umstellen und bleibt gültig", "tabelle", m.table, "fehler", err)
		return false, nil
	}
	return err == nil, err
}

func (m *model) neverNullColumns() (columns []string) {
	if !m.opts.verified {
		return nil
	}
	for _, c := range m.macCols {
		if c.form.nullJSON {
			columns = append(columns, c.name)
		}
	}
	return columns
}

func (d *DB) fixNulls(ctx context.Context, m *model, batch int) error {
	var sets, conds []string
	for _, column := range m.neverNullColumns() {
		cond := fmt.Sprintf(`%q = 'null'`, column)
		if d.dial.name() == "sqlite" { // auch als Blob und als leerer Text
			cond = fmt.Sprintf(`TRIM(CAST(%q AS TEXT), char(32, 9, 10, 13)) IN ('null', '')`, column)
		}
		sets = append(sets, fmt.Sprintf(`%[1]q = CASE WHEN %[2]s THEN NULL ELSE %[1]q END`, column, cond))
		conds = append(conds, cond)
	}
	return d.updateMatching(ctx, m, strings.Join(sets, ", "), strings.Join(conds, " OR "), batch)
}

// settleForms beendet die Umstellungen, ohne die eine Schreibweise nicht
// verbindlich ist, und merkt sich, was nun gilt.
func (d *DB) settleForms(ctx context.Context, batch int) error {
	if !slices.ContainsFunc(d.reg.ordered, func(m *model) bool { return m.opts.verified }) {
		return nil
	}
	nulls := d.nullReformat()
	if err := d.reformat(ctx, nulls, batch); err != nil {
		return err
	}
	absent, err := d.reformatStates(ctx, nulls)
	if err != nil {
		return err
	}
	times, err := d.reformatStates(ctx, d.timeReformat())
	if err != nil {
		return err
	}
	fills, err := d.reformatStates(ctx, d.fillReformat())
	if err != nil {
		return err
	}
	for _, m := range d.reg.ordered {
		m.forms.fixedTimes.Store(times[m.table].done)
		m.forms.nullJSON.Store(absent[m.table].done)
		m.forms.filled.Store(fills[m.table].done)
	}
	return nil
}
