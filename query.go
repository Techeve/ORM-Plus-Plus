package orm

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

func nowUTC() time.Time { return time.Now().UTC() }

// Dir ist die Sortierrichtung.
type Dir int

const (
	Asc Dir = iota
	Desc
)

// Cond ist eine Filterbedingung des Query-Builders.
type Cond struct {
	op       string // "cmp", "like", "in", "null", "notnull", "and", "or", "not"
	field    string
	cmp      string
	value    any
	values   []any
	children []Cond
}

// Eq: Feld = Wert; mit nil oder einem Wert, den das Feld als NULL speichert: Feld ist leer.
func Eq(field string, v any) Cond { return Cond{op: "cmp", field: field, cmp: "=", value: v} }

// Ne: Feld <> Wert; mit nil: Feld ist belegt. Leere Felder trifft Ne sonst nicht.
func Ne(field string, v any) Cond { return Cond{op: "cmp", field: field, cmp: "<>", value: v} }

// Gt / Gte / Lt / Lte: Vergleiche.
func Gt(field string, v any) Cond  { return Cond{op: "cmp", field: field, cmp: ">", value: v} }
func Gte(field string, v any) Cond { return Cond{op: "cmp", field: field, cmp: ">=", value: v} }
func Lt(field string, v any) Cond  { return Cond{op: "cmp", field: field, cmp: "<", value: v} }
func Lte(field string, v any) Cond { return Cond{op: "cmp", field: field, cmp: "<=", value: v} }

// Like: Muster-Vergleich ohne Unterscheidung von Groß- und Kleinschreibung.
// % und _ sind Platzhalter, \ hebt sie auf.
func Like(field, pattern string) Cond {
	return Cond{op: "like", field: field, value: pattern}
}

// In: Feld ∈ Wertemenge; nil darin trifft leere Felder.
func In(field string, vs ...any) Cond { return Cond{op: "in", field: field, values: vs} }

// IsNull / NotNull.
func IsNull(field string) Cond  { return Cond{op: "null", field: field} }
func NotNull(field string) Cond { return Cond{op: "notnull", field: field} }

// And / Or / Not verknüpfen Bedingungen.
func And(conds ...Cond) Cond { return Cond{op: "and", children: conds} }
func Or(conds ...Cond) Cond  { return Cond{op: "or", children: conds} }
func Not(c Cond) Cond        { return Cond{op: "not", children: []Cond{c}} }

// Assignment ist eine Zuweisung für mengenbasierte Updates.
type Assignment struct {
	field string
	value any
}

// Set erzeugt eine Zuweisung Feld = Wert für UpdateSet (doc/API.md: orm.Set).
func Set(field string, v any) Assignment { return Assignment{field: field, value: v} }

// QueryBuilder baut typisierte Abfragen gegen ein Model.
type QueryBuilder[T any] interface {
	Where(c Cond) QueryBuilder[T]
	OrderBy(field string, dir Dir) QueryBuilder[T]
	Limit(n int) QueryBuilder[T]
	Offset(n int) QueryBuilder[T]
	All() ([]*T, error)
	Iter() iter.Seq2[*T, error]
	First() (*T, error)
	Count() (int64, error)
	Exists() (bool, error)
	UpdateSet(sets ...Assignment) (int64, error)
	Delete() (int64, error)
}

// Query baut eine typisierte Abfrage — für CRUD-Modelle wie für die
// Read-Models von ES-Modellen (dort inkl. Aggregat-Verdrahtung im Ergebnis).
func Query[T any](h Handle, ctx context.Context) QueryBuilder[T] {
	return &queryBuilder[T]{
		r:   &repo[T]{h: h, m: h.db().reg.models[reflect.TypeFor[T]()]},
		ctx: ctx,
	}
}

type orderTerm struct {
	field string
	dir   Dir
}

type queryBuilder[T any] struct {
	r      *repo[T]
	ctx    context.Context
	conds  []Cond
	orders []orderTerm
	limit  int
	offset int
}

func (q *queryBuilder[T]) Where(c Cond) QueryBuilder[T] {
	q.conds = append(q.conds, c)
	return q
}

func (q *queryBuilder[T]) OrderBy(field string, dir Dir) QueryBuilder[T] {
	q.orders = append(q.orders, orderTerm{field: field, dir: dir})
	return q
}

func (q *queryBuilder[T]) Limit(n int) QueryBuilder[T]  { q.limit = n; return q }
func (q *queryBuilder[T]) Offset(n int) QueryBuilder[T] { q.offset = n; return q }

// build erzeugt WHERE/ORDER/LIMIT inklusive Tenant-Scope.
func (q *queryBuilder[T]) build() (where string, args []any, tail string, err error) {
	if q.r.m == nil {
		return "", nil, "", fmt.Errorf("orm: Model %T ist nicht registriert", *new(T))
	}
	if err := q.r.h.db().checkHome(q.ctx); err != nil {
		return "", nil, "", err
	}
	if q.limit < 0 || q.offset < 0 {
		return "", nil, "", fmt.Errorf("orm: %s: %w: Limit und Offset dürfen nicht negativ sein", q.r.m.name, ErrInvalidValue)
	}
	var parts []string
	if q.r.m.tenanted() {
		tenant, ok := tenantFrom(q.ctx)
		if !ok {
			return "", nil, "", ErrNoTenant
		}
		parts = append(parts, `tenant_id = ?`)
		args = append(args, tenant.String())
	}
	if geo, ok := q.r.h.db().homeGeo(q.ctx, q.r.m); ok {
		var cond string
		cond, args = q.r.h.db().geoIs(geo, args)
		parts = append(parts, cond)
	}
	for _, c := range q.conds {
		sqlPart, condArgs, err := q.condSQL(c)
		if err != nil {
			return "", nil, "", err
		}
		parts = append(parts, sqlPart)
		args = append(args, condArgs...)
	}
	if len(parts) > 0 {
		where = " WHERE " + strings.Join(parts, " AND ")
	}

	var t strings.Builder
	if len(q.orders) > 0 {
		var terms []string
		for _, o := range q.orders {
			col, err := q.column(o.field)
			if err != nil {
				return "", nil, "", err
			}
			dir := "ASC"
			if o.dir == Desc {
				dir = "DESC"
			}
			f, key := q.r.m.fieldByName(o.field), strconv.Quote(col)
			if f.prefix {
				key = q.r.h.db().dial.prefixKey(col)
			}
			if !f.notNull {
				dir += q.r.h.db().dial.nullsLargest(o.dir == Desc)
			}
			terms = append(terms, key+" "+dir)
		}
		fmt.Fprintf(&t, " ORDER BY %s", strings.Join(terms, ", "))
	}
	if q.limit > 0 {
		fmt.Fprintf(&t, " LIMIT %d", q.limit)
	}
	if q.offset > 0 {
		if q.limit <= 0 {
			fmt.Fprintf(&t, " LIMIT %s", q.r.h.db().dial.limitAll())
		}
		fmt.Fprintf(&t, " OFFSET %d", q.offset)
	}
	return where, args, t.String(), nil
}

func (q *queryBuilder[T]) column(fieldName string) (string, error) {
	f := q.r.m.fieldByName(fieldName)
	if f == nil {
		return "", fmt.Errorf("orm: %s: unbekanntes Feld %q in Query", q.r.m.name, fieldName)
	}
	if f.encrypted {
		return "", fmt.Errorf("orm: %s.%s ist encrypted — nicht filter-/sortierbar (Ciphertext)", q.r.m.name, fieldName)
	}
	return f.column, nil
}

// Obergrenzen einer Bedingung: Werte eines In, Zeichen eines Musters oder Wortanfangs.
const (
	maxInValues     = 65535
	maxPatternRunes = 1000
)

func checkCondSize(model string, c Cond) error {
	text, _ := c.value.(string)
	switch {
	case c.op == "in" && len(c.values) > maxInValues:
		return fmt.Errorf("%w: %s.%s: In nimmt höchstens %d Werte", ErrInvalidValue, model, c.field, maxInValues)
	case (c.op == "like" || c.op == "prefix") && utf8.RuneCountInString(text) > maxPatternRunes:
		return fmt.Errorf("%w: %s.%s: Muster höchstens %d Zeichen", ErrInvalidValue, model, c.field, maxPatternRunes)
	}
	return nil
}

func (q *queryBuilder[T]) condSQL(c Cond) (string, []any, error) {
	switch c.op {
	case "cmp", "like", "prefix", "in", "null", "notnull":
		f := q.r.m.fieldByName(c.field)
		if f == nil {
			return "", nil, fmt.Errorf("orm: %s: unbekanntes Feld %q in Query", q.r.m.name, c.field)
		}
		if err := checkCondSize(q.r.m.name, c); err != nil {
			return "", nil, err
		}
		// Lookup-Felder: Gleichheit läuft transparent über die
		// deterministische Index-Spalte; alles Weitere bleibt
		// ausgeschlossen (Ciphertext ist nicht vergleichbar).
		if f.lookup {
			return q.lookupCondSQL(f, c)
		}
		col, err := q.column(c.field)
		if err != nil {
			return "", nil, err
		}
		switch c.op {
		case "cmp":
			encode := encodeQueryValue
			if c.cmp == "=" || c.cmp == "<>" {
				encode = encodeEquality
			}
			v, err := encode(f, c.value)
			if err != nil {
				return "", nil, err
			}
			if v == nil && c.cmp == "=" {
				return fmt.Sprintf("%q IS NULL", col), nil, nil
			}
			if v == nil && c.cmp == "<>" {
				return fmt.Sprintf("%q IS NOT NULL", col), nil, nil
			}
			return fmt.Sprintf("%q %s ?", col, c.cmp), []any{v}, nil
		case "like":
			return q.r.h.db().dial.like(col), []any{c.value}, nil
		case "prefix":
			if !f.isText() {
				return "", nil, fmt.Errorf("orm: %s.%s: Prefix geht nur auf string-Feldern ohne json", q.r.m.name, f.name)
			}
			text, _ := c.value.(string)
			expr, args := prefixSQL(q.r.h.db().dial, col, text)
			return expr, args, nil
		case "in":
			if len(c.values) == 0 {
				return "1 = 0", nil, nil
			}
			vals := make([]any, len(c.values))
			for i, raw := range c.values {
				if vals[i], err = encodeEquality(f, raw); err != nil {
					return "", nil, err
				}
			}
			expr, args := inSQL(q.r.h.db().dial, col, colKindOf(f), vals)
			return expr, args, nil
		case "null":
			return fmt.Sprintf("%q IS NULL", col), nil, nil
		default:
			return fmt.Sprintf("%q IS NOT NULL", col), nil, nil
		}
	case "and", "or":
		join, empty := " AND ", "1 = 1"
		if c.op == "or" {
			// Ohne Alternative trifft nichts, sonst löschte ein Filter aus leerer Liste alles.
			join, empty = " OR ", "1 = 0"
		}
		if len(c.children) == 0 {
			return empty, nil, nil
		}
		var parts []string
		var args []any
		for _, ch := range c.children {
			p, a, err := q.condSQL(ch)
			if err != nil {
				return "", nil, err
			}
			parts = append(parts, p)
			args = append(args, a...)
		}
		return "(" + strings.Join(parts, join) + ")", args, nil
	case "not":
		p, a, err := q.condSQL(c.children[0])
		if err != nil {
			return "", nil, err
		}
		return "NOT (" + p + ")", a, nil
	default:
		return "", nil, fmt.Errorf("orm: unbekannter Bedingungstyp %q", c.op)
	}
}

// inSQL baut "Spalte ∈ Werte"; nil-Werte treffen NULL, das IN nie findet.
func inSQL(dial dialect, col string, kind colKind, vals []any) (string, []any) {
	args := slices.DeleteFunc(slices.Clone(vals), func(v any) bool { return v == nil })
	null := fmt.Sprintf("%q IS NULL", col)
	if len(args) == 0 {
		return null, nil
	}
	in, params := dial.inList(col, kind, args)
	if len(args) == len(vals) {
		return in, params
	}
	return "(" + in + " OR " + null + ")", params
}

// lookupCondSQL übersetzt eine Bedingung auf einem encrypted,lookup-Feld
// auf die Index-Spalte: Eq/Ne/In hashen den Klartext-Parameter, IsNull/
// NotNull spiegeln die Wert-Existenz. Like, Ordnungsvergleiche und OrderBy
// bleiben ausgeschlossen — der Index kennt nur Gleichheit.
func (q *queryBuilder[T]) lookupCondSQL(f *field, c Cond) (string, []any, error) {
	d := q.r.h.db()
	col := f.lookupColumn()
	tenant, _ := tenantFrom(q.ctx)
	cell := q.r.m.cell(tenant, "")
	switch c.op {
	case "cmp":
		if c.cmp != "=" && c.cmp != "<>" {
			return "", nil, fmt.Errorf("orm: %s.%s ist encrypted,lookup — nur Gleichheit (Eq/Ne/In), nicht %q",
				q.r.m.name, f.name, c.cmp)
		}
		values, err := lookupQueryValues(d, q.r.m, cell, f, c.value)
		if err != nil {
			return "", nil, err
		}
		if text, _ := lookupText(c.value); blankSearch(text) {
			// Ein Wert aus lauter Leerraum steht in keiner Zeile.
			if c.cmp == "=" {
				return "1 = 0", nil, nil
			}
			return "1 = 1", nil, nil
		}
		if len(values) == 0 {
			// Leerer Klartext liegt als NULL im Index — Gleichheit über IS NULL.
			if c.cmp == "=" {
				return fmt.Sprintf("%q IS NULL", col), nil, nil
			}
			return fmt.Sprintf("%q IS NOT NULL", col), nil, nil
		}
		return matchSQL(col, c.cmp, values), values, nil
	case "in":
		return q.lookupInSQL(f, cell, c.values)
	case "null":
		return fmt.Sprintf("%q IS NULL", col), nil, nil
	case "notnull":
		return fmt.Sprintf("%q IS NOT NULL", col), nil, nil
	default: // like, prefix
		return "", nil, fmt.Errorf("orm: %s.%s ist encrypted,lookup — nur Gleichheit (Eq/Ne/In), kein Like/Prefix",
			q.r.m.name, f.name)
	}
}

func (q *queryBuilder[T]) lookupInSQL(f *field, cell cellRef, sought []any) (string, []any, error) {
	var vals []any
	for _, raw := range sought {
		values, err := lookupQueryValues(q.r.h.db(), q.r.m, cell, f, raw)
		if err != nil {
			return "", nil, err
		}
		if text, _ := lookupText(raw); len(values) == 0 && text == "" {
			values = []any{nil}
		}
		vals = append(vals, values...)
	}
	if len(vals) == 0 {
		return "1 = 0", nil, nil
	}
	expr, args := inSQL(q.r.h.db().dial, f.lookupColumn(), kBlob, vals)
	return expr, args, nil
}

// encodeEquality ist encodeQueryValue für Eq, Ne und In: Was als NULL gespeichert ist,
// sucht nach NULL.
func encodeEquality(f *field, v any) (any, error) {
	if storedAsNull(f, v) {
		return nil, nil
	}
	return encodeQueryValue(f, v)
}

// storedAsNull: encodeField speichert die leere Zeit, die leere ID und nil-Bytes in
// einem Feld ohne NOT NULL als NULL.
func storedAsNull(f *field, v any) bool {
	rv := reflect.Indirect(reflect.ValueOf(v))
	if f.notNull || !rv.IsValid() {
		return false
	}
	switch val := rv.Interface().(type) {
	case ID:
		return f.dk == dID && val.IsZero()
	case time.Time:
		return f.dk == dTime && val.IsZero()
	}
	return f.dk == dBytes && rv.Kind() == reflect.Slice && rv.IsNil()
}

// encodeQueryValue wandelt Query-Parameter passend zur Spalte (ID→TEXT usw.).
func encodeQueryValue(f *field, v any) (any, error) {
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, nil
		}
		v = rv.Elem().Interface()
	}
	if err := checkStorable(f.name, reflect.ValueOf(v)); err != nil {
		return nil, err
	}
	switch val := v.(type) {
	case ID:
		return val.String(), nil
	case time.Time:
		return val.UTC().Format(timeFormat), nil
	case bool:
		if val {
			return int64(1), nil
		}
		return int64(0), nil
	case []byte:
		if val == nil && f.notNull {
			return []byte{}, nil // wie encodeField
		}
		return v, nil
	default:
		return v, nil
	}
}

func (q *queryBuilder[T]) All() ([]*T, error) {
	var list []*T
	for e, err := range q.Iter() {
		if err != nil {
			return nil, err
		}
		list = append(list, e)
	}
	return list, nil
}

func (q *queryBuilder[T]) Iter() iter.Seq2[*T, error] {
	return func(yield func(*T, error) bool) { q.scan(yield) }
}

// scan reicht die Zeilen an yield; skipped meldet Zeilen, die nach ihren Werten nicht gemeint sind.
func (q *queryBuilder[T]) scan(yield func(*T, error) bool) (skipped bool) {
	rows, read, err := q.open()
	if err != nil {
		yield(nil, err)
		return false
	}
	defer rows.Close()
	for rows.Next() {
		e, err := read(rows)
		if e == nil && err == nil {
			skipped = true
			continue
		}
		if !yield(e, err) || err != nil {
			return skipped
		}
	}
	if err := rows.Err(); err != nil {
		yield(nil, err)
	}
	return skipped
}

// open startet die Lese-Abfrage. Zu gesuchten Suchfeldern liest sie die
// Index-Spalten mit und gleicht jede Zeile damit ab.
func (q *queryBuilder[T]) open() (*sql.Rows, func(*sql.Rows) (*T, error), error) {
	where, args, tail, err := q.build()
	if err != nil {
		return nil, nil, err
	}
	m := q.r.m
	probes, err := q.probes()
	if err != nil {
		return nil, nil, err
	}
	cols := selectList(m)
	for _, p := range probes {
		cols += ", " + strconv.Quote(p.f.lookupColumn())
	}
	rows, err := readQ(q.r.h).QueryContext(q.ctx, fmt.Sprintf("SELECT %s FROM %q", cols, m.table)+where+tail, args...)
	if err != nil {
		return nil, nil, err
	}
	return rows, q.rowReader(probes), nil
}

func (q *queryBuilder[T]) probes() ([]*lookupProbe, error) {
	tenant, _ := tenantFrom(q.ctx)
	return lookupProbes(q.r.h.db(), q.r.m, q.r.m.cell(tenant, ""), q.conds)
}

func (q *queryBuilder[T]) rowReader(probes []*lookupProbe) func(*sql.Rows) (*T, error) {
	m := q.r.m
	tenant, _ := tenantFrom(q.ctx)
	width := m.selectWidth()
	raws := make([]any, width+len(probes))
	ptrs := make([]any, len(raws))
	for i := range raws {
		ptrs[i] = &raws[i]
	}
	return func(rows *sql.Rows) (*T, error) {
		e, err := scanModelRowInto[T](q.r.h, m, tenant, rows, raws[:width], ptrs)
		if err != nil {
			return nil, err
		}
		if len(probes) == 0 {
			return e, nil
		}
		rv := reflect.ValueOf(e).Elem()
		id := func() string { return fmt.Sprint(rv.FieldByIndex(m.pk.index).Interface()) }
		if meant, err := q.checkLookups(probes, rv, raws[width:], id); !meant || err != nil {
			return nil, err
		}
		return e, nil
	}
}

// checkLookups gleicht eine gelesene Zeile mit den Bedingungen auf Suchfeldern ab: Jeder Suchwert muss
// zum Wert passen. meant ist false, wenn die Zeile nur als leer gilt, weil ihr der Suchwert fehlt.
func (q *queryBuilder[T]) checkLookups(probes []*lookupProbe, rv reflect.Value, indexes []any,
	id func() string) (meant bool, err error) {
	m := q.r.m
	tenant, _ := tenantFrom(q.ctx)
	meant = true
	for i, p := range probes {
		norm := lookupNorm(rv.FieldByIndex(p.f.index))
		ok, err := p.consistent(q.r.h.db(), m, m.cell(tenant, ""), norm, indexes[i])
		if err != nil {
			return false, err
		}
		if !ok {
			return false, lookupMismatch(m, id())
		}
		if indexes[i] == nil && norm != "" &&
			slices.ContainsFunc(q.conds, func(c Cond) bool { return seeksEmpty(c, p.f.name, false) }) {
			meant = false
		}
	}
	return meant, nil
}

// checkHits liest die Treffer einer Massenänderung gesperrt und gleicht sie ab wie beim Lesen.
func (q *queryBuilder[T]) checkHits(probes []*lookupProbe, where string, args []any) error {
	d, m := q.r.h.db(), q.r.m
	cols := []string{m.pk.column}
	for _, p := range probes {
		cols = append(cols, p.f.column, p.f.lookupColumn())
	}
	query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(cols...), m.table) + where + d.dial.forUpdate()
	rows, err := q.r.h.q().QueryContext(q.ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	raws := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range raws {
		ptrs[i] = &raws[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		if err := q.checkHit(probes, raws); err != nil {
			return err
		}
	}
	return rows.Err()
}

// checkHit prüft eine Zeile aus checkHits: Primärschlüssel, dann je Suche Wert und Index.
func (q *queryBuilder[T]) checkHit(probes []*lookupProbe, raws []any) error {
	d, m := q.r.h.db(), q.r.m
	tenant, _ := tenantFrom(q.ctx)
	id, _ := rawString(raws[0])
	rv := reflect.ValueOf(new(T)).Elem()
	indexes := make([]any, len(probes))
	for i, p := range probes {
		indexes[i] = raws[2+2*i]
		if err := decodeField(d, p.f, m.cell(tenant, id), rv.FieldByIndex(p.f.index), raws[1+2*i]); err != nil {
			return err
		}
	}
	meant, err := q.checkLookups(probes, rv, indexes, func() string { return id })
	if err == nil && !meant {
		// Die Anweisung träfe die Zeile trotzdem, deshalb bricht sie ganz ab.
		err = fmt.Errorf("orm: %s (%s): Zeile hat einen Wert, aber keinen passenden Suchwert — Migrate ergänzt ihn", m.name, id)
	}
	return err
}

func (q *queryBuilder[T]) First() (*T, error) {
	one := *q
	if one.limit >= 0 { // ein negatives Limit meldet die Abfrage selbst
		one.limit = 1
	}
	e, skipped, err := one.head()
	if skipped && e == nil && err == nil {
		e, _, err = q.head() // die eine Zeile war nicht gemeint: weiter ohne das Limit
	}
	if e == nil && err == nil {
		return nil, ErrNotFound
	}
	return e, err
}

// head ist die erste Zeile der Abfrage, nil ohne Treffer.
func (q *queryBuilder[T]) head() (first *T, skipped bool, err error) {
	skipped = q.scan(func(e *T, failed error) bool {
		first, err = e, failed
		return false
	})
	if err != nil {
		first = nil
	}
	return first, skipped, err
}

func (q *queryBuilder[T]) Count() (int64, error) {
	where, args, _, err := q.build()
	if err != nil {
		return 0, err
	}
	var n int64
	query := fmt.Sprintf("SELECT COUNT(*) FROM %q", q.r.m.table) + where
	err = readQ(q.r.h).QueryRowContext(q.ctx, query, args...).Scan(&n)
	return n, err
}

func (q *queryBuilder[T]) Exists() (bool, error) {
	where, args, _, err := q.build()
	if err != nil {
		return false, err
	}
	var found bool
	query := fmt.Sprintf("SELECT EXISTS (SELECT 1 FROM %q", q.r.m.table) + where + ")"
	err = readQ(q.r.h).QueryRowContext(q.ctx, query, args...).Scan(&found)
	return found, err
}

// bulkScope prüft, ob die Abfrage als Massenänderung taugt, und liefert ihr
// WHERE. Limit und Offset würden still ignoriert — dann träfe die Änderung
// mehr Zeilen als gemeint.
func (q *queryBuilder[T]) bulkScope(op string) (where string, args []any, err error) {
	if q.r.m != nil && q.r.m.kind == kindEventSourced {
		return "", nil, fmt.Errorf("orm: %s auf %s: event-sourced — das Read-Model ändert nur Append", op, q.r.m.name)
	}
	if q.limit > 0 || q.offset > 0 {
		return "", nil, fmt.Errorf("orm: %s auf %s: Limit und Offset gehen nur beim Lesen", op, q.r.m.name)
	}
	if where, args, _, err = q.build(); err != nil {
		return "", nil, err
	}
	_, err = q.r.writeScope(q.ctx)
	return where, args, err
}

func (q *queryBuilder[T]) UpdateSet(sets ...Assignment) (int64, error) {
	if len(sets) == 0 {
		return 0, fmt.Errorf("orm: UpdateSet ohne Zuweisungen")
	}
	where, args, err := q.bulkScope("UpdateSet")
	if err != nil {
		return 0, err
	}
	fields := make([]*field, len(sets))
	for i, s := range sets {
		if fields[i] = q.r.m.fieldByName(s.field); fields[i] == nil {
			return 0, fmt.Errorf("orm: %s: unbekanntes Feld %q in UpdateSet", q.r.m.name, s.field)
		}
	}
	change := func(q *queryBuilder[T]) (int64, error) {
		return q.updateSet(fields, sets, where, args)
	}
	for i, f := range fields {
		// Ziele ohne Fremdschlüssel bleiben bis zum Schreiben gesperrt.
		if q.r.h.db().locksRef(f) && sets[i].value != nil {
			return q.inTx(func(q *queryBuilder[T]) (int64, error) { return q.checked(where, args, change) })
		}
	}
	return q.checked(where, args, change)
}

// checked führt eine Massenänderung aus. Filtert sie nach Suchfeldern, liest und
// prüft sie ihre Treffer vorher, in derselben Transaktion.
func (q *queryBuilder[T]) checked(where string, args []any, change func(*queryBuilder[T]) (int64, error)) (int64, error) {
	probes, err := q.probes()
	if err != nil {
		return 0, err
	}
	if len(probes) == 0 {
		return change(q)
	}
	return q.inTx(func(q *queryBuilder[T]) (int64, error) {
		if err := q.checkHits(probes, where, args); err != nil {
			return 0, err
		}
		return change(q)
	})
}

// inTx führt change auf der laufenden oder einer eigenen Transaktion aus.
func (q *queryBuilder[T]) inTx(change func(*queryBuilder[T]) (int64, error)) (n int64, err error) {
	err = inTransaction(q.ctx, q.r.h, func(h Handle) error {
		bound := *q
		bound.r = &repo[T]{h: h, m: q.r.m}
		n, err = change(&bound)
		return err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

func (q *queryBuilder[T]) updateSet(fields []*field, sets []Assignment, where string, args []any) (int64, error) {
	// Geprüft wird jede Zuweisung einmal und auch dann, wenn keine Zeile passt.
	tenant, _ := tenantFrom(q.ctx)
	parts := make([]setPart, len(sets))
	encrypted := false
	for i, f := range fields {
		var err error
		if parts[i], err = q.assignment(f, q.r.m.cell(tenant, NewID().String()), sets[i].value); err != nil {
			return 0, err
		}
		encrypted = encrypted || f.encrypted
	}
	if err := q.checkSetLimits(fields, parts, where, args); err != nil {
		return 0, err
	}
	for _, f := range q.r.m.updateFields {
		switch {
		case f.version:
			// Sonst überschriebe ein Update mit altem Stand diese Änderung.
			parts = append(parts, setPart{columns: []string{f.column}, increment: true})
		case f.autoUpdate && !slices.Contains(fields, f):
			parts = append(parts, setPart{columns: []string{f.column}, values: []any{nowUTC().Format(timeFormat)}})
		}
	}
	var rules [][]*field
	if q.r.h.db().searchesBoth(q.r.m) || brokenAssignment(fields, sets) {
		rules = q.r.m.lookupRules(fields)
	}
	if len(rules) == 0 {
		return q.writeSet(parts, fields, sets, where, args, encrypted)
	}
	return q.inTx(func(q *queryBuilder[T]) (int64, error) {
		if err := q.checkSetUniques(rules, setChange{fields, sets, parts, where, args}); err != nil {
			return 0, err
		}
		return q.writeSet(parts, fields, sets, where, args, encrypted)
	})
}

// writeSet schreibt die kodierten Zuweisungen auf dem Weg, den das Model braucht.
func (q *queryBuilder[T]) writeSet(parts []setPart, fields []*field, sets []Assignment, where string, args []any,
	encrypted bool) (int64, error) {
	switch {
	case q.r.m.opts.verified:
		return q.updateSealed(parts, fields, sets, where, args)
	case encrypted:
		return q.updateEncrypted(parts, fields, sets, where, args)
	}
	return q.execSet(q.r.h, parts, where, args)
}

// updateEncrypted schreibt zeilenweise: Ciphertext gehört zu genau einer Zeile.
func (q *queryBuilder[T]) updateEncrypted(parts []setPart, fields []*field, sets []Assignment, where string, args []any) (int64, error) {
	tenant, _ := tenantFrom(q.ctx)
	pk := q.r.m.pk.column
	d := q.r.h.db()
	read := fmt.Sprintf("SELECT %q, geo FROM %q%s ORDER BY %q", pk, q.r.m.table, where, pk) + d.dial.forUpdate()
	var total int64
	err := inTransaction(q.ctx, q.r.h, func(h Handle) error {
		return atomically(q.ctx, h, func() error {
			total = 0
			rows, err := queryPairs(q.ctx, h.q(), read, args)
			if err != nil {
				return err
			}
			for _, row := range rows {
				id, geo := row[0], row[1]
				if err := q.encryptFor(parts, fields, sets, q.r.m.cell(tenant, id)); err != nil {
					return err
				}
				one, oneArgs := d.rowScope(q.r.m, tenant.String(), geo, fmt.Sprintf(" WHERE %q = ?", pk), []any{id})
				n, err := q.execSet(h, parts, one, oneArgs)
				if err != nil {
					return err
				}
				total += n
			}
			return nil
		})
	})
	if err != nil {
		return 0, err
	}
	return total, nil
}

// setPart ist eine kodierte Zuweisung; mit Suchindex sind es zwei Spalten.
type setPart struct {
	columns   []string
	values    []any // je Spalte; leer bei increment
	increment bool  // Spalte zählt selbst um eins hoch (Version)
	keys      []any // gesetzt: values hält je Spalte Paare aus Primärschlüssel und Wert
}

// encryptFor kodiert die verschlüsselten Zuweisungen für eine Zeile neu.
func (q *queryBuilder[T]) encryptFor(parts []setPart, fields []*field, sets []Assignment, cell cellRef) (err error) {
	for i, f := range fields {
		if !f.encrypted {
			continue
		}
		if parts[i], err = q.assignment(f, cell, sets[i].value); err != nil {
			return err
		}
	}
	return nil
}

func (q *queryBuilder[T]) execSet(h Handle, parts []setPart, where string, args []any) (int64, error) {
	var cols []string
	var vals []any
	for _, p := range parts {
		for _, c := range p.columns {
			switch {
			case p.increment:
				cols = append(cols, fmt.Sprintf("%q = %q + 1", c, c))
			case p.keys != nil:
				// ELSE gibt PostgreSQL den Typ der Platzhalter vor.
				cols = append(cols, fmt.Sprintf("%q = CASE %q%s ELSE %q END", c, q.r.m.pk.column,
					strings.Repeat(" WHEN ? THEN ?", len(p.keys)), c))
			default:
				cols = append(cols, fmt.Sprintf("%q = ?", c))
			}
		}
		vals = append(vals, p.values...)
	}
	res, err := h.q().ExecContext(q.ctx,
		fmt.Sprintf("UPDATE %q SET %s", q.r.m.table, strings.Join(cols, ", "))+where, append(vals, args...)...)
	if err != nil {
		return 0, constraintErr(err, ErrInvalidReference)
	}
	return res.RowsAffected()
}

// assignment prüft und kodiert eine Zuweisung von UpdateSet.
func (q *queryBuilder[T]) assignment(f *field, cell cellRef, value any) (setPart, error) {
	d := q.r.h.db()
	if f.pk || f.immutable {
		return setPart{}, fmt.Errorf("orm: %s.%s ist unveränderlich", q.r.m.name, f.name)
	}
	if f.version {
		return setPart{}, fmt.Errorf("orm: %s.%s pflegt die Engine", q.r.m.name, f.name)
	}
	v, err := q.assignedValue(f, value)
	if err != nil {
		return setPart{}, err
	}
	one := func(stored any, err error) (setPart, error) {
		return setPart{columns: []string{f.column}, values: []any{stored}}, err
	}
	switch {
	case f.encrypted:
		return q.encryptedAssignment(f, cell, v)
	case !v.IsValid():
		return one(nil, nil)
	case f.json && !v.Type().AssignableTo(f.goType):
		decoded, err := q.jsonValue(f, v)
		if err != nil {
			return setPart{}, err
		}
		return one(encodeField(d, f, cell, decoded))
	case len(f.enum) > 0 && !slices.Contains(f.enum, v.String()):
		return setPart{}, fmt.Errorf("%w: %s.%s = %q", ErrInvalidValue, q.r.m.name, f.name, v.String())
	case f.ref != nil:
		tenant, _ := tenantFrom(q.ctx)
		if err := q.r.checkRef(q.ctx, f, v, tenant); err != nil {
			return setPart{}, err
		}
	}
	return one(encodeField(d, f, cell, v))
}

// encryptedAssignment verschlüsselt für die Zeile cell; mit Suchindex sind es zwei Spalten.
func (q *queryBuilder[T]) encryptedAssignment(f *field, cell cellRef, v reflect.Value) (setPart, error) {
	d := q.r.h.db()
	var stored, index any
	var err error
	if v.IsValid() {
		if stored, err = encodeField(d, f, cell, v); err != nil {
			return setPart{}, err
		}
	}
	if !f.lookup {
		return setPart{columns: []string{f.column}, values: []any{stored}}, nil
	}
	if v.IsValid() {
		if index, err = encodeLookup(d, cell, f, v); err != nil {
			return setPart{}, err
		}
	}
	return setPart{columns: []string{f.column, f.lookupColumn()}, values: []any{stored, index}}, nil
}

// jsonValue liest einen JSON-Text oder einen Wert anderen Typs in den Typ des
// Felds; gespeichert wird so nur, was sich auch wieder lesen lässt.
func (q *queryBuilder[T]) jsonValue(f *field, v reflect.Value) (reflect.Value, error) {
	out, err := decodeJSONValue(f.goType, reflect.Indirect(v))
	if err != nil {
		return out, fmt.Errorf("%w: %s.%s ist kein JSON für %s: %w", ErrInvalidValue, q.r.m.name, f.name, f.goType, err)
	}
	if f.required && out.IsZero() {
		return out, fmt.Errorf("%w: %s.%s", ErrRequiredField, q.r.m.name, f.name)
	}
	return out, nil
}

func decodeJSONValue(t reflect.Type, v reflect.Value) (reflect.Value, error) {
	if v.Type().AssignableTo(t) {
		return v, nil
	}
	text, err := jsonText(v)
	if err != nil {
		return reflect.Value{}, err
	}
	if !json.Valid(text) {
		return reflect.Value{}, errors.New("ungültiges JSON")
	}
	if err := checkMembers("Wert", text); err != nil { // beim Dekodieren fiele der erste weg
		return reflect.Value{}, err
	}
	out := reflect.New(t)
	dec := json.NewDecoder(bytes.NewReader(text))
	dec.UseNumber() // sonst rundete ein any-Ziel große Zahlen
	err = dec.Decode(out.Interface())
	return out.Elem(), err
}

// jsonText: Zeichenketten und Bytes sind schon JSON-Text, alles andere wird dazu.
func jsonText(v reflect.Value) ([]byte, error) {
	var text []byte
	switch {
	case v.Kind() == reflect.String:
		text = []byte(v.String())
	case v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8:
		text = v.Bytes()
	default:
		data, err := json.Marshal(v.Interface())
		if err != nil {
			return nil, err
		}
		return data, checkUnaltered("Wert", data, v)
	}
	if !utf8.Valid(text) { // json.Valid lässt das durch, beim Dekodieren würde es ersetzt
		return nil, errors.New(invalidText)
	}
	return text, nil
}

// assignedValue prüft den Wert gegen das Feld und wandelt ihn auf dessen Typ;
// ein ungültiger reflect.Value heißt NULL.
func (q *queryBuilder[T]) assignedValue(f *field, value any) (reflect.Value, error) {
	fail := func(cause error) (reflect.Value, error) {
		return reflect.Value{}, fmt.Errorf("%w: %s.%s", cause, q.r.m.name, f.name)
	}
	v := reflect.ValueOf(value)
	if !v.IsValid() || v.Kind() == reflect.Pointer && v.IsNil() {
		switch {
		case f.required:
			return fail(ErrRequiredField)
		case f.notNull:
			return fail(ErrInvalidValue)
		}
		return reflect.Value{}, nil
	}
	out, ok := assignValue(f, v)
	if !ok {
		return reflect.Value{}, fmt.Errorf("%w: %s.%s nimmt %s, nicht %T", ErrInvalidValue, q.r.m.name, f.name, f.goType, value)
	}
	// Wie beim Insert: Ein Zeigerfeld ist mit jedem Wert gesetzt.
	if f.required && !f.nullable && out.IsZero() {
		return fail(ErrRequiredField)
	}
	return out, nil
}

// assignValue wandelt v auf den Typ des Felds, nur ohne Verlust. json-Felder
// nehmen wie bisher auch den fertigen Spaltenwert.
func assignValue(f *field, v reflect.Value) (reflect.Value, bool) {
	if f.json {
		return v, true
	}
	v = reflect.Indirect(v)
	t := f.goType
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case v.Type().AssignableTo(t):
		return v.Convert(t), true
	case t == idType && v.Kind() == reflect.String:
		id, err := ParseID(v.String())
		return reflect.ValueOf(id), err == nil
	case isNumber(v.Kind()) && isNumber(t.Kind()):
		return convertNumber(v, t)
	case v.Kind() == t.Kind() && v.Type().ConvertibleTo(t) &&
		(t.Kind() == reflect.String || t.Kind() == reflect.Bool || t.Kind() == reflect.Slice):
		return v.Convert(t), true
	}
	return v, false
}

func isNumber(k reflect.Kind) bool {
	return k >= reflect.Int && k <= reflect.Uint64 || k == reflect.Float32 || k == reflect.Float64
}

// convertNumber gelingt nur, wenn Rückweg und Vorzeichen stimmen.
func convertNumber(v reflect.Value, t reflect.Type) (reflect.Value, bool) {
	out := v.Convert(t)
	negative := func(n reflect.Value) bool { return n.CanInt() && n.Int() < 0 || n.CanFloat() && n.Float() < 0 }
	return out, out.Convert(v.Type()).Equal(v) && negative(out) == negative(v)
}

func (q *queryBuilder[T]) Delete() (int64, error) {
	where, args, err := q.bulkScope("Delete")
	if err != nil {
		return 0, err
	}
	return q.checked(where, args, func(q *queryBuilder[T]) (int64, error) {
		return q.deleteWhere(where, args)
	})
}

func (q *queryBuilder[T]) deleteWhere(where string, args []any) (int64, error) {
	d, m := q.r.h.db(), q.r.m
	if m.sealedRefs || d.enforcesRefs(m) {
		return q.deleteWithRefs(where, args)
	}
	res, err := q.r.h.q().ExecContext(q.ctx, fmt.Sprintf("DELETE FROM %q", m.table)+where, args...)
	if err != nil {
		return 0, constraintErr(err, ErrReferenceInUse)
	}
	return res.RowsAffected()
}

// deleteWithRefs löscht wie Repository.Delete mit den ondelete-Regeln, die
// kein nativer Fremdschlüssel durchsetzt: wo er fehlt oder anders handelt, auf
// Geo-Modellen und bei setnull auf Verified-Zeilen.
func (q *queryBuilder[T]) deleteWithRefs(where string, args []any) (deleted int64, err error) {
	d, m := q.r.h.db(), q.r.m
	tenant, err := q.r.tenantScope(q.ctx)
	if err != nil {
		return 0, err
	}
	err = allOrNothing(q.ctx, q.r.h, func(h Handle) error {
		deleted = 0 // die Tx kann wiederholt werden
		// Gesperrt gelesen gilt der Filter bis zum Löschen.
		keys, err := d.lockKeys(q.ctx, h, m, where, args)
		if err != nil || len(keys) == 0 {
			return err
		}
		ids := firsts(keys)
		levels, err := d.beforeDelete(q.ctx, h, m, ids, tenant)
		if err != nil {
			return err
		}
		if deleted, err = d.deleteKeys(q.ctx, h, m, tenant, keys); err != nil {
			return err
		}
		return d.afterDelete(q.ctx, h, levels)
	})
	return deleted, err
}
