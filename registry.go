package orm

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// onDelete-Verhalten einer Referenz.
type onDelete int

const (
	odRestrict onDelete = iota
	odCascade
	odSetNull
)

func (o onDelete) sql() string {
	switch o {
	case odCascade:
		return "CASCADE"
	case odSetNull:
		return "SET NULL"
	default:
		return "RESTRICT"
	}
}

// field ist der kompilierte Plan für ein persistiertes Struct-Feld.
type field struct {
	model    string // Name des Models, für Fehlermeldungen
	name     string // Go-Feldname
	column   string // Spaltenname
	index    []int  // reflect-Indexpfad
	goType   reflect.Type
	nullable bool // Pointer-Typ ⇒ NULL erlaubt
	jsonSkip bool // encoding/json lässt das Feld aus: json:"-" oder gleich benannt wie ein anderes
	notNull  bool // Spalte ist NOT NULL (CRUD): der Zero-Value wird gespeichert, nicht NULL

	pk         bool
	indexed    bool
	prefix     bool // Index für die Suche nach Wortanfang
	unique     bool
	json       bool
	version    bool
	autoCreate bool
	autoUpdate bool
	immutable  bool
	required   bool
	deprecated bool
	encrypted  bool
	lookup     bool // encrypted + deterministische Index-Spalte (lookup.go)
	enum       []string
	defaultVal string
	hasDefault bool
	defaultGo  reflect.Value // defaultVal im Typ des Feldes, bei Zeigern im Zieltyp

	refModel string // Go-Struct-Name des Ziel-Models ("" = keine Referenz)
	refOn    onDelete
	ref      *model // aufgelöst in resolve()

	// Aus dem Katalog (loadForeignKeys): der vorhandene Fremdschlüssel und was er tut.
	hasFK  bool
	fkRule onDelete

	// Vorgebaute Prüf-Statements (resolve): Referenz-Existenz und
	// restrict-Vorprüfung — nie im Hot Path zusammensetzen.
	refSQL      string
	restrictSQL string

	// dk: die Kodierungsart, EINMAL beim Registrieren bestimmt — der
	// Hot Path macht nur noch einen Integer-Switch statt pro Zeile per
	// Interface-Boxing den Typ zu erraten.
	dk decKind
}

// model ist der kompilierte Plan eines registrierten Models.
type model struct {
	goType  reflect.Type
	name    string // Go-Struct-Name
	table   string
	kind    modelKind
	opts    modelOptions
	fields  []*field
	pk      *field
	version *field
	es      *esInfo // nur bei kindEventSourced
	// referencedBy: Modelle, die per ref auf dieses Model zeigen (für restrict-Prüfung).
	referencedBy []*model
	// indexClash: Indexnamen, die schon einer anderen Tabelle gehören.
	indexClash map[string]bool

	// sqlc: die SQL-Gerüste eines Models werden EINMAL bei resolve gebaut
	// (?-Platzhalter-Form; das Dialekt-Rebinding läuft weiter in dialq) —
	// im Hot Path nur noch Lookup statt fmt.Sprintf pro Aufruf.
	sqlc struct {
		returned     []*field // Spalten in returning-Reihenfolge
		onInsert     []*field // Vorgabe und autocreate: gelten nur beim Anlegen
		upsertArgs   []int    // Werte, die upsert für eine vorhandene Zeile eigens braucht
		selectList   string
		insert       string
		rows         insertPlan // zu insert, für viele Zeilen
		getByPK      string
		update       string
		upsert       string
		upsertUpdate string // Upsert-Schritt 1 auf Geo-Modellen (ohne Versionsbedingung)
		returning    string // liefert nach einem Upsert die neue Version ("" ohne version-Feld)
		deleteByPK   string
	}
	// textKeys: je Index die Felder mit begrenzter Länge (limits.go).
	textKeys [][]*field

	// updateFields: die Nicht-pk-/Nicht-immutable-Felder in SET-Reihenfolge.
	updateFields []*field
	hasEncrypted bool
	pkPos        int // Stelle von pk in fields

	// lookups: die encrypted,lookup-Felder (Index-Spalten in Schreibreihenfolge);
	// updateLookups: davon die in Updates beschreibbaren (Feld nicht immutable).
	lookups       []*field
	updateLookups []*field

	selfRefs []*field // Verweise auf das eigene Model

	macCols []macCol // vom Verifizierungshash erfasst (nur Verified)
	forms   formState
	// engineRefs: Löschen braucht Regeln, die kein Fremdschlüssel durchsetzt.
	engineRefs bool
	// sealedRefs: Löschen leert über setnull Verweise in Verified-Zeilen.
	sealedRefs bool
}

func (m *model) tenanted() bool { return !m.opts.tenantFree }

// checksReads: gelesene Zeilen werden geprüft.
func (m *model) checksReads() bool { return m.opts.verified && !m.opts.sealOnly }

// readColumns sind die Spalten, die eine gelesene Zeile braucht: die Felder,
// bei Verified auch die Suchindex-Spalten und row_mac.
func (m *model) readColumns() []string {
	var cols []string
	if !m.opts.verified {
		for _, f := range m.fields {
			cols = append(cols, f.column)
		}
		return cols
	}
	for _, c := range m.macCols {
		cols = append(cols, c.name)
	}
	return append(cols, rowMACColumn)
}

// selectWidth ist die Spaltenzahl von selectList.
func (m *model) selectWidth() int {
	switch {
	case m.kind == kindEventSourced:
		return len(m.fields) + 2 // id, aggregate_seq
	case m.opts.verified:
		return len(m.macCols) + 1 // row_mac
	}
	return len(m.fields)
}

// pkColumn liefert die Primärschlüssel-Spalte — bei ES-Modellen die
// implizite "id" des Read-Models.
func (m *model) pkColumn() string {
	if m.kind == kindEventSourced {
		return "id"
	}
	return m.pk.column
}

func (m *model) fieldByName(name string) *field {
	for _, f := range m.fields {
		if f.name == name {
			return f
		}
	}
	return nil
}

func (m *model) fieldByColumn(column string) *field {
	for _, f := range m.fields {
		if f.column == column {
			return f
		}
	}
	return nil
}

type registry struct {
	models  map[reflect.Type]*model
	byName  map[string]*model
	ordered []*model // Registrierungsreihenfolge
	errs    []error

	resolved int // so viele Modelle hat resolve aufgelöst
}

func newRegistry() *registry {
	return &registry{
		models: map[reflect.Type]*model{},
		byName: map[string]*model{},
	}
}

func (r *registry) errf(format string, args ...any) {
	r.errs = append(r.errs, fmt.Errorf("orm: "+format, args...))
}

var (
	timeType = reflect.TypeOf(time.Time{})
	idType   = reflect.TypeOf(ID{})
)

// register kompiliert das Struct T zu einem Model-Plan.
func register(r *registry, t reflect.Type, mode ModelMode, opts ...ModelOption) {
	if t.Kind() != reflect.Struct {
		r.errf("Register[%s]: Model muss ein Struct sein", t)
		return
	}
	if _, dup := r.models[t]; dup {
		r.errf("Register[%s]: doppelt registriert", t.Name())
		return
	}

	mo := modelOptions{snapshotKeepLast: 2}
	for _, o := range opts {
		o(&mo)
	}

	m := &model{
		goType: t,
		name:   t.Name(),
		table:  snakeCase(t.Name()),
		kind:   mode.kind,
		opts:   mo,
	}

	dropped := droppedByJSON(t)
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if sf.Anonymous || !sf.IsExported() {
			r.checkUnsaved(m, sf)
			continue
		}
		tag := sf.Tag.Get("orm")
		if tag == "-" {
			continue
		}
		f, err := parseField(sf, tag)
		if err != nil {
			r.errf("%s.%s: %v", m.name, sf.Name, err)
			continue
		}
		if f.json {
			r.checkJSONSecrets(m, sf)
		}
		f.model = m.name
		m.fields = append(m.fields, f)
		if f.pk {
			if m.pk != nil {
				r.errf("%s: mehr als ein pk-Feld", m.name)
			}
			m.pk = f
			m.pkPos = len(m.fields) - 1
		}
		m.hasEncrypted = m.hasEncrypted || f.encrypted
		if f.version {
			if m.version != nil {
				r.errf("%s: mehr als ein version-Feld", m.name)
			}
			m.version = f
		}
		f.jsonSkip = sf.Tag.Get("json") == "-" || dropped[i]
		f.notNull = mode.kind == kindCRUD && !f.nullable
	}
	if other := r.byTable(m.table); other != nil {
		r.errf("%s: Tabelle %q gehört schon zu Model %s", m.name, m.table, other.name)
	}

	if mode.kind == kindEventSourced {
		if err := compileES(m, t, mo.events); err != nil {
			r.errf("%s: %v", m.name, err)
		}
	} else if m.pk == nil {
		r.errf("%s: kein pk-Feld deklariert", m.name)
	} else if m.pk.goType != idType {
		r.errf("%s: pk-Feld muss orm.ID sein", m.name)
	}

	r.checkColumns(m)
	r.checkRules(m, "Unique", mo.uniques)
	r.checkRules(m, "Index", mo.indexes)

	if mo.verified {
		r.checkVerifiable(m)
		m.macCols = compileMACCols(m.fields)
	}

	r.models[t] = m
	r.byName[m.name] = m
	r.ordered = append(r.ordered, m)
}

func (r *registry) checkVerifiable(m *model) {
	if m.kind == kindEventSourced {
		r.errf("%s: orm.Verified geht nur auf CRUD-Modellen", m.name)
	}
	if m.fieldByColumn(rowMACColumn) != nil {
		r.errf("%s: die Spalte %q gehört bei orm.Verified der Engine", m.name, rowMACColumn)
	}
}

var (
	aggregateType = reflect.TypeOf(Aggregate{})
	applierType   = reflect.TypeOf((*applier)(nil)).Elem()
)

// compileES validiert ein EventSourced-Model und kompiliert die Event-Deklarationen.
func compileES(m *model, t reflect.Type, decls []EventDecl) error {
	var aggIdx []int
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if sf.Anonymous && sf.Type == aggregateType {
			aggIdx = sf.Index
			break
		}
	}
	if aggIdx == nil {
		return fmt.Errorf("EventSourced-Model muss orm.Aggregate einbetten")
	}
	if !reflect.PointerTo(t).Implements(applierType) {
		return fmt.Errorf("Apply(orm.Event) error fehlt (Pointer-Receiver)")
	}
	if m.pk != nil {
		return fmt.Errorf("pk-Tag nicht erlaubt — die ID kommt aus orm.Aggregate")
	}
	if len(decls) == 0 {
		return fmt.Errorf("orm.Events(orm.E[...](...), …) fehlt")
	}
	for _, f := range m.fields {
		if f.column == "id" || f.column == "aggregate_seq" {
			return fmt.Errorf("das Feld %s kollidiert mit der impliziten Read-Model-Spalte %q", f.name, f.column)
		}
	}
	es := &esInfo{
		aggIdx: aggIdx,
		byType: map[reflect.Type]*eventDecl{},
		byName: map[string]*eventDecl{},
	}
	for _, d := range decls {
		if d.name == "" {
			return fmt.Errorf("Event ohne Namen deklariert")
		}
		if d.payload.Kind() != reflect.Struct {
			return fmt.Errorf("Event %q: Payload %s muss ein Struct sein", d.name, d.payload)
		}
		if d.version < 1 {
			return fmt.Errorf("Event %q: Version muss ≥ 1 sein", d.name)
		}
		if path := secretField(d.payload, map[reflect.Type]bool{}); path != "" {
			return fmt.Errorf("Event %q: %s ist encrypted oder lookup, Payloads stehen aber im Klartext im Event-Log — "+
				`Geheimnis aus dem Payload nehmen oder mit json:"-" ausschließen`, d.name, path)
		}
		if _, dup := es.byName[d.name]; dup {
			return fmt.Errorf("Event %q doppelt deklariert", d.name)
		}
		if _, dup := es.byType[d.payload]; dup {
			return fmt.Errorf("Payload-Typ %s doppelt deklariert", d.payload)
		}
		dd := &eventDecl{name: d.name, version: d.version, goType: d.payload}
		es.decls = append(es.decls, dd)
		es.byName[d.name] = dd
		es.byType[d.payload] = dd
	}
	m.es = es

	// Append-Statements einmalig bauen.
	ev := m.table + "_events" // esEventsTable ist hier noch nicht nutzbar (Zyklus vermeiden)
	tenantCol := "''"
	if m.tenanted() {
		tenantCol = "tenant_id"
	}
	es.sqlTop = fmt.Sprintf(`SELECT aggregate_seq, geo, %s, event_id FROM %q WHERE aggregate_id = ?`, tenantCol, ev)
	es.sqlLastSeq = fmt.Sprintf(`SELECT COALESCE(MAX(seq), 0) FROM %q WHERE `, ev)
	cols, kinds := logColumns(m)
	es.rows = insertPlan{table: ev, cols: append(cols, "seq"), kinds: append(kinds, kInt)}
	es.sqlInsert = es.rows.one()
	return nil
}

func parseField(sf reflect.StructField, tag string) (*field, error) {
	f := &field{
		name:   sf.Name,
		column: snakeCase(sf.Name),
		index:  sf.Index,
		goType: sf.Type,
	}
	if sf.Type.Kind() == reflect.Pointer {
		f.nullable = true
	}

	if tag != "" {
		for _, part := range strings.Split(tag, ",") {
			key, val, hasVal := strings.Cut(part, "=")
			key = strings.TrimSpace(key)
			switch key {
			case "pk":
				f.pk, f.immutable = true, true
			case "index":
				f.indexed = true
			case "unique":
				f.unique = true
			case "prefix":
				f.prefix = true
			case "json":
				f.json = true
			case "version":
				f.version = true
			case "autocreate":
				f.autoCreate = true
			case "autoupdate":
				f.autoUpdate = true
			case "immutable":
				f.immutable = true
			case "required":
				f.required = true
			case "deprecated":
				f.deprecated = true
			case "enum":
				if !hasVal || val == "" {
					return nil, fmt.Errorf("enum ohne Wertemenge")
				}
				f.enum = strings.Split(val, "|")
			case "default":
				if !hasVal {
					return nil, fmt.Errorf("default ohne Wert")
				}
				f.defaultVal, f.hasDefault = val, true
			case "ref":
				if !hasVal || val == "" {
					return nil, fmt.Errorf("ref ohne Ziel-Model")
				}
				f.refModel = val
			case "ondelete":
				switch val {
				case "restrict":
					f.refOn = odRestrict
				case "cascade":
					f.refOn = odCascade
				case "setnull":
					f.refOn = odSetNull
				default:
					return nil, fmt.Errorf("unbekanntes ondelete %q", val)
				}
			case "encrypted":
				f.encrypted = true
			case "lookup":
				f.lookup = true
			default:
				return nil, fmt.Errorf("unbekanntes Tag %q", key)
			}
		}
	}

	if f.required && f.hasDefault {
		return nil, fmt.Errorf("required und default sind nicht kombinierbar")
	}
	if f.hasDefault {
		v, err := parseDefault(f.goType, f.defaultVal)
		if err != nil {
			return nil, err
		}
		f.defaultGo = v
	}
	if f.enum != nil {
		base := f.goType
		if base.Kind() == reflect.Pointer {
			base = base.Elem()
		}
		if base.Kind() != reflect.String {
			return nil, fmt.Errorf("enum nur auf String-Feldern")
		}
	}
	if f.version {
		switch f.goType.Kind() {
		case reflect.Int, reflect.Int32, reflect.Int64:
		default:
			return nil, fmt.Errorf("version-Feld muss ein Integer sein")
		}
	}
	if (f.autoCreate || f.autoUpdate) && f.goType != timeType {
		return nil, fmt.Errorf("autocreate/autoupdate nur auf time.Time")
	}
	if f.refModel != "" {
		base := f.goType
		if base.Kind() == reflect.Pointer {
			base = base.Elem()
		}
		if base != idType {
			return nil, fmt.Errorf("ref-Feld muss orm.ID oder *orm.ID sein")
		}
	}
	if f.lookup && !f.encrypted {
		return nil, fmt.Errorf("lookup setzt encrypted voraus (Blind-Index einer verschlüsselten Spalte)")
	}
	if f.encrypted {
		if f.pk || f.indexed || f.json || f.version || f.hasDefault || len(f.enum) > 0 || f.refModel != "" {
			return nil, fmt.Errorf("encrypted ist nicht kombinierbar mit pk/index/json/version/default/enum/ref (Ciphertext ist nicht vergleichbar)")
		}
		if f.unique && !f.lookup {
			return nil, fmt.Errorf("unique auf encrypted braucht lookup (Eindeutigkeit läuft über die Index-Spalte)")
		}
		base := f.goType
		if base.Kind() == reflect.Pointer {
			base = base.Elem()
		}
		isBytes := base.Kind() == reflect.Slice && base.Elem().Kind() == reflect.Uint8
		if base.Kind() != reflect.String && !isBytes {
			return nil, fmt.Errorf("encrypted nur auf string- oder []byte-Feldern")
		}
		if f.lookup && base.Kind() != reflect.String {
			return nil, fmt.Errorf("lookup nur auf string-Feldern (normalisierter Gleichheits-Index)")
		}
	}
	if f.prefix && !f.isText() {
		return nil, fmt.Errorf("prefix nur auf string-Feldern ohne encrypted und json")
	}
	f.dk = decKindOf(f)
	return f, nil
}

// isText: die Spalte trägt den Text des Feldes selbst.
func (f *field) isText() bool {
	base := f.goType
	if base.Kind() == reflect.Pointer {
		base = base.Elem()
	}
	return base.Kind() == reflect.String && !f.json && !f.encrypted
}

// resolve löst Referenzen auf und validiert modellübergreifende Regeln.
// Läuft bei Migrate, nachdem alle Register-Aufrufe erfolgt sind.
func (r *registry) resolve() error {
	if len(r.errs) > 0 {
		return joinErrs(r.errs)
	}
	// Migrate darf mehrmals laufen. Ab dem ersten Mal lesen andere Goroutinen die
	// Modelle, sie ändern sich dann nicht mehr.
	if r.resolved == len(r.ordered) {
		return nil
	}
	if r.checkNames(); len(r.errs) > 0 {
		return joinErrs(r.errs)
	}
	var errs []error
	for _, m := range r.ordered {
		m.referencedBy = nil
	}
	for _, m := range r.ordered {
		for _, f := range m.fields {
			if f.refModel == "" {
				continue
			}
			target, ok := r.byName[f.refModel]
			if !ok {
				errs = append(errs, fmt.Errorf("orm: %s.%s: ref-Ziel %q ist nicht registriert", m.name, f.name, f.refModel))
				continue
			}
			if !m.tenanted() && target.tenanted() {
				errs = append(errs, fmt.Errorf("orm: %s.%s: TenantFree-Model darf nicht auf tenant-gebundenes Model %q verweisen", m.name, f.name, f.refModel))
				continue
			}
			if f.refOn == odSetNull && !f.nullable {
				errs = append(errs, fmt.Errorf("orm: %s.%s: ondelete=setnull erfordert ein Pointer-Feld", m.name, f.name))
				continue
			}
			f.ref = target
			target.referencedBy = append(target.referencedBy, m)
			// Prüf-Statements einmalig bauen (Hot-Path: nur noch Lookup).
			f.refSQL = fmt.Sprintf("SELECT 1 FROM %q WHERE %q = ?", target.table, target.pkColumn())
			if target.tenanted() {
				f.refSQL += ` AND tenant_id = ?`
			}
			f.restrictSQL = fmt.Sprintf("SELECT 1 FROM %q WHERE %q", m.table, f.column)
		}
	}
	if len(errs) > 0 {
		return joinErrs(errs)
	}
	r.markSealedRefs()
	r.markEngineRefs() // bis loadForeignKeys gilt: kein Fremdschlüssel bekannt
	r.markIndexClashes()
	for _, m := range r.ordered {
		m.buildSQL()
		m.textKeys = textKeys(m)
	}
	r.resolved = len(r.ordered)
	return nil
}

// markSealedRefs: bei welchen Modellen trifft das Löschen über setnull —
// direkt oder über Kaskaden — ein Verified-Model?
func (r *registry) markSealedRefs() {
	for _, m := range r.ordered {
		m.sealedRefs = false
	}
	for changed := true; changed; {
		changed = false
		for _, m := range r.ordered {
			for _, f := range m.fields {
				nulls := f.refOn == odSetNull && m.opts.verified
				cascades := f.refOn == odCascade && m.sealedRefs
				if f.ref != nil && !f.ref.sealedRefs && (nulls || cascades) {
					f.ref.sealedRefs, changed = true, true
				}
			}
		}
	}
}

// buildSQL baut die SQL-Gerüste eines Models genau einmal (bei resolve).
// Spalten- und Werte-Reihenfolge sind der Vertrag zwischen diesem Cache
// und prepareWrite: Felder in Deklarationsreihenfolge, dann die
// Lookup-Index-Spalten, dann tenant_id (falls tenant-gebunden), geo,
// geo_replicas (falls GeoFlexible), zuletzt row_mac (falls Verified).
func (m *model) buildSQL() {
	cols := make([]string, len(m.fields))
	for i, f := range m.fields {
		cols[i] = f.column
	}
	m.lookups, m.updateLookups, m.selfRefs = nil, nil, nil
	for _, f := range m.fields {
		if f.ref == m {
			m.selfRefs = append(m.selfRefs, f)
		}
		if f.lookup {
			m.lookups = append(m.lookups, f)
			if !f.pk && !f.immutable {
				m.updateLookups = append(m.updateLookups, f)
			}
		}
	}
	if m.kind == kindEventSourced {
		// ES-Read-Models: nur der Query-Pfad läuft hierüber.
		m.sqlc.selectList = quoteAll(cols...) + `, "id", "aggregate_seq"`
		return
	}
	m.sqlc.selectList = quoteAll(m.readColumns()...)

	rows := insertPlan{table: m.table}
	insertColumn := func(name string, kind colKind) {
		rows.cols, rows.kinds = append(rows.cols, name), append(rows.kinds, kind)
	}
	for _, f := range m.fields {
		insertColumn(f.column, colKindOf(f))
	}
	for _, f := range m.lookups {
		insertColumn(f.lookupColumn(), kBlob)
	}
	if m.tenanted() {
		insertColumn("tenant_id", kText)
	}
	insertColumn("geo", kText)
	if m.opts.geoMode == geoFlexible {
		insertColumn("geo_replicas", kText)
	}
	if m.opts.verified {
		insertColumn(rowMACColumn, kBlob)
	}
	m.sqlc.rows, m.sqlc.insert = rows, rows.one()

	g := fmt.Sprintf("SELECT %s FROM %q WHERE %q = ?", m.sqlc.selectList, m.table, m.pk.column)
	if m.tenanted() {
		g += ` AND tenant_id = ?`
	}
	m.sqlc.getByPK = g

	var sets, upserts, upsertSets []string
	m.updateFields = nil
	m.buildReturning()
	for i, f := range m.fields {
		if f.pk || f.immutable {
			continue
		}
		m.updateFields = append(m.updateFields, f)
		sets = append(sets, fmt.Sprintf("%q = ?", f.column))
		if f.version {
			// Die Version zählt die Datenbank: das übergebene Objekt kann veraltet sein.
			next := fmt.Sprintf("%q = %q.%q + 1", f.column, m.table, f.column)
			upserts, upsertSets = append(upserts, next), append(upsertSets, next)
			continue
		}
		value := "?"
		if slices.Contains(m.sqlc.onInsert, f) && f.emptyIsUnset() {
			value = fmt.Sprintf("COALESCE(NULLIF(?, ''), %q.%q)", m.table, f.column)
		}
		if slices.Contains(m.sqlc.onInsert, f) {
			// excluded trüge die Vorgabe: eine vorhandene Zeile bekommt den übergebenen Wert.
			upserts = append(upserts, fmt.Sprintf("%q = %s", f.column, value))
			m.sqlc.upsertArgs = append(m.sqlc.upsertArgs, i)
		} else {
			upserts = append(upserts, fmt.Sprintf("%q = excluded.%q", f.column, f.column))
		}
		upsertSets = append(upsertSets, fmt.Sprintf("%q = %s", f.column, value))
	}
	for _, f := range m.updateLookups {
		lc := f.lookupColumn()
		sets = append(sets, fmt.Sprintf("%q = ?", lc))
		upsertSets = append(upsertSets, fmt.Sprintf("%q = ?", lc))
		upserts = append(upserts, fmt.Sprintf("%q = excluded.%q", lc, lc))
	}
	if m.opts.verified {
		set := fmt.Sprintf("%q = ?", rowMACColumn)
		sets = append(sets, set)
		if len(upsertSets) > 0 {
			upsertSets = append(upsertSets, set)
		}
	}
	u := fmt.Sprintf("UPDATE %q SET %s WHERE %q = ?", m.table, strings.Join(sets, ", "), m.pk.column)
	if m.tenanted() {
		u += ` AND tenant_id = ?`
	}
	if m.version != nil {
		u += fmt.Sprintf(" AND %q = ?", m.version.column)
	}
	m.sqlc.update = u

	if len(upserts) == 0 {
		upserts = []string{fmt.Sprintf("%q = excluded.%q", m.pk.column, m.pk.column)}
	}
	m.sqlc.upsert = m.sqlc.insert + fmt.Sprintf(" ON CONFLICT (%q) DO UPDATE SET %s",
		m.pk.column, strings.Join(upserts, ", "))
	if m.tenanted() {
		// Die ID einer Zeile eines anderen Tenants darf sie nicht überschreiben.
		m.sqlc.upsert += fmt.Sprintf(` WHERE %q."tenant_id" = excluded."tenant_id"`, m.table)
	}
	// Zweistufiger Upsert (Geo-Modelle): ON CONFLICT bräuchte auf
	// partitionierten Tabellen (pk, geo) als Ziel und legte einen
	// umgezogenen Datensatz unter altem Context-Geo doppelt an. Deshalb
	// UPDATE nach pk (über alle Partitionen), bei 0 Zeilen INSERT —
	// ohne Versionsbedingung, wie der native Upsert.
	if len(upsertSets) > 0 {
		uu := fmt.Sprintf("UPDATE %q SET %s WHERE %q = ?", m.table, strings.Join(upsertSets, ", "), m.pk.column)
		if m.tenanted() {
			uu += ` AND tenant_id = ?`
		}
		m.sqlc.upsertUpdate = uu
	}

	dq := fmt.Sprintf("DELETE FROM %q WHERE %q = ?", m.table, m.pk.column)
	if m.tenanted() {
		dq += ` AND tenant_id = ?`
	}
	m.sqlc.deleteByPK = dq
}

// emptyIsUnset: Leer heißt hier nicht angegeben, eine vorhandene Zeile behält ihren
// Wert. Das gilt für den Anlagezeitpunkt und für ein enum, dessen Menge "" nicht hat.
func (f *field) emptyIsUnset() bool {
	return f.autoCreate || len(f.enum) > 0 && !slices.Contains(f.enum, "")
}

// buildReturning: Version und Vorgabefelder liest Upsert aus der gespeicherten Zeile zurück.
func (m *model) buildReturning() {
	m.sqlc.onInsert, m.sqlc.returned, m.sqlc.upsertArgs, m.sqlc.returning = nil, nil, nil, ""
	var cols []string
	for _, f := range m.fields {
		onInsert := !f.version && !f.autoUpdate && (f.autoCreate || f.hasDefault && !f.nullable)
		if onInsert {
			m.sqlc.onInsert = append(m.sqlc.onInsert, f)
		}
		if onInsert || f.version {
			m.sqlc.returned = append(m.sqlc.returned, f)
			cols = append(cols, f.column)
		}
	}
	if len(cols) > 0 {
		m.sqlc.returning = " RETURNING " + quoteAll(cols...)
	}
}

// sortedByDeps liefert die Modelle topologisch sortiert (Referenzziele zuerst),
// damit FK-DDL in gültiger Reihenfolge ausgeführt werden kann.
func (r *registry) sortedByDeps() ([]*model, error) {
	state := map[*model]int{} // 0 offen, 1 in Arbeit, 2 fertig
	var out []*model
	var visit func(m *model) error
	visit = func(m *model) error {
		switch state[m] {
		case 1:
			return fmt.Errorf("orm: zyklische Referenzen um Model %s", m.name)
		case 2:
			return nil
		}
		state[m] = 1
		for _, f := range m.fields {
			if f.ref != nil && f.ref != m {
				if err := visit(f.ref); err != nil {
					return err
				}
			}
		}
		state[m] = 2
		out = append(out, m)
		return nil
	}
	for _, m := range r.ordered {
		if err := visit(m); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// checksum liefert einen stabilen Hash über alle Modell-Deklarationen
// (Drift-Erkennung laut doc/ROADMAP.md).
func (r *registry) checksum() string {
	var lines []string
	for _, m := range r.ordered {
		var b strings.Builder
		fmt.Fprintf(&b, "%s|table=%s|kind=%d|tenantfree=%t|geo=%d", m.name, m.table, m.kind, m.opts.tenantFree, m.opts.geoMode)
		for _, u := range m.opts.uniques {
			fmt.Fprintf(&b, "|unique=%s", strings.Join(u, "+"))
		}
		for _, ix := range m.opts.indexes {
			fmt.Fprintf(&b, "|index=%s", strings.Join(ix, "+"))
		}
		for _, f := range m.fields {
			fmt.Fprintf(&b, "|f:%s:%s:%s:pk=%t:null=%t:json=%t:enum=%s:def=%s:ref=%s:od=%d:dep=%t:enc=%t",
				f.name, f.column, f.goType.String(), f.pk, f.nullable, f.json,
				strings.Join(f.enum, "|"), f.defaultVal, f.refModel, f.refOn, f.deprecated, f.encrypted)
			if f.lookup {
				// Bewusst nur als Suffix bei gesetztem Flag: Checksummen
				// bestehender Modelle ohne lookup bleiben unverändert.
				b.WriteString(":lookup")
			}
		}
		if m.opts.verified {
			// Wie bei lookup nur gesetzt; SealOnly ändert die Checksumme nicht.
			b.WriteString("|verified")
		}
		lines = append(lines, b.String())
	}
	sort.Strings(lines)
	sum := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	return hex.EncodeToString(sum[:])
}

func (r *registry) byTable(table string) *model {
	for _, m := range r.ordered {
		if m.table == table {
			return m
		}
	}
	return nil
}

// parseDefault wandelt den Text eines default-Tags in den Typ des Feldes.
func parseDefault(t reflect.Type, text string) (reflect.Value, error) {
	v := reflect.New(t).Elem()
	var err error
	switch t.Kind() {
	case reflect.String:
		v.SetString(text)
	case reflect.Bool:
		var b bool
		b, err = strconv.ParseBool(text)
		v.SetBool(b)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		var n int64
		n, err = strconv.ParseInt(text, 10, t.Bits())
		v.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		var n uint64
		n, err = strconv.ParseUint(text, 10, t.Bits())
		v.SetUint(n)
	case reflect.Float32, reflect.Float64:
		var n float64
		n, err = strconv.ParseFloat(text, t.Bits())
		v.SetFloat(n)
	case reflect.Pointer: // wirkt nur als Spaltendefault, nil bleibt NULL
		if t.Elem() == timeType {
			return reflect.Value{}, checkTimeDefault(text)
		}
		switch t.Elem().Kind() {
		case reflect.Struct, reflect.Array, reflect.Slice, reflect.Map:
			return reflect.Value{}, nil // ID, JSON: der Text gilt wie geschrieben
		}
		return parseDefault(t.Elem(), text)
	default:
		return v, fmt.Errorf("default geht nur auf String-, Zahl- und Bool-Feldern")
	}
	if err != nil {
		return v, fmt.Errorf("default %q passt nicht zu %s", text, t)
	}
	if problem := unstorable(v); problem != "" {
		return v, fmt.Errorf("%w: default %q: %s", ErrInvalidValue, text, problem)
	}
	return v, nil
}

// yearOutside: ein Jahr mit Vorzeichen oder mehr als vier Stellen liest niemand zurück.
var yearOutside = regexp.MustCompile(`^([+-]|\d{5,}-)`)

// checkTimeDefault: der Text eines Zeit-Defaults steht wie geschrieben in der Spalte.
func checkTimeDefault(text string) error {
	at, err := time.Parse(time.RFC3339Nano, text)
	if yearOutside.MatchString(text) || err == nil && unstorable(reflect.ValueOf(at)) != "" {
		return fmt.Errorf("%w: default %q: das Jahr (UTC) liegt nicht zwischen 0 und 9999", ErrInvalidValue, text)
	}
	return nil
}

func joinErrs(errs []error) error {
	msgs := make([]string, len(errs))
	for i, e := range errs {
		msgs[i] = e.Error()
	}
	return fmt.Errorf("%s", strings.Join(msgs, "; "))
}

// snakeCase wandelt Go-Namen in Spalten-/Tabellennamen um und behandelt
// Akronym-Läufe: "APIKey" → "api_key", "ProjectID" → "project_id".
func snakeCase(s string) string {
	runes := []rune(s)
	var b strings.Builder
	for i, r := range runes {
		if unicode.IsUpper(r) {
			prevLower := i > 0 && (unicode.IsLower(runes[i-1]) || unicode.IsDigit(runes[i-1]))
			nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
			if i > 0 && (prevLower || (unicode.IsUpper(runes[i-1]) && nextLower)) {
				b.WriteByte('_')
			}
			b.WriteRune(unicode.ToLower(r))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}
