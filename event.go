package orm

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Event ist das dekodierte Ereignis, das an Apply übergeben wird.
type Event struct {
	Type    string // Kurzname laut Deklaration, z. B. "zone.created"
	Version int    // Payload-Schema-Version (nach Upcasting die deklarierte)
	Time    time.Time
	Seq     int64 // Aggregat-Sequenz dieses Events
	Payload any
}

// applier ist die einzige Pflichtfunktion eines ES-Models.
type applier interface{ Apply(Event) error }

// CloudEvent ist der CloudEvents-1.0-Envelope eines gespeicherten Events.
// Er wird beim Lesen aus den Spalten rekonstruiert — CloudEvents ist
// Austauschformat, nicht Speicherformat.
type CloudEvent struct {
	SpecVersion     string
	ID              string
	Source          string
	Type            string // voller Typ inkl. Version, z. B. "….zone.created.v1"
	Subject         string // Aggregat-ID
	Time            time.Time
	DataContentType string
	Data            []byte // Payload-JSON in der gespeicherten Version

	// Extension-Attribute:
	Tenant       ID
	Geo          string
	Sequence     int64 // je Geo monotone Log-Sequenz
	AggregateSeq int64
}

// Position ist das Konsistenz-Token eines Appends: ein Cursor-Vektor mit
// einer Sequenz je Geo. Es gibt keine Totalordnung über Regionen.
type Position struct {
	seqs map[string]int64
	// projected: die Read-Model-Zeile wurde in derselben Transaktion wie
	// die Events geschrieben — WaitFor muss nicht auf den Worker warten.
	projected bool
}

// StreamOption konfiguriert Stream und Watch.
type StreamOption func(*streamOpts)

type streamOpts struct{ from Position }

// From startet einen Strom nach der angegebenen Position.
func From(pos Position) StreamOption {
	return func(o *streamOpts) { o.from = pos }
}

// --- Event-Deklaration ---

// EventDecl deklariert ein Event eines ES-Models (orm.E).
type EventDecl struct {
	name    string
	version int
	payload reflect.Type
}

// EventOption konfiguriert eine Event-Deklaration.
type EventOption func(*EventDecl)

// V setzt die Schema-Version eines Events (Default 1).
func V(n int) EventOption {
	return func(e *EventDecl) { e.version = n }
}

// E deklariert ein Event mit Payload-Typ P und Kurznamen wie "zone.created".
func E[P any](name string, opts ...EventOption) EventDecl {
	d := EventDecl{name: name, version: 1, payload: reflect.TypeFor[P]()}
	for _, o := range opts {
		o(&d)
	}
	return d
}

// Events deklariert die Events eines ES-Models bei der Registrierung.
func Events(decls ...EventDecl) ModelOption {
	return func(m *modelOptions) { m.events = append(m.events, decls...) }
}

// eventDecl ist die kompilierte Event-Deklaration.
type eventDecl struct {
	name    string
	version int
	goType  reflect.Type
}

// esInfo ist der kompilierte ES-Plan eines Models.
type esInfo struct {
	aggIdx []int // reflect-Indexpfad des eingebetteten Aggregate
	decls  []*eventDecl
	byType map[reflect.Type]*eventDecl
	byName map[string]*eventDecl
	prefix string // CloudEvents-Typ-Präfix, gesetzt bei Migrate

	// Vorgebaute Append-Statements (compileES) — Hot Path ohne Sprintf.
	sqlTop     string // Log-Spitze eines Aggregats, ohne Region und Sortierung
	sqlLastSeq string // letzte Geo-Sequenz, die Region folgt
	sqlInsert  string // ein Event: logColumns, dann seq
	rows       insertPlan

	stateOnce sync.Once
	lossy     bool // der Standard-Snapshot verlöre Felder, siehe snapshots

	formOnce sync.Once
	mark     []byte // Anfang des Standard-Snapshots, siehe formMark
}

func (es *esInfo) fullType(name string, v int) string {
	return es.prefix + "." + name + ".v" + strconv.Itoa(v)
}

func (es *esInfo) parseType(full string) (name string, v int, ok bool) {
	rest, found := strings.CutPrefix(full, es.prefix+".")
	if !found {
		return "", 0, false
	}
	i := strings.LastIndex(rest, ".v")
	if i < 0 {
		return "", 0, false
	}
	n, err := strconv.Atoi(rest[i+2:])
	if err != nil || n < 1 {
		return "", 0, false
	}
	return rest[:i], n, true
}

func esEventsTable(m *model) string  { return m.table + "_events" }
func esSnapsTable(m *model) string   { return m.table + "_snapshots" }
func esArchiveTable(m *model) string { return m.table + "_events_archive" }

// esEventsFrom liefert die FROM-Quelle für Event-Reads: nur der Hot-Log
// (Normalfall — Events nach dem letzten Snapshot liegen immer dort) oder
// transparent Hot + Archiv (Historie, Zeitreisen, Rebuilds, Streams).
func esEventsFrom(m *model, includeArchive bool) string {
	if !includeArchive {
		return fmt.Sprintf("%q", esEventsTable(m))
	}
	cols := esEventSelect(m)
	return fmt.Sprintf(`(SELECT %s FROM %q UNION ALL SELECT %s FROM %q) AS ev`,
		cols, esEventsTable(m), cols, esArchiveTable(m))
}

// --- Typ-Wörterbuch (ormpp_event_types) ---

// typeDict hält das Mapping type_id ↔ voller CloudEvents-Typ im Speicher.
type typeDict struct {
	mu     sync.RWMutex
	byID   map[int64]string
	byName map[string]int64
}

func (td *typeDict) idOf(full string) (int64, bool) {
	td.mu.RLock()
	defer td.mu.RUnlock()
	id, ok := td.byName[full]
	return id, ok
}

func (td *typeDict) typeOf(id int64) (string, bool) {
	td.mu.RLock()
	defer td.mu.RUnlock()
	s, ok := td.byID[id]
	return s, ok
}

func (td *typeDict) merge(other *typeDict) {
	td.mu.Lock()
	defer td.mu.Unlock()
	maps.Copy(td.byID, other.byID)
	maps.Copy(td.byName, other.byName)
}

var errUnknownTypeID = errors.New("orm: unbekannte type_id im Typ-Wörterbuch")

// typeName liefert den vollen Typ zu einer type_id. Eine unbekannte stammt von
// einer neueren Instanz, dann wird das Wörterbuch nachgeladen.
func (d *DB) typeName(ctx context.Context, q queryer, id int64) (string, error) {
	if full, ok := d.esTypes.typeOf(id); ok {
		return full, nil
	}
	fresh, err := loadEventTypes(ctx, q)
	if err != nil {
		return "", err
	}
	d.esTypes.merge(fresh)
	if full, ok := d.esTypes.typeOf(id); ok {
		return full, nil
	}
	return "", fmt.Errorf("%w: %d", errUnknownTypeID, id)
}

// bootstrapEventTypes registriert die deklarierten Event-Typen aller
// ES-Modelle und lädt das Typ-Wörterbuch.
func (d *DB) bootstrapEventTypes(ctx context.Context) error {
	var declared []string
	for _, m := range d.reg.ordered {
		if m.kind != kindEventSourced {
			continue
		}
		m.es.prefix = d.opts.eventTypePrefix
		if m.es.prefix == "" {
			m.es.prefix = strings.ReplaceAll(m.goType.PkgPath(), "/", ".")
		}
		for _, decl := range m.es.decls {
			declared = append(declared, m.es.fullType(decl.name, decl.version))
		}
	}
	dict, err := d.registerEventTypes(ctx, declared)
	if err != nil {
		return err
	}
	d.esTypes = dict
	return nil
}

// registerEventTypes trägt die fehlenden Typen ein und liefert das Wörterbuch danach.
func (d *DB) registerEventTypes(ctx context.Context, types []string) (*typeDict, error) {
	for {
		dict, err := loadEventTypes(ctx, d.q())
		if err != nil {
			return nil, err
		}
		missing := slices.DeleteFunc(slices.Clone(types), func(full string) bool {
			_, ok := dict.byName[full]
			return ok
		})
		if len(missing) == 0 {
			return dict, nil
		}
		// Startet eine zweite Instanz gleichzeitig, vergibt sie dieselben
		// Nummern: wer verliert, liest neu und nimmt die nächste freie.
		next := int64(1)
		for id := range dict.byID {
			next = max(next, id+1)
		}
		for i, full := range missing {
			if _, err := d.q().ExecContext(ctx,
				`INSERT INTO ormpp_event_types (type_id, type) VALUES (?, ?) ON CONFLICT DO NOTHING`, next+int64(i), full); err != nil {
				return nil, fmt.Errorf("orm: Event-Typ %q registrieren: %w", full, err)
			}
		}
	}
}

func loadEventTypes(ctx context.Context, q queryer) (*typeDict, error) {
	rows, err := q.QueryContext(ctx, `SELECT type_id, type FROM ormpp_event_types`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	dict := &typeDict{byID: map[int64]string{}, byName: map[string]int64{}}
	for rows.Next() {
		var id int64
		var full string
		if err := rows.Scan(&id, &full); err != nil {
			return nil, err
		}
		dict.byID[id] = full
		dict.byName[full] = id
	}
	return dict, rows.Err()
}

// --- Event-Zeilen lesen ---

type eventRow struct {
	aggregateID string
	aggSeq      int64
	geo         string
	tenant      ID
	seq         int64
	eventID     string
	occurred    time.Time
	typeID      int64
	data        []byte
}

func esEventSelect(m *model) string {
	cols := `"aggregate_id", "aggregate_seq", "geo", "seq", "event_id", "occurred_at", "type_id", "data"`
	if m.tenanted() {
		cols += `, "tenant_id"`
	}
	return cols
}

func scanEventRow(m *model, sc rowScanner) (eventRow, error) {
	var r eventRow
	var occurred string
	dest := []any{&r.aggregateID, &r.aggSeq, &r.geo, &r.seq, &r.eventID, &occurred, &r.typeID, &r.data}
	if m.tenanted() {
		dest = append(dest, &r.tenant)
	}
	if err := sc.Scan(dest...); err != nil {
		return r, err
	}
	t, err := time.Parse(time.RFC3339Nano, occurred)
	if err != nil {
		return r, fmt.Errorf("orm: occurred_at %q: %w", occurred, err)
	}
	r.occurred = t
	return r, nil
}

// readEvent ist cloudEvent für Leser, die keinen leeren Typ weitergeben dürfen.
func (d *DB) readEvent(ctx context.Context, q queryer, m *model, r eventRow) (CloudEvent, error) {
	if _, err := d.typeName(ctx, q, r.typeID); err != nil {
		return CloudEvent{}, fmt.Errorf("%w in %s", err, esEventsTable(m))
	}
	return d.cloudEvent(m, r), nil
}

// cloudEvent rekonstruiert den CloudEvents-Envelope aus einer Event-Zeile.
func (d *DB) cloudEvent(m *model, r eventRow) CloudEvent {
	full, _ := d.typeName(context.Background(), d.qr(), r.typeID)
	return CloudEvent{
		SpecVersion:     "1.0",
		ID:              r.eventID,
		Source:          "/orm/" + m.table,
		Type:            full,
		Subject:         r.aggregateID,
		Time:            r.occurred,
		DataContentType: "application/json",
		Data:            r.data,
		Tenant:          r.tenant,
		Geo:             r.geo,
		Sequence:        r.seq,
		AggregateSeq:    r.aggSeq,
	}
}
