package orm

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"reflect"
	"time"
)

// importRecord ist eine Zeile des Export-Stroms.
type importRecord struct {
	Type  string          `json:"type"`
	Model string          `json:"model"`
	Data  json.RawMessage `json:"data"`

	Hidden map[string]json.RawMessage `json:"hidden"` // Felder mit json:"-"
	Bytes  map[string][]byte          `json:"bytes"`  // Strings ohne gültiges UTF-8

	// Kopfzeile (seit v1.2.0; ältere Exporte tragen sie nicht).
	SchemaVersion *int   `json:"schema_version"`
	exportSeal           // nur in der Schlusszeile
	Models        string `json:"models"`
}

type importEvent struct {
	ID           string          `json:"id"`
	Type         string          `json:"type"`
	Subject      string          `json:"subject"`
	Time         time.Time       `json:"time"`
	Data         json.RawMessage `json:"data"`
	AggregateSeq int64           `json:"aggregateseq"`
}

type importSnapshot struct {
	AggregateID  string          `json:"aggregate_id"`
	AggregateSeq int64           `json:"aggregate_seq"`
	TakenAt      string          `json:"taken_at"`
	State        json.RawMessage `json:"state"`
	StateBase64  []byte          `json:"state_base64"` // binärer Zustand
}

// pending sammelt einen Stapel, der in EINER Transaktion landet — der
// Strom wird nie ganz in den Speicher gelesen (Exporte großer Tenants
// sind hunderte MB).
type pending struct {
	rows   []pendingRow
	events []pendingEvent
	bytes  int // Länge der gesammelten Sätze im Strom
}

// pendingRow ist eine Zeile in der Spaltenreihenfolge von m.sqlc.rows.
type pendingRow struct {
	m    *model
	vals []any
}

type pendingEvent struct {
	m        *model
	agg      ID
	event    Event // was Apply beim Falten bekommt
	aggID    string
	aggSeq   int64
	eventID  string
	occurred string
	typeID   int64
	data     string
}

func (p *pending) len() int { return len(p.rows) + len(p.events) }

// importKey benennt ein Aggregat oder eine Zeile des Stroms.
type importKey struct {
	m  *model
	id ID
}

// exportStream liest einen Export-Strom und prüft jeden Satz, bevor ihn
// jemand schreibt.
type exportStream struct {
	j   *importJob
	src *recordReader
	dec *json.Decoder

	header     bool
	terminated bool // ab v1.2.0 endet der Strom mit einer Schlusszeile
	ended      bool

	digest hash.Hash  // über alle Bytes vor der Schlusszeile
	tenant ID         // der Tenant der Datei, geht in die Unterschrift ein
	seal   exportSeal // die Unterschrift aus der Schlusszeile

	rows     map[importKey]bool
	eventIDs map[ID]bool
	lastSeq  map[importKey]int64 // letztes Ereignis je Aggregat
	snapSeq  map[importKey]int64 // letzter Snapshot je Aggregat
}

func (j *importJob) stream(r io.Reader) *exportStream {
	src := &recordReader{r: r, max: j.t.d.maxRecord}
	return &exportStream{j: j, src: src, dec: json.NewDecoder(src), digest: sha256.New(), rows: map[importKey]bool{},
		eventIDs: map[ID]bool{}, lastSeq: map[importKey]int64{}, snapSeq: map[importKey]int64{}}
}

// batches ruft flush mit je höchstens importBatch geprüften Sätzen oder batchBytes.
func (s *exportStream) batches(flush func(*pending) error) error {
	p := &pending{}
	for {
		var rec importRecord
		if err := s.dec.Decode(&rec); err == io.EOF {
			break
		} else if err != nil {
			return fmt.Errorf("orm: Import: Strom lesen: %w", err)
		}
		p.bytes += s.consume(rec.Type)
		if err := s.add(p, rec); err != nil {
			return err
		}
		if p.len() >= s.j.t.d.importBatch || p.bytes >= batchBytes {
			if err := flush(p); err != nil {
				return err
			}
			p = &pending{}
		}
	}
	if !s.header {
		return invalidExport("leerer Strom (keine Kopfzeile)")
	}
	if s.terminated && !s.ended {
		return fmt.Errorf("%w: Schlusszeile fehlt — der Strom ist abgeschnitten", ErrImportIncomplete)
	}
	if p.len() == 0 {
		return nil
	}
	return flush(p)
}

// consume nimmt die Bytes des Satzes ab und rechnet sie in die Prüfsumme; von der
// Schlusszeile nur den Umbruch davor.
func (s *exportStream) consume(typ string) int {
	segment := s.src.take(s.dec.InputOffset())
	if typ == "end" {
		s.digest.Write(segment[:len(segment)-len(bytes.TrimLeft(segment, " \t\r\n"))])
	} else {
		s.digest.Write(segment)
	}
	return len(segment)
}

func invalidExport(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidExport}, args...)...)
}

func (s *exportStream) add(p *pending, rec importRecord) error {
	switch {
	case !s.header:
		return s.readHeader(rec)
	case rec.Type == "tenant":
		return invalidExport("zweite Kopfzeile im Strom")
	case s.ended:
		return invalidExport("Sätze nach der Schlusszeile")
	case rec.Type == "end":
		s.ended, s.seal = true, rec.exportSeal
		return nil
	}
	m := s.j.t.d.reg.byName[rec.Model]
	if m == nil {
		return invalidExport("Model %q ist nicht registriert", rec.Model)
	}
	if !m.tenanted() {
		return invalidExport("Model %q ist TenantFree und gehört nicht in einen Tenant-Export", rec.Model)
	}
	switch rec.Type {
	case "row":
		return s.addRow(p, m, rec)
	case "event":
		return s.addEvent(p, m, rec.Data)
	case "snapshot":
		return s.addSnapshot(m, rec.Data)
	}
	return invalidExport("unbekannter Satztyp %q", rec.Type)
}

func (s *exportStream) readHeader(rec importRecord) error {
	if rec.Type != "tenant" {
		return invalidExport("erste Zeile ist %q, erwartet die Kopfzeile \"tenant\"", rec.Type)
	}
	s.header, s.terminated = true, rec.SchemaVersion != nil
	var info struct{ ID ID }
	if json.Unmarshal(rec.Data, &info) == nil { // ohne lesbare ID passt keine Unterschrift
		s.tenant = info.ID
	}
	return s.j.t.d.checkExportSchema(rec, s.j.cfg)
}

// checkExportSchema vergleicht den Schemastand des Exports mit dem
// aktuellen. Exporte ohne Kopfangabe (vor v1.2.0) gelten als unbekannt.
func (d *DB) checkExportSchema(rec importRecord, cfg importCfg) error {
	if cfg.allowDrift {
		return nil
	}
	if rec.SchemaVersion == nil {
		return fmt.Errorf("%w: Export ohne Schemaangabe (vor v1.2.0) — Stand nicht prüfbar, "+
			"mit orm.AllowSchemaDrift() bewusst zulassen", ErrExportSchemaMismatch)
	}
	if *rec.SchemaVersion != d.schemaVersion {
		return fmt.Errorf("%w: Export hat Schemaversion %d, diese Anlage %d",
			ErrExportSchemaMismatch, *rec.SchemaVersion, d.schemaVersion)
	}
	// Wer die Schemaversion in den Kopf schreibt, nennt auch die Modelle.
	if sum := d.reg.checksum(); rec.Models != sum {
		return fmt.Errorf("%w: Modelle weichen ab (Export %q, Anlage %q) bei gleicher Schemaversion %d",
			ErrExportSchemaMismatch, rec.Models, sum, d.schemaVersion)
	}
	return nil
}

// Gespeichert wird in einem festen Zeitformat, das nur vierstellige Jahre wieder liest.
func storableTime(t time.Time) bool {
	year := t.UTC().Year()
	return year >= 0 && year <= 9999
}

// Read-Model-Zeilen sind abgeleitet: sie werden aus den importierten Events
// neu projiziert, nicht übernommen.
func (s *exportStream) addRow(p *pending, m *model, rec importRecord) error {
	if m.kind == kindEventSourced {
		return nil
	}
	row, id, err := s.j.t.d.importRow(m, rec, s.j.id, s.j.geo, s.j.replicas)
	if err != nil {
		return err
	}
	key := importKey{m, id}
	if id.IsZero() || s.rows[key] {
		return invalidExport("Zeile %s: ID fehlt oder kommt doppelt vor (%s)", m.name, id)
	}
	s.rows[key] = true
	p.rows = append(p.rows, row)
	return nil
}

// importRow dekodiert eine Zeile und kodiert sie für das Ziel — dabei
// werden encrypted-Felder mit dem aktuellen Schlüssel neu verschlüsselt.
func (d *DB) importRow(m *model, rec importRecord, tenant ID, geo, replicas string) (pendingRow, ID, error) {
	rv, err := decodeImportRow(m, rec)
	if err != nil {
		return pendingRow{}, ID{}, err
	}
	id := rv.FieldByIndex(m.pk.index).Interface().(ID)
	vals := make([]any, 0, len(m.fields)+3)
	cell := m.cell(tenant, id.String())
	for _, f := range m.fields {
		v, err := encodeKept(d, f, cell, rv.FieldByIndex(f.index))
		if err != nil {
			return pendingRow{}, id, fmt.Errorf("orm: Import: Zeile %s.%s: %w", m.name, f.name, err)
		}
		vals = append(vals, v)
	}
	// Lookup-Indizes sind abgeleitete Daten: beim Import für den Ziel-Tenant
	// neu berechnen.
	for _, f := range m.lookups {
		v, err := encodeLookup(d, cell, f, rv.FieldByIndex(f.index))
		if err != nil {
			return pendingRow{}, id, fmt.Errorf("orm: Import: Zeile %s.%s (lookup): %w", m.name, f.name, err)
		}
		vals = append(vals, v)
	}
	if err := checkImportRow(m, rv, vals); err != nil {
		return pendingRow{}, id, fmt.Errorf("orm: Import: %w", err)
	}
	vals = append(vals, tenant.String(), geo)
	if m.opts.geoMode == geoFlexible {
		vals = append(vals, replicas)
	}
	// Vor detachSelfLinks: nach dem Setzen der Selbstverweise stimmt der Hash.
	if m.opts.verified {
		mac, err := d.sealValues(m, cell, vals)
		if err != nil {
			return pendingRow{}, id, err
		}
		vals = append(vals, mac)
	}
	return pendingRow{m: m, vals: vals}, id, nil
}

// checkImportRow prüft, was das Einfügen ablehnte: enum und leere Pflichtverweise
// mit Fremdschlüssel. vals beginnt mit den Feldern.
func checkImportRow(m *model, rv reflect.Value, vals []any) error {
	for i, f := range m.fields {
		if err := checkEnum(m, f, rv.FieldByIndex(f.index)); err != nil {
			return err
		}
		if f.hasFK && vals[i] == (ID{}).String() {
			return fmt.Errorf("%w: %s.%s", ErrRequiredField, m.name, f.name)
		}
	}
	return nil
}

func decodeImportRow(m *model, rec importRecord) (reflect.Value, error) {
	inst := reflect.New(m.goType)
	if err := json.Unmarshal(rec.Data, inst.Interface()); err != nil {
		return reflect.Value{}, invalidExport("Zeile %s: %w", m.name, err)
	}
	rv := inst.Elem()
	for _, f := range m.fields {
		if data, ok := rec.Hidden[f.name]; ok && f.jsonSkip {
			if err := json.Unmarshal(data, rv.FieldByIndex(f.index).Addr().Interface()); err != nil {
				return rv, invalidExport("Zeile %s.%s: %w", m.name, f.name, err)
			}
		}
		if text, ok := rec.Bytes[f.name]; ok && !f.json {
			restoreText(rv.FieldByIndex(f.index), text)
		}
		if f.dk != dTime {
			continue
		}
		v := reflect.Indirect(rv.FieldByIndex(f.index))
		if v.IsValid() && !storableTime(v.Interface().(time.Time)) {
			return rv, invalidExport("Zeile %s.%s: Jahr außerhalb 0 bis 9999", m.name, f.name)
		}
	}
	return rv, nil
}

// restoreText setzt ein String-Feld auf die Bytes aus dem Auszug; andere Felder bleiben.
func restoreText(v reflect.Value, text []byte) {
	t := v.Type()
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.String {
		return
	}
	if v.Kind() == reflect.Pointer {
		v.Set(reflect.New(t))
		v = v.Elem()
	}
	v.SetString(string(text))
}

func (s *exportStream) addEvent(p *pending, m *model, raw json.RawMessage) error {
	if m.kind != kindEventSourced {
		return invalidExport("Event für %s, das Model ist nicht event-sourced", m.name)
	}
	var ev importEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		return invalidExport("Event %s: %w", m.name, err)
	}
	d := s.j.t.d
	typeID, err := s.typeID(m, ev.Type)
	if err != nil {
		return err
	}
	agg, aggErr := ParseID(ev.Subject)
	eventID, idErr := ParseID(ev.ID)
	switch {
	case aggErr != nil || agg.IsZero():
		return invalidExport("Event %s: subject %q ist keine ID", m.name, ev.Subject)
	case idErr != nil || eventID.IsZero() || s.eventIDs[eventID]:
		return invalidExport("Event %s: ID %q ist ungültig oder doppelt", m.name, ev.ID)
	case !storableTime(ev.Time):
		return invalidExport("Event %s: Jahr außerhalb 0 bis 9999", m.name)
	case ev.AggregateSeq != s.lastSeq[importKey{m, agg}]+1:
		return invalidExport("Event %s %s: aggregateseq %d, erwartet %d",
			m.name, agg, ev.AggregateSeq, s.lastSeq[importKey{m, agg}]+1)
	}
	if problem := documentProblem(ev.Data); problem != "" {
		return invalidExport("Event %s %s: %s", m.name, agg, problem)
	}
	payload, decl, err := d.decodePayload(m, ev.Type, ev.Data)
	if err != nil {
		return invalidExport("Event %s %s: %w", m.name, agg, err)
	}
	occurred := ev.Time.UTC().Format(timeFormat)
	at, err := time.Parse(time.RFC3339Nano, occurred) // wie später aus dem Log gelesen
	if err != nil {
		return invalidExport("Event %s %s: %w", m.name, agg, err)
	}
	s.eventIDs[eventID], s.lastSeq[importKey{m, agg}] = true, ev.AggregateSeq
	p.events = append(p.events, pendingEvent{
		m: m, agg: agg, aggID: agg.String(), aggSeq: ev.AggregateSeq, eventID: eventID.String(),
		event:    Event{Type: decl.name, Version: decl.version, Time: at, Seq: ev.AggregateSeq, Payload: payload},
		occurred: occurred, typeID: typeID, data: string(ev.Data),
	})
	return nil
}

// typeID ist die Nummer eines Ereignistyps. 0 heißt: eine ältere Version, die
// erst nach der Prüfung ins Wörterbuch kommt.
func (s *exportStream) typeID(m *model, full string) (int64, error) {
	d := s.j.t.d
	if id, ok := d.esTypes.idOf(full); ok {
		return id, nil
	}
	// Beim Einspielen (der Tenant ist geleert) ist jeder geprüfte Typ eingetragen.
	if s.j.cleared || !d.upcastable(m, full) {
		return 0, fmt.Errorf("%w: %q (%s) — nicht deklariert, und keine Upcaster-Kette führt zur deklarierten Version",
			ErrUnknownEventType, full, m.name)
	}
	s.j.olderTypes[full] = true
	return 0, nil
}

// Snapshots werden geprüft, aber nicht übernommen. Die Ereignisse eines Models
// stehen im Strom vor ihnen.
func (s *exportStream) addSnapshot(m *model, raw json.RawMessage) error {
	if m.kind != kindEventSourced {
		return invalidExport("Snapshot für %s, das Model ist nicht event-sourced", m.name)
	}
	var sn importSnapshot
	if err := json.Unmarshal(raw, &sn); err != nil {
		return invalidExport("Snapshot %s: %w", m.name, err)
	}
	agg, err := ParseID(sn.AggregateID)
	if err != nil {
		return invalidExport("Snapshot %s: aggregate_id %q ist keine ID", m.name, sn.AggregateID)
	}
	key := importKey{m, agg}
	if sn.AggregateSeq <= s.snapSeq[key] || sn.AggregateSeq > s.lastSeq[key] {
		return invalidExport("Snapshot %s %s: aggregate_seq %d passt nicht zum Log", m.name, agg, sn.AggregateSeq)
	}
	taken, err := time.Parse(time.RFC3339Nano, sn.TakenAt)
	if err != nil || !storableTime(taken) {
		return invalidExport("Snapshot %s %s: taken_at %q ist keine Zeit", m.name, agg, sn.TakenAt)
	}
	if err := checkSnapshotState(m, agg, sn); err != nil {
		return invalidExport("Snapshot %s %s: Zustand nicht lesbar: %w", m.name, agg, err)
	}
	s.snapSeq[key] = sn.AggregateSeq
	return nil
}

// checkSnapshotState prüft den Zustand wie beim Laden.
func checkSnapshotState(m *model, id ID, sn importSnapshot) (err error) {
	candidates := [][]byte{sn.State}
	if sn.StateBase64 != nil {
		candidates = [][]byte{sn.StateBase64}
	} else if older := olderBinaryState(m, sn.State); older != nil {
		candidates = [][]byte{older, sn.State}
	}
	for _, state := range candidates {
		if err = restores(m, id, state); err == nil {
			return nil
		}
	}
	return err
}

// olderBinaryState: ältere Exporte schrieben binäre Zustände als Base64-Text nach "state".
func olderBinaryState(m *model, state []byte) []byte {
	if _, own := reflect.New(m.goType).Interface().(interface{ SnapshotUnmarshal([]byte) error }); !own {
		return nil
	}
	var decoded []byte
	if json.Unmarshal(state, &decoded) != nil || json.Valid(decoded) {
		return nil
	}
	return decoded
}

// restores prüft, dass sich der Zustand wie beim Laden des Aggregats lesen lässt.
func restores(m *model, id ID, state []byte) error {
	self := reflect.New(m.goType).Interface()
	wireAggregate(m, self, nil, id)
	err := restoreSnapshot(m, self, state)
	if errors.Is(err, errSnapshotIncomplete) {
		return nil // Laden faltet dann aus den Events
	}
	return err
}
