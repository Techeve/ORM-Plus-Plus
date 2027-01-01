package orm

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"reflect"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Aggregate wird in ES-Modelle eingebettet und bringt Identität, Version
// und alle Lade-/Historien-Funktionen mit. Instanzen entstehen über
// orm.New oder orm.Load — nie über ein nacktes Struct-Literal.
type Aggregate struct {
	id        ID
	version   int64  // Aggregat-Sequenz des zuletzt angewandten Events
	lastEvent string // ID dieses Events, "" wenn der Stand sie nicht kennt
	updatedAt time.Time
	stale     bool // Zustand trägt Events, die nie committet wurden
	rt        *esRuntime
	self      any // *T des umgebenden Structs
}

type esRuntime struct {
	h Handle
	m *model
}

// ID liefert die Aggregat-ID (UUIDv7).
func (a *Aggregate) ID() ID { return a.id }

// Version liefert die Aggregat-Sequenz des zuletzt angewandten Events.
func (a *Aggregate) Version() int64 { return a.version }

// UpdatedAt liefert den Zeitpunkt des zuletzt angewandten Events.
func (a *Aggregate) UpdatedAt() time.Time { return a.updatedAt }

func aggOf(m *model, e any) *Aggregate {
	return reflect.ValueOf(e).Elem().FieldByIndex(m.es.aggIdx).Addr().Interface().(*Aggregate)
}

func wireAggregate(m *model, e any, h Handle, id ID) *Aggregate {
	agg := aggOf(m, e)
	agg.id = id
	agg.rt = &esRuntime{h: h, m: m}
	agg.self = e
	return agg
}

// New erzeugt ein neues, noch nicht persistiertes Aggregat mit frischer ID.
// Das erste Append schreibt es in den Event-Log.
func New[T any](h Handle) *T {
	e := new(T)
	if m := h.db().reg.models[reflect.TypeFor[T]()]; m != nil && m.kind == kindEventSourced {
		wireAggregate(m, e, h, NewID())
	}
	return e
}

// --- Laden ---

type loadOpts struct {
	wait    bool
	pos     Position
	timeout time.Duration
}

// LoadOption konfiguriert Load und Refresh.
type LoadOption func(*loadOpts)

// WaitFor wartet, bis die eingebaute Projektion die angegebene Position
// erreicht hat (Read-your-writes) — sonst ErrWaitTimeout.
func WaitFor(pos Position, timeout time.Duration) LoadOption {
	return func(o *loadOpts) { o.wait, o.pos, o.timeout = true, pos, timeout }
}

func (d *DB) esTenant(ctx context.Context, m *model) (ID, error) {
	if err := d.checkHome(ctx); err != nil {
		return ID{}, err
	}
	if !m.tenanted() {
		return ID{}, nil
	}
	t, ok := tenantFrom(ctx)
	if !ok {
		return ID{}, ErrNoTenant
	}
	return t, nil
}

// Load lädt den aktuellen Zustand eines Aggregats: letzter Snapshot plus
// Restevents, gefaltet durch Apply — transparent für den Aufrufer.
func Load[T any](ctx context.Context, h Handle, id ID, opts ...LoadOption) (*T, error) {
	d := h.db()
	m := d.reg.models[reflect.TypeFor[T]()]
	if m == nil || m.kind != kindEventSourced {
		return nil, fmt.Errorf("orm: Load[%T]: kein registriertes EventSourced-Model", *new(T))
	}
	var lo loadOpts
	for _, o := range opts {
		o(&lo)
	}
	tenant, err := d.esTenant(ctx, m)
	if err != nil {
		return nil, err
	}
	if lo.wait {
		if err := d.waitForProjection(ctx, m, lo.pos, lo.timeout); err != nil {
			return nil, err
		}
	}
	e := new(T)
	agg := wireAggregate(m, e, h, id)
	if err := d.foldInto(ctx, readQ(h), m, agg, tenant, d.homeGeoOr(ctx, m), 0, nil); err != nil {
		return nil, err
	}
	if agg.version == 0 {
		return nil, ErrNotFound
	}
	return e, nil
}

// foldInto lädt Snapshot + Restevents und faltet sie durch Apply in agg.self.
// upToSeq > 0 begrenzt auf eine Aggregat-Sequenz, upToTime auf einen Zeitpunkt.
//
// geo beschneidet die Zugriffe auf eine Region ("" = alle): die Anwendung
// übergibt d.homeGeo, Worker und Import die Region, die sie bearbeiten. Fehlt dort
// der Anfang des Aggregats (Umzug läuft noch), wird über alle Regionen gefaltet.
func (d *DB) foldInto(ctx context.Context, q queryer, m *model, agg *Aggregate, tenant ID, geo string, upToSeq int64, upToTime *time.Time) error {
	if len(d.regions) == 0 {
		geo = "" // eine Region: nichts zu beschneiden
	}
	// Zeitgrenzen brauchen die Events selbst — dann ohne Snapshot falten.
	if upToTime == nil && m.snapshots() {
		switch err := d.loadSnapshot(ctx, q, m, agg, tenant, geo, upToSeq); {
		case errors.Is(err, errSnapshotIncomplete):
			upToSeq = cmp.Or(upToSeq, math.MaxInt64) // ohne Stand auch aus dem Archiv falten
		case err != nil:
			return err
		}
	}
	err := d.foldEvents(ctx, q, m, agg, tenant, geo, upToSeq, upToTime)
	if errors.Is(err, errGeoGap) {
		agg.reset()
		return d.foldInto(ctx, q, m, agg, tenant, "", upToSeq, upToTime)
	}
	return err
}

// loadSnapshot stellt den jüngsten Stand bis upToSeq her, falls es einen gibt.
func (d *DB) loadSnapshot(ctx context.Context, q queryer, m *model, agg *Aggregate, tenant ID, geo string, upToSeq int64) error {
	owned, args := ownedBy(m, tenant, []any{agg.id.String()})
	query := fmt.Sprintf(`SELECT aggregate_seq, state FROM %q WHERE aggregate_id = ?%s`, esSnapsTable(m), owned)
	if geo != "" {
		var cond string
		cond, args = d.geoIs(geo, args)
		query += ` AND ` + cond
	}
	if upToSeq > 0 {
		query += ` AND aggregate_seq <= ?`
		args = append(args, upToSeq)
	}
	query += ` ORDER BY aggregate_seq DESC LIMIT 1`
	var seq int64
	var state []byte
	switch err := q.QueryRowContext(ctx, query, args...).Scan(&seq, &state); {
	case errors.Is(err, sql.ErrNoRows):
		return nil
	case err != nil:
		return err
	}
	if err := restoreSnapshot(m, agg.self, state); err != nil {
		return aggregateFault(fmt.Errorf("orm: Snapshot von %s laden: %w", m.name, err))
	}
	agg.version = seq
	return nil
}

// errGeoGap: In der gelesenen Region fehlt der Anfang des Aggregats.
var errGeoGap = errors.New("orm: Aggregat liegt nicht vollständig in der Region")

// reset setzt den Zustand auf leer, wie vor dem ersten Event.
func (a *Aggregate) reset() {
	self, rt, id := a.self, a.rt, a.id
	reflect.ValueOf(self).Elem().SetZero()
	a.self, a.rt, a.id = self, rt, id
}

// foldEvents faltet die Events ab agg.version in agg.self.
func (d *DB) foldEvents(ctx context.Context, q queryer, m *model, agg *Aggregate, tenant ID, geo string, upToSeq int64, upToTime *time.Time) error {
	if d.esTypes == nil {
		return fmt.Errorf("orm: Migrate muss vor Event-Operationen laufen")
	}
	// Normalfall (Snapshot + Rest) liest nur den Hot-Log; Zeitreisen unter
	// die Archiv-Grenze lesen transparent Hot + Archiv.
	query := fmt.Sprintf(`SELECT aggregate_seq, occurred_at, type_id, data, event_id FROM %s WHERE aggregate_id = ? AND aggregate_seq > ?`,
		esEventsFrom(m, upToSeq > 0 || upToTime != nil))
	// Das Event des Snapshots liest mit: Es nennt seine ID, und in einer Region
	// zählt der Snapshot nur, wenn es dort noch liegt (Umzug zwischen den Abfragen).
	anchored := geo == "" || agg.version == 0
	args := []any{agg.id.String(), max(agg.version-1, 0)}
	if m.tenanted() {
		query += ` AND tenant_id = ?`
		args = append(args, tenant.String())
	}
	if geo != "" {
		var cond string
		cond, args = d.geoIs(geo, args)
		query += ` AND ` + cond
	}
	if upToSeq > 0 {
		query += ` AND aggregate_seq <= ?`
		args = append(args, upToSeq)
	}
	query += ` ORDER BY aggregate_seq`
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	ap := agg.self.(applier)
	for rows.Next() {
		var seq, typeID int64
		var occurred, eventID string
		var data []byte
		if err := rows.Scan(&seq, &occurred, &typeID, &data, &eventID); err != nil {
			return err
		}
		if seq == agg.version {
			anchored, agg.lastEvent = true, eventID // steckt schon im Snapshot
			continue
		}
		if !anchored || seq != agg.version+1 {
			rows.Close()
			return d.foldGap(ctx, q, m, agg, tenant, geo, upToSeq, upToTime)
		}
		t, err := time.Parse(time.RFC3339Nano, occurred)
		if err != nil {
			return aggregateFault(err)
		}
		if upToTime != nil && t.After(*upToTime) {
			break
		}
		full, ok := d.esTypes.typeOf(typeID)
		if !ok {
			// Erst den Cursor freigeben, dann nachladen und ab hier weiterfalten.
			rows.Close()
			if _, err := d.typeName(ctx, q, typeID); errors.Is(err, errUnknownTypeID) {
				return aggregateFault(fmt.Errorf("%w in %s", err, esEventsTable(m)))
			} else if err != nil {
				return err
			}
			return d.foldEvents(ctx, q, m, agg, tenant, geo, upToSeq, upToTime)
		}
		payload, decl, err := d.decodePayload(m, full, data)
		if err != nil {
			return aggregateFault(err)
		}
		if err := ap.Apply(Event{Type: decl.name, Version: decl.version, Time: t, Seq: seq, Payload: payload}); err != nil {
			return aggregateFault(fmt.Errorf("orm: %s.Apply: %w", m.name, err))
		}
		agg.version, agg.updatedAt, agg.lastEvent = seq, t, eventID
	}
	if err := rows.Err(); err != nil || anchored {
		return err
	}
	return errGeoGap
}

// foldGap: Vor dem gelesenen Ereignis fehlt eines. Aus einer Region folgt der
// Lauf über alle, aus dem Hot-Log der mit Archiv; gekürzt wird nie gefaltet.
func (d *DB) foldGap(ctx context.Context, q queryer, m *model, agg *Aggregate, tenant ID, geo string, upToSeq int64, upToTime *time.Time) error {
	switch {
	case geo != "":
		return errGeoGap
	case upToSeq > 0 || upToTime != nil: // das Archiv war schon dabei
		return aggregateFault(fmt.Errorf("orm: %s %s: Ereignis %d fehlt", m.name, agg.id, agg.version+1))
	}
	return d.foldEvents(ctx, q, m, agg, tenant, geo, math.MaxInt64, nil)
}

// --- Snapshot-Format ---

type snapshotMarshaler interface{ SnapshotMarshal() ([]byte, error) }
type snapshotUnmarshaler interface{ SnapshotUnmarshal([]byte) error }

// snapshotHidden ist der Zusatz im Standard-Snapshot für Felder mit json:"-";
// ältere Instanzen übergehen ihn beim Lesen.
const snapshotHidden = "$ormpp_hidden"

var errSnapshotIncomplete = errors.New("orm: Snapshot passt nicht zum Model")

// unseenByJSON sind die Felder, die der Standard-Snapshot gesondert trägt.
func unseenByJSON(m *model, self any) []*field {
	if _, own := self.(snapshotMarshaler); own {
		return nil
	}
	var out []*field
	for _, f := range m.fields {
		if f.jsonSkip {
			out = append(out, f)
		}
	}
	return out
}

// restoreSnapshot stellt den Zustand her — SnapshotUnmarshal, wenn das
// Model es implementiert, sonst JSON.
func restoreSnapshot(m *model, self any, state []byte) error {
	if su, ok := self.(snapshotUnmarshaler); ok {
		return su.SnapshotUnmarshal(state)
	}
	fields := unseenByJSON(m, self)
	if !m.fitsSnapshot(self, state) {
		return errSnapshotIncomplete
	}
	var extra struct {
		Hidden map[string]json.RawMessage `json:"$ormpp_hidden"`
	}
	if len(fields) > 0 {
		if err := json.Unmarshal(state, &extra); err != nil {
			return errSnapshotIncomplete
		}
	}
	for _, f := range fields {
		if _, ok := extra.Hidden[f.name]; !ok {
			return errSnapshotIncomplete
		}
	}
	if err := json.Unmarshal(state, self); err != nil {
		return err
	}
	rv := reflect.ValueOf(self).Elem()
	for _, f := range fields {
		if err := json.Unmarshal(extra.Hidden[f.name], rv.FieldByIndex(f.index).Addr().Interface()); err != nil {
			return err
		}
	}
	return nil
}

func marshalSnapshot(m *model, self any) ([]byte, error) {
	if sm, ok := self.(snapshotMarshaler); ok {
		return sm.SnapshotMarshal()
	}
	state, err := marshalState(m, self)
	if err != nil {
		return nil, err
	}
	return markForm(m.formMark(self), state), nil
}

// marshalState ist der Zustand als JSON, Felder mit json:"-" im Zusatz.
func marshalState(m *model, self any) ([]byte, error) {
	state, err := json.Marshal(self)
	fields := unseenByJSON(m, self)
	if err != nil || len(fields) == 0 {
		return state, err
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(state, &object) != nil || object == nil {
		return state, nil // eigenes MarshalJSON ohne Objekt: Laden faltet dann aus den Events
	}
	rv, hidden := reflect.ValueOf(self).Elem(), map[string]any{}
	for _, f := range fields {
		hidden[f.name] = rv.FieldByIndex(f.index).Addr().Interface()
	}
	if object[snapshotHidden], err = json.Marshal(hidden); err != nil {
		return nil, err
	}
	return json.Marshal(object)
}

// --- Schreiben ---

// Append hängt ein oder mehrere Events atomar an und erwartet implizit die
// geladene Aggregat-Version — ist inzwischen jemand dazwischengekommen:
// ErrVersionConflict. Ein vergebener unique-Wert ist ErrUniqueConflict, ein
// ungültiger Verweis ErrInvalidReference. Scheitert Append oder die umgebende Transaktion, stellt
// der nächste Append den Zustand der geladenen Version wieder her; bis dahin
// tragen die Felder die verworfenen Events.
func (a *Aggregate) Append(ctx context.Context, payloads ...any) (Position, error) {
	if a.rt == nil {
		return Position{}, fmt.Errorf("orm: Aggregat nicht initialisiert — mit orm.New oder orm.Load erzeugen")
	}
	if len(payloads) == 0 {
		return Position{}, fmt.Errorf("orm: Append ohne Events")
	}
	d := a.rt.h.db()
	m := a.rt.m
	if d.esTypes == nil {
		return Position{}, fmt.Errorf("orm: Migrate muss vor Event-Operationen laufen")
	}
	tenant, err := d.esTenant(ctx, m)
	if err != nil {
		return Position{}, err
	}
	if m.tenanted() {
		if err := d.tenants.verify(ctx, tenant); err != nil {
			return Position{}, err
		}
	}
	geo, err := d.dataGeo(ctx)
	if err != nil {
		return Position{}, err
	}

	if a.stale {
		if err := a.restore(ctx, tenant); err != nil {
			return Position{}, err
		}
	}

	p := &pendingAppend{tenant: tenant, geo: geo, now: nowUTC()}
	if p.events, err = a.stage(payloads); err != nil {
		return Position{}, err
	}
	switch {
	case a.rt.h.inTx():
		// Der Aufrufer kann trotz Fehler festschreiben: Der Sicherungspunkt nimmt
		// genau diese Events zurück, auch wenn ctx schon beendet ist.
		err = atomically(context.WithoutCancel(ctx), a.rt.h, func() error { return a.writeAppend(ctx, a.rt.h, p) })
	case d.writesInBulk():
		err = a.queueAppend(ctx, p)
	default:
		err = a.appendInTx(ctx, p)
	}
	if err != nil {
		err = classifyAppendErr(nameTable(ctx, a.rt.h.q(), err), esEventsTable(m))
		// Nach einem Konflikt trägt das Objekt wieder seinen geladenen Stand; bei
		// anderen Fehlern lädt es der nächste Append neu.
		if p.applied && (!errors.Is(err, ErrVersionConflict) || a.restore(ctx, tenant) != nil) {
			a.stale = true
		}
		return Position{}, err
	}
	sts, now, lastSeq := p.events, p.now, p.lastSeq
	geo = p.geo

	before, beforeEvent := a.version, a.lastEvent
	afterRollback(a.rt.h, func() { a.version, a.lastEvent, a.stale = before, beforeEvent, true })
	firstAggSeq := a.version + 1
	a.version += int64(len(sts))
	a.updatedAt, a.lastEvent = now, sts[len(sts)-1].eventID

	// Trigger-Kette: Watcher benachrichtigen (nur wenn jemand zuhört —
	// der Envelope-Bau lohnt sonst nicht), Worker wecken. In einer Tx erst
	// nach dem Commit, sonst meldete Watch auch zurückgerollte Events.
	base := lastSeq - int64(len(sts))
	for i, st := range sts {
		if !d.hasWatchers(m) {
			break
		}
		ce := CloudEvent{
			SpecVersion:     "1.0",
			ID:              st.eventID,
			Source:          "/orm/" + m.table,
			Type:            m.es.fullType(st.decl.name, st.decl.version),
			Subject:         a.id.String(),
			Time:            now,
			DataContentType: "application/json",
			Data:            st.data,
			Tenant:          tenant,
			Geo:             geo,
			Sequence:        base + int64(i) + 1,
			AggregateSeq:    firstAggSeq + int64(i),
		}
		afterCommit(a.rt.h, func() { d.publish(m, ce) })
	}
	afterCommit(a.rt.h, d.wakeWorker)
	return Position{seqs: map[string]int64{geo: lastSeq}, projected: true}, nil
}

// restore setzt den Zustand auf die zuletzt committete Version zurück.
func (a *Aggregate) restore(ctx context.Context, tenant ID) error {
	d, m := a.rt.h.db(), a.rt.m
	fresh := reflect.New(m.goType)
	agg := wireAggregate(m, fresh.Interface(), a.rt.h, a.id)
	if a.version > 0 {
		// Ohne Geo: das Aggregat kann in einer anderen Region liegen als der Context.
		if err := d.foldInto(ctx, readQ(a.rt.h), m, agg, tenant, "", a.version, nil); err != nil {
			return err
		}
		if agg.version != a.version || a.otherEvent(agg.lastEvent) {
			return a.lostLog(ctx, readQ(a.rt.h))
		}
	}
	a.adopt(fresh)
	return nil
}

// adopt übernimmt den Zustand von fresh in das bestehende Objekt.
func (a *Aggregate) adopt(fresh reflect.Value) {
	self, rt := a.self, a.rt
	reflect.ValueOf(self).Elem().Set(fresh.Elem())
	a.self, a.rt = self, rt
}

// pendingAppend ist ein Append auf dem Weg in den Log.
type pendingAppend struct {
	tenant   ID
	geo      string // aus dem Context, nach checkTop das Heimat-Geo des Aggregats
	top      int64  // Log-Spitze nach checkTop, 0 bei einem neuen Aggregat
	topEvent string // ID des Events an der Spitze
	now      time.Time
	events   []stagedEvent
	applied  bool      // Apply lief: der Zustand im Speicher ist dem Log voraus
	refs     []refLock // neue Verweise ohne Fremdschlüssel
	lastSeq  int64     // Geo-Sequenz des letzten Events
}

type stagedEvent struct {
	decl    *eventDecl
	payload any
	data    []byte
	eventID string
}

func (a *Aggregate) stage(payloads []any) ([]stagedEvent, error) {
	m := a.rt.m
	sts := make([]stagedEvent, len(payloads))
	for i, p := range payloads {
		v := reflect.ValueOf(p)
		if v.Kind() == reflect.Pointer {
			v = v.Elem()
			p = v.Interface()
		}
		decl := m.es.byType[v.Type()]
		if decl == nil {
			return nil, fmt.Errorf("orm: %s: Event-Typ %T ist nicht deklariert", m.name, p)
		}
		data, err := json.Marshal(p)
		if err != nil {
			return nil, fmt.Errorf("orm: Event %s serialisieren: %w", decl.name, err)
		}
		if err := checkJSON("Event "+decl.name, data, v.Type()); err != nil {
			return nil, err
		}
		if hasBigNumber(string(data)) {
			return nil, fmt.Errorf("%w: Event %s: JSON-Zahl mit mehr als %d Stellen", ErrInvalidValue, decl.name, maxJSONDigits)
		}
		// Apply bekommt, was auch das Falten später liest.
		stored, err := decodeCurrent(decl, data)
		if err != nil {
			return nil, err
		}
		sts[i] = stagedEvent{decl: decl, payload: stored, data: data, eventID: NewID().String()}
	}
	return sts, nil
}

// errHomeMoved: Das Aggregat ist während des Appends umgezogen.
var errHomeMoved = fmt.Errorf("orm: Aggregat ist umgezogen: %w", ErrVersionConflict)

// checkTop prüft optimistisch gegen die Log-Spitze: Sie muss genau das zuletzt
// angewandte Event sein, sonst schrieb jemand anderes oder das Log wurde ersetzt.
// Das Geo klebt ab dem ersten Event am Aggregat, unabhängig vom Context.
func (a *Aggregate) checkTop(ctx context.Context, q queryer, p *pendingAppend) error {
	p.top, p.topEvent = 0, ""
	top, found, err := a.logTop(ctx, q, p.tenant)
	switch {
	case err != nil:
		return err
	case !found && a.version == 0:
		return nil
	case !found:
		return a.lostLog(ctx, q)
	case top.version != a.version || a.otherEvent(top.eventID):
		return ErrVersionConflict
	}
	p.geo, p.top, p.topEvent = top.geo, top.version, top.eventID
	return nil
}

func (a *Aggregate) otherEvent(id string) bool { return a.lastEvent != "" && id != a.lastEvent }

// lostLog ist der Fehler zu einem geladenen Stand, den das Log nicht mehr trägt.
func (a *Aggregate) lostLog(ctx context.Context, q queryer) error {
	if err := a.checkOwner(ctx, q); err != nil {
		return err
	}
	return ErrVersionConflict
}

// checkOwner: Hat ein geladenes Aggregat kein eigenes Event im Log, darf unter
// seiner ID auch keines eines anderen Mandanten liegen. Sonst gehört der
// Context inzwischen einem anderen Mandanten.
func (a *Aggregate) checkOwner(ctx context.Context, q queryer) error {
	if !a.rt.m.tenanted() {
		return nil
	}
	var one int
	err := q.QueryRowContext(ctx, fmt.Sprintf(`SELECT 1 FROM %q WHERE aggregate_id = ? LIMIT 1`,
		esEventsTable(a.rt.m)), a.id.String()).Scan(&one)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil
	case err != nil:
		return err
	}
	return ErrNotFound
}

// logRow ist die Log-Zeile des i-ten Events in der Reihenfolge von logColumns.
func (a *Aggregate) logRow(p *pendingAppend, i int) ([]any, error) {
	st := p.events[i]
	full := a.rt.m.es.fullType(st.decl.name, st.decl.version)
	typeID, ok := a.rt.h.db().esTypes.idOf(full)
	if !ok {
		return nil, fmt.Errorf("orm: Event-Typ %q fehlt im Wörterbuch", full)
	}
	row := []any{a.id.String(), a.version + int64(i) + 1, p.geo, st.eventID, p.now.Format(timeFormat), typeID, string(st.data)}
	if a.rt.m.tenanted() {
		row = append(row, p.tenant.String())
	}
	return row, nil
}

func (a *Aggregate) applyStaged(p *pendingAppend) error {
	p.applied = true
	for i, st := range p.events {
		e := Event{Type: st.decl.name, Version: st.decl.version, Time: p.now, Seq: a.version + int64(i) + 1, Payload: st.payload}
		if err := a.self.(applier).Apply(e); err != nil {
			return fmt.Errorf("orm: %s.Apply: %w", a.rt.m.name, err)
		}
	}
	return nil
}

// applyChecked wendet die Events an und prüft enum, required und die Verweise,
// die sie gesetzt oder geändert haben, bevor etwas festgeschrieben ist.
func (a *Aggregate) applyChecked(ctx context.Context, h Handle, p *pendingAppend) error {
	d, m := h.db(), a.rt.m
	before, values, rv := a.refTargets(), a.ruledValues(), reflect.ValueOf(a.self).Elem()
	long := m.longTexts(rv)
	if err := a.applyStaged(p); err != nil {
		return err
	}
	if err := a.checkRules(values); err != nil {
		return err
	}
	for f, text := range m.longTexts(rv) {
		if long[f] != text {
			return limitError(m, f)
		}
	}
	check := &repo[Aggregate]{h: h, m: m}
	for f, target := range a.refTargets() {
		if target == before[f] || target.IsZero() {
			continue
		}
		if err := check.checkRef(ctx, f, reflect.ValueOf(target), p.tenant); err != nil {
			return err
		}
		if d.locksRef(f) {
			p.refs = append(p.refs, d.refLockOf(ctx, f, target, p.tenant))
		}
	}
	return nil
}

// ruledValue ist, was enum und required an einem Feld sehen.
type ruledValue struct {
	empty bool
	text  string // Wert eines enum-Felds
}

func (a *Aggregate) ruledValueOf(f *field) (reflect.Value, ruledValue) {
	v := reflect.ValueOf(a.self).Elem().FieldByIndex(f.index)
	out := ruledValue{empty: v.IsZero()}
	if len(f.enum) > 0 && (v.Kind() != reflect.Pointer || !v.IsNil()) {
		out.text = reflect.Indirect(v).String()
	}
	return v, out
}

func (a *Aggregate) ruledValues() map[*field]ruledValue {
	var out map[*field]ruledValue
	for _, f := range a.rt.m.fields {
		if !f.required && len(f.enum) == 0 {
			continue
		}
		if out == nil {
			out = map[*field]ruledValue{}
		}
		_, out[f] = a.ruledValueOf(f)
	}
	return out
}

// checkRules prüft nur, was dieser Append ändert: Werte aus alten Events gelten
// weiter. required gilt außerdem beim ersten Append.
func (a *Aggregate) checkRules(before map[*field]ruledValue) error {
	m := a.rt.m
	for _, f := range m.fields {
		old, ruled := before[f]
		if !ruled {
			continue
		}
		v, now := a.ruledValueOf(f)
		if f.required && now.empty && (a.version == 0 || !old.empty) {
			return fmt.Errorf("%w: %s.%s", ErrRequiredField, m.name, f.name)
		}
		if now != old {
			if err := checkEnum(m, f, v); err != nil {
				return err
			}
		}
	}
	return nil
}

// refTargets sind die Ziele der ref-Felder; der Nullwert heißt "kein Verweis".
func (a *Aggregate) refTargets() map[*field]ID {
	var out map[*field]ID
	for _, f := range a.rt.m.fields {
		if f.ref == nil {
			continue
		}
		if out == nil {
			out = map[*field]ID{}
		}
		var target ID
		v := reflect.ValueOf(a.self).Elem().FieldByIndex(f.index)
		if v.Kind() != reflect.Pointer {
			target = v.Interface().(ID)
		} else if !v.IsNil() {
			target = v.Elem().Interface().(ID)
		}
		out[f] = target
	}
	return out
}

// stateRow ist die Read-Model-Zeile nach Apply. Sie geht in derselben
// Transaktion wie die Events hinaus: Damit stimmt das Read-Model ab dem Commit
// auf jedem Knoten, ohne auf einen Worker zu warten. Der bleibt das Netz
// darunter (Reaktoren, Snapshots, Nachprojektion).
func (a *Aggregate) stateRow(p *pendingAppend) ([]any, error) {
	return a.rt.h.db().readModelRow(a.rt.m, a.id.String(), p.tenant, p.geo,
		reflect.ValueOf(a.self).Elem(), a.version+int64(len(p.events)))
}

// queueAppend überlässt das Schreiben der Warteschlange der Region.
func (a *Aggregate) queueAppend(ctx context.Context, p *pendingAppend) error {
	d := a.rt.h.db()
	if err := a.checkTop(ctx, d.qr(), p); err != nil {
		return err
	}
	if err := a.applyChecked(ctx, a.rt.h, p); err != nil {
		return err
	}
	for attempt := 1; ; attempt++ {
		err := a.enqueue(ctx, p)
		if attempt > appendRetries || !errors.Is(err, errHomeMoved) {
			return err
		}
		if err := a.checkTop(ctx, d.qr(), p); err != nil { // die neue Region
			return err
		}
	}
}

// enqueue reiht den angewandten Append in seiner Region ein und wartet.
func (a *Aggregate) enqueue(ctx context.Context, p *pendingAppend) error {
	job := &appendJob{aggregate: a.id.String(), tenant: p.tenant, top: p.top, topEvent: p.topEvent, refs: p.refs,
		done: make(chan struct{})}
	for i := range p.events {
		row, err := a.logRow(p, i)
		if err != nil {
			return err
		}
		job.events = append(job.events, row)
	}
	var err error
	if job.state, err = a.stateRow(p); err != nil {
		return err
	}
	job.size = jobSize(job.events, job.state)
	d := a.rt.h.db()
	err = d.appendQueue(a.rt.m, p.geo).submit(ctx, job)
	if errors.Is(err, errRunAlone) { // außerhalb des gemeinsamen Schreibers, mit der Frist des Aufrufers
		job.err = nil
		err = cmp.Or(d.appendTogether(ctx, a.rt.m, p.geo, []*appendJob{job}, 0), job.err)
	}
	if err != nil {
		return err
	}
	p.lastSeq = job.lastSeq
	return nil
}

func jobSize(events [][]any, state []any) (size int) {
	for _, row := range append(events, state) {
		for _, value := range row {
			switch v := value.(type) {
			case string:
				size += len(v)
			case []byte:
				size += len(v)
			}
		}
	}
	return size
}

// appendRetries: Unter echter Nebenläufigkeit können zwei Appends dieselbe
// Geo-Sequenz ziehen, wo das Backend keine Advisory-Sperren kennt.
const appendRetries = 8

// appendInTx schreibt in einer eigenen Transaktion. Wiederholt wird nur, solange
// Apply noch nicht lief: Danach trägt der Zustand im Speicher die Events schon,
// ein zweiter Durchlauf wendete sie doppelt an.
func (a *Aggregate) appendInTx(ctx context.Context, p *pendingAppend) error {
	d, log := a.rt.h.db(), esEventsTable(a.rt.m)
	for attempt := 1; ; attempt++ {
		err := d.txOnce(ctx, func(tx Tx) error { return a.writeAppend(ctx, tx, p) })
		if err == nil || p.applied || attempt > appendRetries || !isSeqCollision(err, log) && !isRetryable(err) {
			return err
		}
		time.Sleep(time.Duration(attempt) * 10 * time.Millisecond)
	}
}

// writeAppend schreibt in der laufenden Transaktion von h. Erst die
// Verweisziele und die eigene Zeile, dann die Region: Wer auf eine Zeile wartet,
// sperrt so keinen Schreiber aus.
func (a *Aggregate) writeAppend(ctx context.Context, h Handle, p *pendingAppend) error {
	d, m, q := a.rt.h.db(), a.rt.m, h.q()
	if err := a.checkTop(ctx, q, p); err != nil {
		return err
	}
	if err := a.applyChecked(ctx, h, p); err != nil {
		return err
	}
	if err := a.lockHome(ctx, q, p); err != nil {
		return err
	}
	last, err := a.lastSeqOnTop(ctx, q, p)
	if err != nil {
		return err
	}
	p.lastSeq = last
	for i := range p.events {
		row, err := a.logRow(p, i)
		if err != nil {
			return err
		}
		p.lastSeq++
		if _, err := q.ExecContext(ctx, m.es.sqlInsert, append(row, p.lastSeq)...); err != nil {
			return err
		}
	}
	state, err := a.stateRow(p)
	if err != nil {
		return err
	}
	return d.upsertReadModelRow(ctx, q, m, state)
}

// lockHome sperrt die Region des Aggregats. Erst sperren, dann lesen: In der
// Zwischenzeit kann ein anderer Append committet oder ein Umzug das Aggregat
// verlegt haben.
func (a *Aggregate) lockHome(ctx context.Context, q queryer, p *pendingAppend) error {
	d, m := a.rt.h.db(), a.rt.m
	for attempt := range appendRetries {
		if attempt > 0 { // die neue Region
			if err := a.checkTop(ctx, q, p); err != nil {
				return err
			}
		}
		if err := a.lockRegion(ctx, q, p); err != nil {
			return err
		}
		held, err := d.holdHome(ctx, q, m, a.id.String(), p.tenant, p.top, p.geo)
		if err != nil || held {
			return err
		}
	}
	return errHomeMoved
}

// lockRegion sperrt erst die eigene Read-Model-Zeile und dann die Region, wo
// möglich in einer Anweisung.
func (a *Aggregate) lockRegion(ctx context.Context, q queryer, p *pendingAppend) error {
	d, m := a.rt.h.db(), a.rt.m
	if p.top == 0 || d.dial.forUpdate() == "" || !d.dial.serializesAppends() {
		return d.dial.lockGeoSeq(ctx, q, esEventsTable(m), p.geo)
	}
	row, args := d.stateRowLock(m, p.geo, p.tenant, a.id.String())
	if d.dial.yugabyte() { // in einer Anweisung käme die Region zuerst
		if _, err := q.ExecContext(ctx, row, args...); err != nil {
			return err
		}
		return d.dial.lockGeoSeq(ctx, q, esEventsTable(m), p.geo)
	}
	_, err := q.ExecContext(ctx, `SELECT (`+row+`), pg_catalog.pg_advisory_xact_lock(?)`,
		append(args, advisoryKey(esEventsTable(m), p.geo))...)
	return err
}

// lastGeoSeq liest die letzte Geo-Sequenz einer Region.
func (d *DB) lastGeoSeq(ctx context.Context, q queryer, m *model, geo string) (last int64, err error) {
	cond, args := d.geoIs(geo, nil)
	err = q.QueryRowContext(ctx, m.es.sqlLastSeq+cond, args...).Scan(&last)
	return last, err
}

// lastSeqOnTop liest unter der Sperre die letzte Geo-Sequenz und prüft in
// derselben Anweisung, ob die gelesene Log-Spitze noch dieselbe ist.
func (a *Aggregate) lastSeqOnTop(ctx context.Context, q queryer, p *pendingAppend) (int64, error) {
	d, m := a.rt.h.db(), a.rt.m
	if p.top == 0 || d.dial.forUpdate() == "" { // SQLite: die Tx schreibt allein
		return d.lastGeoSeq(ctx, q, m, p.geo)
	}
	inTop, args := d.geoIs(p.geo, []any{a.id.String(), p.top, p.topEvent})
	inLog, args := d.geoIs(p.geo, args)
	var held int
	var last int64
	err := q.QueryRowContext(ctx, fmt.Sprintf(`SELECT (SELECT COUNT(*) FROM %[1]q
		WHERE aggregate_id = ? AND aggregate_seq = ? AND event_id = ? AND %[2]s), COALESCE(MAX(seq), 0)
		FROM %[1]q WHERE %[3]s`, esEventsTable(m), inTop, inLog), args...).Scan(&held, &last)
	if err == nil && held == 0 {
		err = ErrVersionConflict
	}
	return last, err
}

type logPos struct {
	version int64
	geo     string
	eventID string
}

// logTop liest Log-Spitze und Heimat-Geo des Aggregats. Im
// Heimat-Geo des Tenants zuerst — nur dort, damit eine fehlende Region
// den Append nicht aufhält. Fehlt ein bereits geladenes Aggregat dort, wird
// es in allen Regionen gesucht: sonst legte der Append es in der falschen
// Region neu an und das Geo-Pinning risse.
func (a *Aggregate) logTop(ctx context.Context, q queryer, tenant ID) (top logPos, found bool, err error) {
	d, m := a.rt.h.db(), a.rt.m
	owned, args := ownedBy(m, tenant, []any{a.id.String()})
	read := func(scope string) error {
		var owner string // sqlTop liest die Spalte mit
		return q.QueryRowContext(ctx, m.es.sqlTop+owned+scope+` ORDER BY aggregate_seq DESC LIMIT 1`, args...).
			Scan(&top.version, &top.geo, &owner, &top.eventID)
	}
	scope := ""
	if home, ok := d.homeGeo(ctx, m); ok {
		scope = ` AND "geo" = ` + sqlLit(home)
	}
	err = read(scope)
	if err == sql.ErrNoRows && a.version > 0 && scope != "" {
		err = read("")
	}
	if err == sql.ErrNoRows {
		return top, false, nil // neues Aggregat, Geo bleibt das aus dem Context
	}
	return top, err == nil, err
}

// --- Nachladen & Zeitreisen ---

// Refresh lädt das Aggregat neu (z. B. nach ErrVersionConflict).
func (a *Aggregate) Refresh(ctx context.Context, opts ...LoadOption) error {
	if a.rt == nil {
		return fmt.Errorf("orm: Aggregat nicht initialisiert — mit orm.New oder orm.Load erzeugen")
	}
	d := a.rt.h.db()
	m := a.rt.m
	var lo loadOpts
	for _, o := range opts {
		o(&lo)
	}
	tenant, err := d.esTenant(ctx, m)
	if err != nil {
		return err
	}
	if lo.wait {
		if err := d.waitForProjection(ctx, m, lo.pos, lo.timeout); err != nil {
			return err
		}
	}
	fresh := reflect.New(m.goType)
	freshAgg := wireAggregate(m, fresh.Interface(), a.rt.h, a.id)
	if err := d.foldInto(ctx, readQ(a.rt.h), m, freshAgg, tenant, d.homeGeoOr(ctx, m), 0, nil); err != nil {
		return err
	}
	if freshAgg.version == 0 {
		return ErrNotFound
	}
	a.adopt(fresh)
	return nil
}

// AtVersion liefert den Zustand nach Event version als neues Objekt (*T des Models).
func (a *Aggregate) AtVersion(ctx context.Context, version int64) (any, error) {
	return a.rebuild(ctx, version, nil)
}

// AtTime liefert den Zustand zu einem Zeitpunkt als neues Objekt (*T des Models).
func (a *Aggregate) AtTime(ctx context.Context, at time.Time) (any, error) {
	return a.rebuild(ctx, 0, &at)
}

func (a *Aggregate) rebuild(ctx context.Context, upToSeq int64, upToTime *time.Time) (any, error) {
	if a.rt == nil {
		return nil, fmt.Errorf("orm: Aggregat nicht initialisiert — mit orm.New oder orm.Load erzeugen")
	}
	d := a.rt.h.db()
	m := a.rt.m
	tenant, err := d.esTenant(ctx, m)
	if err != nil {
		return nil, err
	}
	if upToTime == nil && upToSeq < 1 {
		return nil, ErrNotFound // unterhalb der ersten Version gibt es keinen Stand
	}
	fresh := reflect.New(m.goType).Interface()
	freshAgg := wireAggregate(m, fresh, a.rt.h, a.id)
	if err := d.foldInto(ctx, readQ(a.rt.h), m, freshAgg, tenant, d.homeGeoOr(ctx, m), upToSeq, upToTime); err != nil {
		return nil, err
	}
	if freshAgg.version == 0 {
		return nil, ErrNotFound
	}
	return fresh, nil
}

// History liefert den Event-Strom dieses Aggregats als CloudEvents,
// aufsteigend nach Aggregat-Sequenz.
func (a *Aggregate) History(ctx context.Context) iter.Seq2[CloudEvent, error] {
	return func(yield func(CloudEvent, error) bool) {
		if a.rt == nil {
			yield(CloudEvent{}, fmt.Errorf("orm: Aggregat nicht initialisiert — mit orm.New oder orm.Load erzeugen"))
			return
		}
		d := a.rt.h.db()
		m := a.rt.m
		tenant, err := d.esTenant(ctx, m)
		if err != nil {
			yield(CloudEvent{}, err)
			return
		}
		// Chunkweise materialisieren: kein offener Cursor während der
		// Konsument arbeitet (SQLite hat eine Verbindung). Historie liest
		// transparent Hot + Archiv.
		var after int64
		for limit := eventPage; ; {
			query := fmt.Sprintf(`SELECT %s FROM %s WHERE aggregate_id = ? AND aggregate_seq > ?`,
				esEventSelect(m), esEventsFrom(m, true))
			args := []any{a.id.String(), after}
			if m.tenanted() {
				query += ` AND tenant_id = ?`
				args = append(args, tenant.String())
			}
			query, args = d.scopeToHome(ctx, m, query, args)
			query += fmt.Sprintf(` ORDER BY aggregate_seq LIMIT %d`, limit)
			batch, err := d.fetchEventRows(ctx, readQ(a.rt.h), m, query, args)
			if err != nil {
				yield(CloudEvent{}, err)
				return
			}
			if len(batch) == 0 {
				return
			}
			limit = d.nextPage(limit, batch)
			for _, r := range batch {
				ce, err := d.readEvent(ctx, readQ(a.rt.h), m, r)
				if err != nil {
					yield(CloudEvent{}, err)
					return
				}
				if !yield(ce, nil) {
					return
				}
				after = r.aggSeq
			}
		}
	}
}

// violatesIndex erkennt eine Constraint-Verletzung des Event-Logs am Namen.
//
// Bei Geo-Partitionierung meldet PG/YB den Index der PARTITION
// (conversation_events_geo_default_pkey), nicht den der Elterntabelle
// (conversation_events_pkey) — beide tragen aber Tabellennamen und Marker.
func violatesIndex(msg, eventsTable, marker string) bool {
	return strings.Contains(msg, eventsTable) && strings.Contains(msg, marker)
}

// classifyAppendErr mappt eine PK-Verletzung des Event-Logs (paralleler
// Append auf dasselbe Aggregat) auf ErrVersionConflict und übersetzt sonstige
// Verletzungen wie bei CRUD.
func classifyAppendErr(err error, eventsTable string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if violatesIndex(msg, eventsTable, "_pkey") || strings.Contains(msg, eventsTable+".aggregate_id") {
		return ErrVersionConflict
	}
	if onTable, primary := violatesTable(err, eventsTable); onTable && primary {
		return ErrVersionConflict
	}
	// Die Sequenzkollision ist kein vergebener Wert, sondern ein Fall zum Wiederholen.
	if onEventLog(err, eventsTable) {
		return err
	}
	return constraintErr(err, ErrInvalidReference)
}

// onEventLog: Der Fehler stammt aus dem Event-Log selbst. Lange Indexnamen
// nennen die Tabelle nicht vollständig, PostgreSQL meldet sie deshalb gesondert.
func onEventLog(err error, eventsTable string) bool {
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.TableName != "" {
		return strings.HasPrefix(pg.TableName, clipName(eventsTable, pgMaxName))
	}
	return strings.Contains(err.Error(), eventsTable)
}

// isSeqCollision erkennt eine Kollision auf dem Unique-Index (geo, seq) —
// zwei parallele Appends verschiedener Aggregate; wiederholbar.
func isSeqCollision(err error, eventsTable string) bool {
	msg := err.Error()
	if violatesIndex(msg, eventsTable, "geo_seq") || strings.Contains(msg, eventsTable+".geo") {
		return true
	}
	onTable, primary := violatesTable(err, eventsTable)
	return onTable && !primary // neben dem Primärschlüssel ist im Event-Log nur (geo, seq) eindeutig
}

// eventPage ist die Zeilenzahl einer Seite, solange pageBytes reicht.
const eventPage = 500

// nextPage verlangt nach einer an pageBytes abgeschnittenen Seite nur noch so
// viele Zeilen, wie passten: Der Rest käme sonst jedes Mal über die Leitung.
func (d *DB) nextPage(limit int, batch []eventRow) int {
	size := 0
	for _, r := range batch {
		size += len(r.data)
	}
	if size >= d.pageBytes {
		return len(batch)
	}
	return min(eventPage, limit*2)
}

// fetchEventRows liest eine Ergebnismenge ein, höchstens bis pageBytes an
// Daten, und schließt den Cursor.
func (d *DB) fetchEventRows(ctx context.Context, q queryer, m *model, query string, args []any) ([]eventRow, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []eventRow
	for size := 0; size < d.pageBytes && rows.Next(); {
		r, err := scanEventRow(m, rows)
		if err != nil {
			return nil, err
		}
		out, size = append(out, r), size+len(r.data)
	}
	return out, rows.Err()
}
