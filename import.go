package orm

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"slices"
	"time"
)

// Import spielt einen Export-Strom (Format von Export) zurück in einen
// Tenant. Damit wird aus der DSGVO-Auskunft eine Sicherung.
//
// Ersetzen, nicht mischen — und zwar mit erkennbarem Zwischenzustand:
// Der Tenant steht während des Imports auf Status "importing"; jeder
// Schreibzugriff scheitert in dieser Zeit mit ErrImportIncomplete. Bricht
// der Import ab, nachdem er gelöscht oder geschrieben hat, bleibt der Status
// stehen: der Tenant ist danach nachweislich unvollständig statt still halb
// gefüllt. Ein erneuter Import räumt den Rest weg und läuft von vorn —
// Wiederholen führt also zum korrekten Endstand.
//
// Je Tenant läuft ein Import oder Purge, ein zweiter bekommt ErrTenantBusy.
// Laufen weitere Instanzen, wartet der Import vor dem Leeren, bis deren
// Tenant-Cache verfallen ist. Ein Archive während des Imports bleibt gültig.
//
// Der Zielzustand des Tenants entscheidet über den Einstieg:
//
//   - active und leer   → Import
//   - active mit Daten  → ErrTenantNotEmpty (bewusst kein stilles Überschreiben)
//   - archived          → Bestand wird ersetzt (Archive nimmt keine Schreibzugriffe an)
//   - importing         → Wiederaufnahme, Rest wird verworfen
//
// Weitere Zusagen:
//
//   - Verschlüsselte Felder liegen im Export im Klartext (Auskunft) und
//     werden mit dem AKTUELLEN Schlüssel der Zieldatenbank neu
//     verschlüsselt. Ein Import ist damit nebenbei der Weg für einen
//     Schlüsselwechsel.
//   - Geo: es gilt die Heimatregion des Ziels, nicht die des Exports —
//     dieselbe Semantik wie MoveTenant. Bei mehreren Regionen ist
//     orm.WithGeo Pflicht (ErrNoGeo), sonst zerstreute ein Rückspielen
//     die Daten wieder über die Regionen.
//   - Read-Models werden NICHT aus dem Strom übernommen, sondern aus den
//     importierten Events neu projiziert — sie sind abgeleiteter Zustand,
//     und nur so ist das Ergebnis garantiert konsistent.
//   - Events landen am Ende der Geo-Sequenz der Zielregion. Ein Append
//     nach dem Import setzt damit nahtlos fort, und Projektionen sehen
//     die importierten Events als Nachzügler (at-least-once).
//   - Der Vorgang wird in ormpp_schema_history auditiert (wie Purge).
func (t *TenantRegistry) Import(ctx context.Context, id ID, r io.Reader, opts ...ImportOption) error {
	d := t.d
	if !d.migrated {
		return fmt.Errorf("orm: Migrate muss vor Import laufen")
	}
	job, err := t.newImportJob(ctx, id, opts)
	if err != nil {
		return err
	}
	held, release, err := t.claimTenant(ctx, id)
	if err != nil {
		return err
	}
	defer release()
	if err := job.replace(held, r); err != nil {
		return err
	}
	_, err = d.q().ExecContext(ctx, `
		INSERT INTO ormpp_schema_history (version, phase_from, phase_to, applied_at, applied_by)
		VALUES (?, 'tenant-import', ?, ?, ?)`,
		d.schemaVersion, id.String(), nowUTC().Format(timeFormat), d.instanceID.String())
	return err
}

// importJob ist der Import eines belegten Tenants.
type importJob struct {
	t             *TenantRegistry
	id            ID
	geo, replicas string
	cfg           importCfg

	token    string // kennzeichnet die eigene Marke
	previous string // Status vor dem Import
	changed  bool   // es wurde schon gelöscht oder geschrieben
}

func (t *TenantRegistry) newImportJob(ctx context.Context, id ID, opts []ImportOption) (*importJob, error) {
	d := t.d
	j := &importJob{t: t, id: id, token: NewID().String()}
	for _, o := range opts {
		o(&j.cfg)
	}
	var err error
	if j.geo, err = d.dataGeo(ctx); err != nil {
		return nil, err
	}
	// GeoFlexible: die Replikat-Liste kommt wie bei jedem anderen Schreiben
	// aus dem Context (der Export trägt sie nicht — sie ist Platzierung,
	// keine Nutzdaten).
	g, _ := geoFrom(ctx)
	if j.replicas, err = d.replicasJSON(g); err != nil {
		return nil, err
	}
	return j, nil
}

// replace markiert den Tenant, leert ihn und schreibt den Strom hinein.
func (j *importJob) replace(ctx context.Context, r io.Reader) error {
	info, err := j.t.Get(ctx, j.id)
	if err != nil {
		return err
	}
	hasData, err := j.t.d.tenantHasData(ctx, j.id)
	if err != nil {
		return err
	}
	if info.Status == "active" && hasData != "" {
		return errNotEmpty(hasData)
	}
	j.previous = info.Status
	if err := j.mark(ctx); err != nil {
		return err
	}
	if err := j.write(ctx, r); err != nil {
		j.abandon(ctx)
		return err
	}
	return j.unmark(ctx, "")
}

func errNotEmpty(table string) error {
	return fmt.Errorf("%w: %s hält noch Zeilen — Tenant vorher archivieren (Import ersetzt dann) oder purgen",
		ErrTenantNotEmpty, table)
}

func (j *importJob) write(ctx context.Context, r io.Reader) error {
	if err := j.t.awaitStaleCaches(ctx); err != nil {
		return err
	}
	if err := j.clear(ctx); err != nil {
		return err
	}
	return j.t.runImport(ctx, j, r)
}

// clear leert den Tenant. Ein aktiver muss noch leer sein: bis hierhin konnte
// eine Instanz mit altem Cache schreiben.
func (j *importJob) clear(ctx context.Context) error {
	d := j.t.d
	hasData, err := d.tenantHasData(ctx, j.id)
	if err != nil {
		return err
	}
	if j.previous == "active" {
		if hasData != "" {
			return errNotEmpty(hasData)
		}
		return nil
	}
	err = d.Tx(ctx, func(tx Tx) error {
		if err := j.fence(ctx, tx.q()); err != nil {
			return err
		}
		return d.deleteTenantData(ctx, tx, j.id)
	})
	if err == nil && hasData != "" {
		j.changed = true
	}
	return err
}

// ImportOption konfiguriert einen Import.
type ImportOption func(*importCfg)

type importCfg struct{ allowDrift bool }

// AllowSchemaDrift lässt einen Export zu, dessen Schemastand nicht dem
// aktuellen entspricht. Ohne diese Option lehnt Import ab
// (ErrExportSchemaMismatch) — ein 35 Tage alter Sicherungspunkt überlebt
// leicht zwei Releases, und Zeilen eines fremden Schemas still
// einzuspielen ist der teuerste aller Fehler.
//
// Mit der Option gilt: Event-Payloads laufen ohnehin durch die
// vorhandene Upcaster-Kette (die Typen müssen deklariert sein, sonst
// ErrUnknownEventType); Zeilen werden über die Feldnamen zugeordnet —
// entfallene Felder fallen weg, neue bleiben leer.
func AllowSchemaDrift() ImportOption { return func(c *importCfg) { c.allowDrift = true } }

const importBatch = 500

// importRecord ist eine Zeile des Export-Stroms.
type importRecord struct {
	Type  string          `json:"type"`
	Model string          `json:"model"`
	Data  json.RawMessage `json:"data"`

	Hidden map[string]json.RawMessage `json:"hidden"` // Felder mit json:"-"

	// Kopfzeile (seit v1.2.0; ältere Exporte tragen sie nicht).
	SchemaVersion *int   `json:"schema_version"`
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
}

// pending sammelt einen Stapel, der in EINER Transaktion landet — der
// Strom wird nie ganz in den Speicher gelesen (Exporte großer Tenants
// sind hunderte MB).
type pending struct {
	rows   []pendingRow
	events []pendingEvent
	snaps  []pendingSnap
	links  []selfLink // bis zum Ende des Imports
}

// selfLink ist eine Referenz auf das eigene Model. Ihr Ziel kann später im
// Strom stehen, darum wird sie erst nach allen Zeilen gesetzt.
type selfLink struct {
	m      *model
	column string
	pk     any
	target any
}

// pendingRow ist eine Zeile in der Spaltenreihenfolge von m.sqlc.rows.
type pendingRow struct {
	m    *model
	vals []any
}

type pendingEvent struct {
	m        *model
	aggID    string
	aggSeq   int64
	eventID  string
	occurred string
	typeID   int64
	data     string
}

type pendingSnap struct {
	m *model
	s importSnapshot
}

func (p *pending) len() int { return len(p.rows) + len(p.events) + len(p.snaps) }

func (t *TenantRegistry) runImport(ctx context.Context, j *importJob, r io.Reader) error {
	d, id, geo, replicas, cfg := t.d, j.id, j.geo, j.replicas, j.cfg
	dec := json.NewDecoder(r)
	var p pending
	esSeen := map[*model]bool{}
	first := true
	// Nur Exporte ab v1.2.0 tragen eine Schlusszeile; ältere sind auf
	// Vollständigkeit nicht prüfbar.
	terminated, sawEnd := false, false

	for {
		var rec importRecord
		if err := dec.Decode(&rec); err == io.EOF {
			break
		} else if err != nil {
			return fmt.Errorf("orm: Import: Strom lesen: %w", err)
		}
		if first {
			if rec.Type != "tenant" {
				return fmt.Errorf("orm: Import: erste Zeile ist %q, erwartet die Kopfzeile \"tenant\"", rec.Type)
			}
			if err := d.checkExportSchema(rec, cfg); err != nil {
				return err
			}
			terminated = rec.SchemaVersion != nil
			first = false
			continue
		}
		switch {
		case rec.Type == "tenant":
			return fmt.Errorf("orm: Import: zweite Kopfzeile im Strom")
		case rec.Type == "end":
			sawEnd = true
			continue
		case sawEnd:
			return fmt.Errorf("orm: Import: Sätze nach der Schlusszeile")
		}

		m := d.reg.byName[rec.Model]
		if m == nil {
			return fmt.Errorf("orm: Import: Model %q ist nicht registriert", rec.Model)
		}
		if !m.tenanted() {
			return fmt.Errorf("orm: Import: Model %q ist TenantFree und gehört nicht in einen Tenant-Export", rec.Model)
		}
		switch rec.Type {
		case "row":
			// Read-Model-Zeilen sind abgeleitet: sie werden aus den
			// importierten Events neu projiziert, nicht übernommen.
			if m.kind == kindEventSourced {
				continue
			}
			pr, err := d.importRow(m, rec.Data, rec.Hidden, id, geo, replicas)
			if err != nil {
				return err
			}
			p.links = append(p.links, pr.detachSelfLinks()...)
			p.rows = append(p.rows, pr)
		case "event":
			pe, err := d.importEvent(m, rec.Data)
			if err != nil {
				return err
			}
			p.events = append(p.events, pe)
			esSeen[m] = true
		case "snapshot":
			var s importSnapshot
			if err := json.Unmarshal(rec.Data, &s); err != nil {
				return fmt.Errorf("orm: Import: Snapshot %s: %w", m.name, err)
			}
			p.snaps = append(p.snaps, pendingSnap{m: m, s: s})
			esSeen[m] = true
		default:
			return fmt.Errorf("orm: Import: unbekannter Satztyp %q", rec.Type)
		}

		if p.len() >= importBatch {
			if err := j.flush(ctx, &p); err != nil {
				return err
			}
		}
	}
	if first {
		return fmt.Errorf("orm: Import: leerer Strom (keine Kopfzeile)")
	}
	if terminated && !sawEnd {
		return fmt.Errorf("%w: Schlusszeile fehlt — der Strom ist abgeschnitten", ErrImportIncomplete)
	}
	if err := j.flush(ctx, &p); err != nil {
		return err
	}
	for part := range slices.Chunk(p.links, importBatch) {
		err := d.Tx(ctx, func(tx Tx) error {
			if err := j.fence(ctx, tx.q()); err != nil {
				return err
			}
			return restoreSelfLinks(ctx, tx.q(), part)
		})
		if err != nil {
			return err
		}
	}

	// Read-Models aus den importierten Events aufbauen.
	for m := range esSeen {
		if err := d.reprojectTenant(ctx, m, id, geo); err != nil {
			return fmt.Errorf("orm: Import: Read-Model %s aufbauen: %w", m.name, err)
		}
	}
	return nil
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
	if sum := d.reg.checksum(); rec.Models != "" && rec.Models != sum {
		return fmt.Errorf("%w: Modelle weichen ab (Export %s, Anlage %s) bei gleicher Schemaversion %d",
			ErrExportSchemaMismatch, rec.Models, sum, d.schemaVersion)
	}
	return nil
}

// importRow dekodiert eine Zeile und kodiert sie für das Ziel — dabei
// werden encrypted-Felder mit dem aktuellen Schlüssel neu verschlüsselt.
func (d *DB) importRow(m *model, raw json.RawMessage, hidden map[string]json.RawMessage, tenant ID, geo, replicas string) (pendingRow, error) {
	inst := reflect.New(m.goType)
	if err := json.Unmarshal(raw, inst.Interface()); err != nil {
		return pendingRow{}, fmt.Errorf("orm: Import: Zeile %s: %w", m.name, err)
	}
	rv := inst.Elem()
	for _, f := range m.fields {
		data, ok := hidden[f.name]
		if !ok || !f.jsonSkip {
			continue
		}
		if err := json.Unmarshal(data, rv.FieldByIndex(f.index).Addr().Interface()); err != nil {
			return pendingRow{}, fmt.Errorf("orm: Import: Zeile %s.%s: %w", m.name, f.name, err)
		}
	}
	vals := make([]any, 0, len(m.fields)+3)
	cell := m.cell(tenant, rv.FieldByIndex(m.pk.index).Interface().(ID).String())
	for _, f := range m.fields {
		v, err := encodeField(d, f, cell, rv.FieldByIndex(f.index))
		if err != nil {
			return pendingRow{}, fmt.Errorf("orm: Import: Zeile %s.%s: %w", m.name, f.name, err)
		}
		vals = append(vals, v)
	}
	// Lookup-Indizes sind abgeleitete Daten: beim Import mit dem AKTUELLEN
	// Schlüssel neu berechnen — ein Import ist damit nebenbei der Weg, die
	// Indizes nach einem Schlüsselwechsel nachzuziehen.
	for _, f := range m.lookups {
		v, err := encodeLookup(d, f, rv.FieldByIndex(f.index))
		if err != nil {
			return pendingRow{}, fmt.Errorf("orm: Import: Zeile %s.%s (lookup): %w", m.name, f.name, err)
		}
		vals = append(vals, v)
	}
	vals = append(vals, tenant.String(), geo)
	if m.opts.geoMode == geoFlexible {
		vals = append(vals, replicas)
	}
	// Vor detachSelfLinks: nach restoreSelfLinks stimmt der Hash.
	if m.opts.verified {
		mac, err := d.sealValues(m, cell, vals)
		if err != nil {
			return pendingRow{}, err
		}
		vals = append(vals, mac)
	}
	return pendingRow{m: m, vals: vals}, nil
}

// detachSelfLinks nimmt gesetzte Selbstreferenzen aus der Zeile heraus.
func (p *pendingRow) detachSelfLinks() []selfLink {
	var links []selfLink
	for i, f := range p.m.fields { // damit beginnen auch die Spalten
		if f.ref == p.m && f.nullable && p.vals[i] != nil {
			links = append(links, selfLink{m: p.m, column: f.column, target: p.vals[i]})
			p.vals[i] = nil
		}
	}
	for i := range links {
		links[i].pk = p.vals[p.m.pkPos]
	}
	return links
}

func restoreSelfLinks(ctx context.Context, q queryer, links []selfLink) error {
	for _, l := range links {
		if _, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE %q SET %q = ? WHERE %q = ?`,
			l.m.table, l.column, l.m.pk.column), l.target, l.pk); err != nil {
			return fmt.Errorf("orm: Import: %s.%s setzen: %w", l.m.name, l.column, err)
		}
	}
	return nil
}

func (d *DB) importEvent(m *model, raw json.RawMessage) (pendingEvent, error) {
	var ev importEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		return pendingEvent{}, fmt.Errorf("orm: Import: Event %s: %w", m.name, err)
	}
	typeID, ok := d.esTypes.idOf(ev.Type)
	if !ok {
		return pendingEvent{}, fmt.Errorf("%w: %q (%s) — der Typ ist in dieser Anlage nicht deklariert",
			ErrUnknownEventType, ev.Type, m.name)
	}
	if ev.Subject == "" || ev.AggregateSeq < 1 {
		return pendingEvent{}, fmt.Errorf("orm: Import: Event %s ohne Aggregat-Bezug (subject=%q, aggregateseq=%d)",
			m.name, ev.Subject, ev.AggregateSeq)
	}
	return pendingEvent{
		m: m, aggID: ev.Subject, aggSeq: ev.AggregateSeq, eventID: ev.ID,
		occurred: ev.Time.UTC().Format(timeFormat), typeID: typeID, data: string(ev.Data),
	}, nil
}

// insertPending schreibt Zeilen in ihrer Reihenfolge; aufeinander folgende
// desselben Models gehen zusammen.
func insertPending(ctx context.Context, h Handle, rows []pendingRow) error {
	for len(rows) > 0 {
		first := rows[0]
		var vals [][]any
		for len(rows) > 0 && rows[0].m == first.m {
			vals, rows = append(vals, rows[0].vals), rows[1:]
		}
		if err := insertRows(ctx, h, first.m.sqlc.rows, vals); err != nil {
			return fmt.Errorf("orm: Import: %s einfügen: %w", first.m.name, err)
		}
	}
	return nil
}

// insertEvents hängt Events in ihrer Reihenfolge ans Ende der Zielregion.
func (d *DB) insertEvents(ctx context.Context, tx Tx, events []pendingEvent, tenant ID, geo string) error {
	rows := map[*model][][]any{}
	for _, e := range events {
		row := []any{e.aggID, e.aggSeq, geo, e.eventID, e.occurred, e.typeID, e.data}
		if e.m.tenanted() {
			row = append(row, tenant.String())
		}
		rows[e.m] = append(rows[e.m], row)
	}
	for _, m := range d.reg.ordered {
		if len(rows[m]) == 0 {
			continue
		}
		if err := d.dial.lockGeoSeq(ctx, tx.q(), esEventsTable(m), geo); err != nil {
			return err
		}
		top, err := d.lastGeoSeq(ctx, tx.q(), m, geo)
		if err != nil {
			return err
		}
		for i := range rows[m] {
			top++
			rows[m][i] = append(rows[m][i], top)
		}
		if err := insertRows(ctx, tx, m.es.rows, rows[m]); err != nil {
			return fmt.Errorf("orm: Import: Events von %s einfügen: %w", m.name, err)
		}
	}
	return nil
}

// flush schreibt einen Stapel in einer Transaktion. Die Geo-Sequenz
// der Events wird erst hier vergeben — am Ende der Zielregion, wie beim
// Umzug (siehe moveEvents).
func (j *importJob) flush(ctx context.Context, p *pending) error {
	d, tenant, geo := j.t.d, j.id, j.geo
	if p.len() == 0 {
		return nil
	}
	err := d.Tx(ctx, func(tx Tx) error {
		q := tx.q()
		if err := j.fence(ctx, q); err != nil {
			return err
		}
		if err := insertPending(ctx, tx, p.rows); err != nil {
			return err
		}
		if err := d.insertEvents(ctx, tx, p.events, tenant, geo); err != nil {
			return err
		}
		for _, s := range p.snaps {
			cols := []string{"aggregate_id", "aggregate_seq", "geo", "taken_at", "state"}
			vals := []any{s.s.AggregateID, s.s.AggregateSeq, geo, s.s.TakenAt, []byte(s.s.State)}
			if s.m.tenanted() {
				cols = append(cols, "tenant_id")
				vals = append(vals, tenant.String())
			}
			if _, err := q.ExecContext(ctx, insertSQL(esSnapsTable(s.m), cols), vals...); err != nil {
				return fmt.Errorf("orm: Import: Snapshot %s einfügen: %w", s.m.name, err)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	j.changed = true
	p.rows, p.events, p.snaps = nil, nil, nil
	return nil
}

// reprojectTenant baut das Read-Model eines ES-Models für einen Tenant aus
// den Events auf. Erst die Aggregat-Liste einsammeln, dann schreiben: der
// Lese-Cursor darf nicht offen bleiben, während geschrieben wird (SQLite
// hat genau eine Schreibverbindung).
func (d *DB) reprojectTenant(ctx context.Context, m *model, tenant ID, geo string) error {
	query := fmt.Sprintf(`SELECT DISTINCT "aggregate_id" FROM %q
		WHERE "tenant_id" = ? AND "aggregate_id" > ? ORDER BY "aggregate_id" LIMIT %d`,
		esEventsTable(m), importBatch)
	cursor := ""
	for {
		rows, err := d.qr().QueryContext(ctx, query, tenant.String(), cursor)
		if err != nil {
			return err
		}
		var ids []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, s)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		cursor = ids[len(ids)-1]
		err = d.Tx(ctx, func(tx Tx) error {
			for _, aggID := range ids {
				if err := d.projectAggregate(ctx, tx.q(), m, aggID, tenant, geo); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
}

// tenantHasData liefert die erste Tabelle, die noch Zeilen des Tenants hält.
func (d *DB) tenantHasData(ctx context.Context, id ID) (string, error) {
	for _, tbl := range d.tenantTables() {
		var n int
		if err := d.qr().QueryRowContext(ctx,
			fmt.Sprintf(`SELECT COUNT(*) FROM %q WHERE "tenant_id" = ?`, tbl), id.String()).Scan(&n); err != nil {
			return "", err
		}
		if n > 0 {
			return tbl, nil
		}
	}
	return "", nil
}

// tenantTables listet alle Tabellen mit tenant_id — in Löschreihenfolge
// (Abhängige vor Zielen).
func (d *DB) tenantTables() []string {
	ordered, err := d.reg.sortedByDeps()
	if err != nil {
		ordered = d.reg.ordered
	}
	var out []string
	for i := len(ordered) - 1; i >= 0; i-- {
		m := ordered[i]
		if !m.tenanted() {
			continue
		}
		out = append(out, m.table)
		if m.kind == kindEventSourced {
			out = append(out, esEventsTable(m), esArchiveTable(m), esSnapsTable(m))
		}
	}
	return out
}

// deleteTenantData löscht die Nutzdaten eines Tenants inklusive der
// Alt-Tabellen einer laufenden Migration.
func (d *DB) deleteTenantData(ctx context.Context, tx Tx, id ID) error {
	tid := id.String()
	for _, m := range d.reg.ordered {
		if m.tenanted() && m.kind == kindCRUD {
			if err := unlinkSelfRefs(ctx, tx.q(), m, m.table, tid); err != nil {
				return err
			}
		}
	}
	for _, tbl := range d.tenantTables() {
		if _, err := tx.q().ExecContext(ctx,
			fmt.Sprintf("DELETE FROM %q WHERE tenant_id = ?", tbl), tid); err != nil {
			return fmt.Errorf("orm: %s leeren: %w", tbl, err)
		}
	}
	for _, m := range d.reg.ordered {
		if m.kind == kindEventSourced && m.tenanted() {
			if err := d.capCheckpoints(ctx, tx.q(), m); err != nil {
				return err
			}
		}
	}
	d.dwMu.Lock()
	active := d.activeReplace
	d.dwMu.Unlock()
	for tbl, cr := range active {
		if !cr.oldM.tenanted() {
			continue
		}
		if err := unlinkSelfRefs(ctx, tx.q(), cr.oldM, tbl, tid); err != nil {
			return err
		}
		if _, err := tx.q().ExecContext(ctx,
			fmt.Sprintf("DELETE FROM %q WHERE tenant_id = ?", tbl), tid); err != nil {
			return fmt.Errorf("orm: Alt-Tabelle %s leeren: %w", tbl, err)
		}
	}
	return nil
}

// unlinkSelfRefs löst die restrict-Verweise eines Models auf sich selbst:
// SQLite prüft sie je gelöschter Zeile und nicht erst am Ende der Anweisung.
func unlinkSelfRefs(ctx context.Context, q queryer, m *model, table, tenant string) error {
	for _, f := range m.fields {
		if f.ref != m || !f.nullable || f.refOn != odRestrict {
			continue
		}
		if _, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE %q SET %q = NULL WHERE tenant_id = ?`,
			table, f.column), tenant); err != nil {
			return fmt.Errorf("orm: %s.%s lösen: %w", table, f.column, err)
		}
	}
	return nil
}
