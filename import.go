package orm

import (
	"context"
	"fmt"
	"io"
	"slices"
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
//   - Jeder Satz wird vor dem Schreiben geprüft (ErrInvalidExport): gültige
//     IDs, Jahre 0 bis 9999, lesbare Payloads und Snapshots, Ereignisse je
//     Aggregat lückenlos ab 1.
//   - Ein Aggregat gehört über alle Regionen nur einem Tenant; sonst
//     ErrUniqueConflict.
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
	return j.load(ctx, r)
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

// selfLink ist eine Referenz auf das eigene Model. Ihr Ziel kann später im
// Strom stehen, darum wird sie erst nach allen Zeilen gesetzt.
type selfLink struct {
	m      *model
	column string
	pk     any
	target any
}

// load schreibt den Strom in den geleerten Tenant.
func (j *importJob) load(ctx context.Context, r io.Reader) error {
	d := j.t.d
	var links []selfLink
	esSeen := map[*model]bool{}
	err := j.stream(r).batches(func(p *pending) error {
		for i := range p.rows {
			links = append(links, p.rows[i].detachSelfLinks()...)
		}
		for _, e := range p.events {
			esSeen[e.m] = true
		}
		return j.flush(ctx, p)
	})
	if err != nil {
		return err
	}
	for part := range slices.Chunk(links, importBatch) {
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
		if err := d.reprojectTenant(ctx, m, j.id, j.geo); err != nil {
			return fmt.Errorf("orm: Import: Read-Model %s aufbauen: %w", m.name, err)
		}
	}
	return nil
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
		rows[e.m] = append(rows[e.m],
			[]any{e.aggID, e.aggSeq, geo, e.eventID, e.occurred, e.typeID, e.data, tenant.String()})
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
	err := d.Tx(ctx, func(tx Tx) error {
		q := tx.q()
		if err := j.fence(ctx, q); err != nil {
			return err
		}
		if err := j.claimAggregates(ctx, q, p); err != nil {
			return err
		}
		if err := insertPending(ctx, tx, p.rows); err != nil {
			return err
		}
		if err := d.insertEvents(ctx, tx, p.events, tenant, geo); err != nil {
			return err
		}
		return insertSnapshots(ctx, q, p.snaps, tenant, geo)
	})
	if err == nil {
		j.changed = true
	}
	return err
}

func insertSnapshots(ctx context.Context, q queryer, snaps []pendingSnap, tenant ID, geo string) error {
	cols := []string{"aggregate_id", "aggregate_seq", "geo", "taken_at", "state", "tenant_id"}
	for _, s := range snaps {
		if _, err := q.ExecContext(ctx, insertSQL(esSnapsTable(s.m), cols),
			s.aggID, s.aggSeq, geo, s.takenAt, s.state, tenant.String()); err != nil {
			return fmt.Errorf("orm: Import: Snapshot %s einfügen: %w", s.m.name, err)
		}
	}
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
