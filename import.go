package orm

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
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
// Vor jeder Änderung wird der ganze Strom geprüft, samt Falten der Aggregate:
// Scheitert er, bleibt der Tenant, wie er war. Ein io.ReadSeeker wird dafür
// zweimal gelesen, sonst wandert der Strom verschlüsselt in eine Zwischendatei
// (os.TempDir).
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
//   - Read-Models und Snapshots werden NICHT aus dem Strom übernommen: Die
//     Read-Models entstehen aus den importierten Events, Snapshots legt der
//     Worker an. Nur so ist das Ergebnis garantiert konsistent.
//   - Events landen am Ende der Geo-Sequenz der Zielregion. Ein Append
//     nach dem Import setzt damit nahtlos fort, und Projektionen sehen
//     die importierten Events als Nachzügler (at-least-once).
//   - Jeder Satz wird vor dem Schreiben geprüft (ErrInvalidExport): gültige
//     IDs, Jahre 0 bis 9999, lesbare Payloads und Snapshots, Ereignisse je
//     Aggregat beieinander und lückenlos ab 1, speicherbare Werte, enum und
//     unique, höchstens 64 MiB je Satz.
//   - Aggregate, Zeilen- und Ereignis-IDs gehören über alle Regionen nur einem
//     Tenant; sonst ErrUniqueConflict. Von zwei gleichzeitigen Importen mit
//     denselben IDs gelingt höchstens der zuerst fertige.
//   - Verweise gelten nur innerhalb des Tenants (ErrInvalidReference). Ein
//     Ziel, das es nirgends gibt und auf das kein Fremdschlüssel zeigt
//     (ES-Aggregat, partitioniertes Ziel), ist ein verwaister Verweis aus dem
//     Bestand: er wird übernommen und am Ende mit slog.Warn gemeldet.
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
	job.reportOrphans()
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

	orphans  map[string]int // übernommene Verweise ohne Ziel je Model.Feld
	token    string         // kennzeichnet die eigene Marke
	previous string         // Status vor dem Import
	cleared  bool           // der Tenant ist geleert, alles darin stammt vom Import
	digest   []byte         // Prüfsumme des geprüften Stroms
	changed  bool           // es wurde schon gelöscht oder geschrieben
	touched  bool           // der Import hat versucht zu löschen oder zu schreiben
	hadData  bool           // der Tenant hielt unmittelbar davor Daten

	olderTypes map[string]bool // ältere Ereignisversionen, die noch ins Wörterbuch müssen
	eventIDs   map[ID]bool     // die eingespielten Ereignisse
}

func (t *TenantRegistry) newImportJob(ctx context.Context, id ID, opts []ImportOption) (*importJob, error) {
	d := t.d
	j := &importJob{t: t, id: id, token: NewID().String(), orphans: map[string]int{}, olderTypes: map[string]bool{}}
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

// replace markiert den Tenant, leert ihn und schreibt den Strom hinein. Hält
// der Tenant Daten, muss vorher der ganze Strom bestehen.
func (j *importJob) replace(ctx context.Context, r io.Reader) error {
	info, err := j.t.Get(ctx, j.id)
	if err != nil {
		return err
	}
	hasData, err := j.t.d.tenantHasData(ctx, j.t.d.qr(), j.id)
	if err != nil {
		return err
	}
	if info.Status == "active" && hasData != "" {
		return errNotEmpty(hasData)
	}
	replay, done, err := checkThenReplay(r, func(r io.Reader) error { return j.checkStream(ctx, r) })
	if err != nil {
		return err
	}
	defer done()
	if err := j.registerOlderTypes(ctx); err != nil {
		return err
	}
	j.previous = info.Status
	if err := j.mark(ctx); err != nil {
		return err
	}
	err = j.write(ctx, replay)
	if err == nil {
		err = j.unmark(ctx, "", j.recheckEventIDs)
	}
	if err != nil {
		j.discardEvents(ctx)
		j.abandon(ctx)
	}
	return err
}

// registerOlderTypes trägt die älteren Versionen des geprüften Stroms ein.
func (j *importJob) registerOlderTypes(ctx context.Context) error {
	if len(j.olderTypes) == 0 {
		return nil
	}
	dict, err := j.t.d.registerEventTypes(ctx, slices.Sorted(maps.Keys(j.olderTypes)))
	if err != nil {
		return err
	}
	j.t.d.esTypes.merge(dict)
	return nil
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
	j.cleared = true
	return j.load(ctx, r)
}

// discardEvents nimmt nach einem Abbruch die geschriebenen Ereignisse samt
// Abgeleitetem wieder heraus: Im gemeinsamen Log falteten Worker sie sonst weiter.
func (j *importJob) discardEvents(ctx context.Context) {
	if !j.cleared {
		return
	}
	ctx = context.WithoutCancel(ctx)
	err := j.t.d.Tx(ctx, func(tx Tx) error {
		if err := j.fence(ctx, tx.q()); err != nil {
			return err
		}
		return j.t.d.deleteEventData(ctx, tx.q(), j.id)
	})
	if err != nil {
		slog.Warn("orm: Import: Ereignisse des Abbruchs bleiben liegen", "tenant", j.id, "error", err)
	}
}

// clear leert den Tenant. Ein aktiver muss noch leer sein: bis hierhin konnte
// eine Instanz mit altem Cache schreiben.
func (j *importJob) clear(ctx context.Context) error {
	d := j.t.d
	hasData, err := d.tenantHasData(ctx, d.qr(), j.id)
	if err != nil {
		return err
	}
	if j.previous == "active" && hasData != "" {
		return errNotEmpty(hasData)
	}
	j.touched, j.hadData = true, hasData != ""
	if j.previous == "active" {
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

type importCfg struct{ allowDrift, allowUnsigned bool }

// AllowUnsigned lässt einen Auszug zu, der keine Unterschrift trägt (älterer
// Stand) oder dessen Schlüssel diese Anlage nicht kennt. Eine Unterschrift, die
// bei bekanntem Schlüssel nicht passt, wird immer abgelehnt.
func AllowUnsigned() ImportOption { return func(c *importCfg) { c.allowUnsigned = true } }

// AllowSchemaDrift lässt einen Export zu, dessen Schemastand nicht dem
// aktuellen entspricht. Ohne diese Option lehnt Import ab
// (ErrExportSchemaMismatch) — ein 35 Tage alter Sicherungspunkt überlebt
// leicht zwei Releases, und Zeilen eines fremden Schemas still
// einzuspielen ist der teuerste aller Fehler.
//
// Mit der Option gilt: Event-Payloads laufen ohnehin durch die
// vorhandene Upcaster-Kette (Name und Präfix müssen deklariert und die Kette
// vollständig sein, sonst ErrUnknownEventType); Zeilen werden über die Feldnamen zugeordnet —
// entfallene Felder fallen weg, neue bleiben leer.
func AllowSchemaDrift() ImportOption { return func(c *importCfg) { c.allowDrift = true } }

const importBatch = 500

// load schreibt den Strom in den geleerten Tenant.
func (j *importJob) load(ctx context.Context, r io.Reader) error {
	d := j.t.d
	var links []selfLink
	esSeen := map[*model]bool{}
	s := j.stream(r)
	err := s.batches(func(p *pending) error {
		var taken []selfLink
		for _, row := range p.rows {
			taken = append(taken, row.takeSelfLinks()...)
		}
		links = append(links, taken...)
		for _, e := range p.events {
			esSeen[e.m] = true
		}
		return j.flush(ctx, p, taken)
	})
	if err != nil {
		return err
	}
	// Der Strom wurde zweimal gelesen: Eingespielt sein darf nur, was geprüft ist.
	if j.digest != nil && !bytes.Equal(j.digest, s.digest.Sum(nil)) {
		return invalidExport("der Strom hat sich zwischen Prüfung und Einspielen geändert")
	}
	j.eventIDs = s.eventIDs
	for part := range slices.Chunk(links, d.importBatch) {
		var orphans map[string]int
		err := d.Tx(ctx, func(tx Tx) (err error) {
			if err := j.fence(ctx, tx.q()); err != nil {
				return err
			}
			orphans, err = j.restoreSelfLinks(ctx, tx, part)
			return err
		})
		if err != nil {
			return err
		}
		j.countOrphans(orphans)
	}
	// Read-Models aus den importierten Events aufbauen.
	for m := range esSeen {
		if err := d.reprojectTenant(ctx, m, j.id, j.geo); err != nil {
			return fmt.Errorf("orm: Import: Read-Model %s aufbauen: %w", m.name, err)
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
func (j *importJob) flush(ctx context.Context, p *pending, links []selfLink) error {
	d, tenant, geo := j.t.d, j.id, j.geo
	var orphans map[string]int
	err := d.Tx(ctx, func(tx Tx) (err error) {
		q := tx.q()
		if err := j.fence(ctx, q); err != nil {
			return err
		}
		if err := j.claimIDs(ctx, q, p); err != nil {
			return err
		}
		if orphans, err = j.checkRefs(ctx, tx, p); err != nil {
			return err
		}
		if err := j.checkKeptSelfLinks(ctx, q, links); err != nil {
			return err
		}
		if err := insertPending(ctx, tx, p.rows); err != nil {
			return err
		}
		// Events zuletzt: Ab hier ist die Region bis zum Commit für alle gesperrt.
		return d.insertEvents(ctx, tx, p.events, tenant, geo)
	})
	if err == nil {
		j.changed = true
		j.countOrphans(orphans)
	}
	return err
}

// reprojectTenant baut das Read-Model eines ES-Models für einen Tenant aus
// den Events auf. Erst die Aggregat-Liste einsammeln, dann schreiben: der
// Lese-Cursor darf nicht offen bleiben, während geschrieben wird (SQLite
// hat genau eine Schreibverbindung).
func (d *DB) reprojectTenant(ctx context.Context, m *model, tenant ID, geo string) error {
	query := fmt.Sprintf(`SELECT DISTINCT "aggregate_id" FROM %q
		WHERE "tenant_id" = ? AND "aggregate_id" > ? ORDER BY "aggregate_id" LIMIT %d`,
		esEventsTable(m), d.importBatch)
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
				err := withoutPanic(func() error { return d.projectAggregate(ctx, tx.q(), m, aggID, tenant, geo) })
				if err != nil {
					return fmt.Errorf("orm: Aggregat %s: %w", aggID, err)
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
}

// tenantHasData liefert die erste Tabelle, die noch Zeilen des Tenants hält; es
// zählt alles, was deleteTenantData löscht.
func (d *DB) tenantHasData(ctx context.Context, q queryer, id ID) (string, error) {
	tables := d.tenantTables()
	for tbl := range d.replacedTables() {
		tables = append(tables, tbl)
	}
	for _, tbl := range append(tables, dualWriteTables...) {
		var n int
		if err := q.QueryRowContext(ctx,
			fmt.Sprintf(`SELECT COUNT(*) FROM %q WHERE "tenant_id" = ?`, tbl), id.String()).Scan(&n); err != nil {
			return "", err
		}
		if n > 0 {
			return tbl, nil
		}
	}
	return "", nil
}

// dualWriteTables halten je Tenant, was ein laufender Umbau noch nachzieht.
var dualWriteTables = []string{"ormpp_dualwrite_queue", "ormpp_dualwrite_ids"}

// replacedTables sind die Alt-Tabellen mit Tenants eines laufenden Umbaus.
func (d *DB) replacedTables() map[string]*model {
	tables := map[string]*model{}
	for tbl, cr := range d.replaces() {
		if cr.oldM.tenanted() {
			tables[tbl] = cr.oldM
		}
	}
	return tables
}

// deleteEventData löscht Ereignisse, Snapshots und Read-Models eines Tenants.
func (d *DB) deleteEventData(ctx context.Context, q queryer, id ID) error {
	for _, m := range d.reg.ordered {
		if m.kind != kindEventSourced || !m.tenanted() {
			continue
		}
		for _, tbl := range []string{m.table, esEventsTable(m), esArchiveTable(m), esSnapsTable(m)} {
			if _, err := q.ExecContext(ctx,
				fmt.Sprintf("DELETE FROM %q WHERE tenant_id = ?", tbl), id.String()); err != nil {
				return fmt.Errorf("orm: %s leeren: %w", tbl, err)
			}
		}
		if err := d.capCheckpoints(ctx, q, m); err != nil {
			return err
		}
	}
	return nil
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
	for tbl, oldM := range d.replacedTables() {
		if err := unlinkSelfRefs(ctx, tx.q(), oldM, tbl, tid); err != nil {
			return err
		}
		if _, err := tx.q().ExecContext(ctx,
			fmt.Sprintf("DELETE FROM %q WHERE tenant_id = ?", tbl), tid); err != nil {
			return fmt.Errorf("orm: Alt-Tabelle %s leeren: %w", tbl, err)
		}
	}
	// Zuletzt: Das Leeren der Alt-Tabellen trägt selbst noch Änderungen ein.
	for _, tbl := range dualWriteTables {
		if _, err := tx.q().ExecContext(ctx, fmt.Sprintf("DELETE FROM %q WHERE tenant_id = ?", tbl), tid); err != nil {
			return fmt.Errorf("orm: %s leeren: %w", tbl, err)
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
