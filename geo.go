package orm

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Physische Geo-Residenz: Partitionen gegen die deklarierte Topologie
// abgleichen, Placements binden, Datensätze und Mandanten umziehen.
//
// Die Bindung an ein Placement passiert ausschließlich beim CREATE TABLE
// der Partition. ALTER TABLE … SET TABLESPACE ist kein Ersatz: YugabyteDB
// meldet Erfolg und schreibt den Katalog um, bewegt die Tablets ohne
// ysql_beta_feature_tablespace_alteration aber nicht — der Katalog
// behauptete dann eine Platzierung, die es nicht gibt.

// esEventKey ist der fachliche Schlüssel einer Event-Zeile (ohne geo) —
// er identifiziert beim Umhängen zwischen Partitionen bereits kopierte
// Zeilen.
var esEventKey = []string{"aggregate_id", "aggregate_seq"}

// Marken, unter denen ein Umbau Tabellen und Indizes beiseite legt.
const (
	asideGeo    = "_vorgeo"    // Weg zur partitionierten Tabelle
	asideGlobal = "_vorglobal" // Weg zurück (GeoGlobal)
)

// asideName hängt die Marke an und bleibt auch bei langen Namen eindeutig —
// sonst kürzte PostgreSQL die Marke weg.
func asideName(name, mark string) string {
	if len(name)+len(mark) <= pgMaxName {
		return name + mark
	}
	return hashedName(name, pgMaxName-len(mark)) + mark
}

const (
	geoMoveBatch  = 500
	geoMovePasses = 5 // Durchgänge, in denen MoveTenant Nachzügler holt
	geoLeaseTTL   = 30 * time.Second
	geoLease      = "geo-partitions" // Umbau und Übernahme: eine Instanz arbeitet
)

// aggregateGeo liest die gepinnte Heimatregion eines Aggregats aus dem
// Event-Log — aus dem Hot-Log, sonst aus dem Archiv (alles archiviert).
// Ein Worker mit fester Region kennt sie schon.
func (d *DB) aggregateGeo(ctx context.Context, m *model, aggID string, tenant ID, region string) (string, error) {
	if region != "" {
		return region, nil
	}
	owned, args := ownedBy(m, tenant, []any{aggID})
	for _, t := range []string{esEventsTable(m), esArchiveTable(m)} {
		var geo string
		err := d.q().QueryRowContext(ctx, fmt.Sprintf(
			`SELECT "geo" FROM %q WHERE "aggregate_id" = ?%s LIMIT 1`, t, owned), args...).Scan(&geo)
		if err == nil {
			return geo, nil
		}
		if err != sql.ErrNoRows {
			return "", err
		}
	}
	return "local", nil
}

// holdHome sperrt das Event (aggID, seq) der Region bis zum Ende der Tx: Ein
// Umzug kann das Aggregat dann nicht unter dem Schreiber wegziehen. false
// heißt, er war schon da. seq 0 steht für ein Aggregat ohne Events.
func (d *DB) holdHome(ctx context.Context, q queryer, m *model, aggID string, tenant ID, seq int64, geo string) (bool, error) {
	if !d.partModel(m) || seq == 0 {
		return true, nil
	}
	return d.holdEvent(ctx, q, m, aggID, tenant, seq, geo)
}

// regionPlacements liefert die deklarierte Topologie als Placement-Liste:
// dedupliziert (die letzte Deklaration gewinnt) und stabil sortiert.
func (d *DB) regionPlacements() []regionPlacement {
	at := map[string]int{}
	var out []regionPlacement
	for _, r := range d.regionDecls {
		if i, ok := at[r.name]; ok {
			out[i].placement = r.placement
			continue
		}
		at[r.name] = len(out)
		out = append(out, regionPlacement(r))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// geoTableSpec beschreibt eine Tabelle eines Models, die umgebaut werden kann:
// den fachlichen Schlüssel (identifiziert Zeilen beim Umhängen) und die DDL für
// eine Neuanlage im Zielaufbau.
type geoTableSpec struct {
	table   string
	key     []string
	create  func(keepFK func(column string) bool) []string
	indexes []indexSpec
	m       *model
	part    bool // Zielaufbau ist partitioniert
}

func (s geoTableSpec) tenantFK() bool { return s.m.tenanted() && s.table == s.m.table }

// refs sind die Verweisfelder, für die die Tabelle einen Fremdschlüssel trägt.
func (s geoTableSpec) refs(d *DB) []*field {
	if s.m.kind == kindEventSourced {
		return nil // Read-Models und ihre Nebentabellen tragen keine
	}
	return d.foreignKeyFields(s.m, nil)
}

// avoidClashes weicht Indexnamen aus, die eine fremde Tabelle belegt.
func (s *geoTableSpec) avoidClashes(have map[string]indexState) {
	own := []string{"", s.table}
	for _, mark := range []string{asideNew, asideOld, asideGeo, asideGlobal} {
		own = append(own, asideName(s.table, mark))
	}
	for i, ix := range s.indexes {
		owner := have[ix.name].table
		if !slices.ContainsFunc(own, func(t string) bool { return sameName(owner, t) }) {
			s.indexes[i] = ix.ownName()
		}
	}
}

// layoutSpecs sind Read-Model, Archiv und Snapshots eines ES-Models bzw. die
// Tabelle eines CRUD-Models. Der Event-Log fehlt bewusst: er ist auf PG/YB seit
// jeher partitioniert und braucht nie einen Umbau.
func (d *DB) layoutSpecs(m *model, part bool) []geoTableSpec {
	if m.kind == kindEventSourced {
		return []geoTableSpec{
			{m.table, []string{"id"}, func(func(string) bool) []string { return esReadModelSQL(d, m) }, modelIndexes(m, part), m, part},
			{esArchiveTable(m), esEventKey, func(func(string) bool) []string { return esArchiveSQL(d, m) }, eventIndexes(m)[1:2], m, part},
			{esSnapsTable(m), esEventKey, func(func(string) bool) []string { return esSnapshotsSQL(d, m) }, nil, m, part},
		}
	}
	create := func(keepFK func(string) bool) []string { return tableSQL(d, m, keepFK) }
	return []geoTableSpec{{m.table, []string{m.pk.column}, create, modelIndexes(m, part), m, part}}
}

// geoTables liefert die Tabellen eines Models, die der Geo-Partitionierung unterliegen.
func (d *DB) geoTables(m *model) []geoTableSpec {
	if !d.partModel(m) {
		return nil
	}
	return d.layoutSpecs(m, true)
}

// targetSpecs sind die Tabellen, deren Aufbau der Abgleich herstellt: auch die
// eines auf GeoGlobal gewechselten CRUD-Models.
func (d *DB) targetSpecs(m *model) []geoTableSpec {
	if m.opts.geoMode == geoGlobal && m.kind != kindEventSourced {
		return d.layoutSpecs(m, false)
	}
	return d.geoTables(m)
}

// reconcileGeoPartitions gleicht die physische Ablage gegen die aktive
// Topologie ab. Läuft bei JEDEM Migrate:
//
//   - Bestands-Tabellen, die vor der Topologie (oder vor dieser Version)
//     unpartitioniert entstanden sind, werden in die partitionierte Form
//     überführt (rebuild), GeoGlobal-Modelle zurück.
//   - Fehlende Regions-Partitionen werden nachgelegt; Zeilen, die bis
//     dahin in der DEFAULT-Partition lagen, ziehen mit um.
//
// Eine ältere Instanz ändert nichts: Sie kennt den neueren Aufbau nicht.
func (d *DB) reconcileGeoPartitions(ctx context.Context) error {
	regs := d.regionPlacements()
	if !d.geoPartitioned() {
		return nil // Backend kollabiert alle Regionen, oder keine Topologie deklariert
	}
	if err := d.verifyPlacements(regs); err != nil {
		return err
	}
	if older, err := d.olderInstance(ctx); err != nil || older {
		return err
	}
	// Ein Leader genügt. Die anderen warten, bis nichts mehr umzubauen ist, und
	// übernehmen, wenn er stirbt.
	ok, err := d.awaitLease(ctx, geoLease, geoLeaseTTL, func() (bool, error) {
		due, err := d.layoutDue(ctx, d.q(), regs)
		return !due, err
	})
	if err != nil || !ok {
		return err
	}
	ctx, release := d.holdLease(ctx, geoLease, geoLeaseTTL)
	defer release()
	// Jeder Schritt ist wiederaufnehmbar: nach einem Konfliktabbruch (YugabyteDB
	// meldet ihn unter fremder DDL auch beim Lesen) beginnt der Abgleich beim
	// Stand der Datenbank von vorn.
	return retryConflicts(ctx, func() error {
		// Während des Wartens kann eine neuere Ausgabe migriert haben.
		if older, err := d.olderInstance(ctx); err != nil || older {
			return err
		}
		return d.onConn(ctx, func(q queryer) error { return d.reconcileTables(ctx, q, regs) })
	})
}

// olderInstance: die Datenbank steht schon auf einem neueren Schema.
func (d *DB) olderInstance(ctx context.Context) (bool, error) {
	st, err := d.readSchemaState(ctx)
	if err != nil {
		return false, err
	}
	return max(st.current, st.target) > d.schemaVersion, nil
}

// layoutDue: eine Tabelle steht nicht im Zielaufbau, ein Rest liegt daneben
// oder eine Region hat noch keine Partition.
func (d *DB) layoutDue(ctx context.Context, q queryer, regs []regionPlacement) (bool, error) {
	tables, err := schemaTables(ctx, q)
	if err != nil {
		return false, err
	}
	var parted []string
	for _, m := range d.reg.ordered {
		for _, spec := range d.targetSpecs(m) {
			differs, err := d.layoutDiffers(q, spec)
			if err != nil || differs || swapBroken(spec.table, tables) ||
				tables[asideName(spec.table, asideGeo)] || tables[asideName(spec.table, asideGlobal)] {
				return true, err
			}
			if spec.part {
				parted = append(parted, spec.table)
			}
		}
		if m.kind == kindEventSourced && m.opts.geoMode != geoGlobal {
			parted = append(parted, esEventsTable(m))
		}
	}
	for _, t := range parted {
		have, err := d.dial.geoPartitions(q, t)
		if err != nil || slices.ContainsFunc(regs, func(r regionPlacement) bool { _, ok := have[r.name]; return !ok }) {
			return true, err
		}
	}
	return false, nil
}

func (d *DB) reconcileTables(ctx context.Context, q queryer, regs []regionPlacement) error {
	for _, m := range d.reg.ordered {
		if m.opts.geoMode == geoGlobal {
			if err := d.reconcileGlobal(ctx, q, m); err != nil {
				return err
			}
			continue
		}
		for _, spec := range d.geoTables(m) {
			if _, err := d.reconcileLayout(ctx, q, spec, asideGeo); err != nil {
				return err
			}
			if err := d.reconcilePartitions(ctx, q, spec.table, spec.key, regs); err != nil {
				return err
			}
		}
		if m.kind == kindEventSourced {
			if err := d.reconcilePartitions(ctx, q, esEventsTable(m), esEventKey, regs); err != nil {
				return err
			}
		}
	}
	return nil
}

// reconcileLayout baut die Tabelle um, wenn sie nicht im Zielaufbau steht, und
// führt Reste älterer Stände (Marke mark) zu Ende. changed: sie wurde angefasst.
func (d *DB) reconcileLayout(ctx context.Context, q queryer, spec geoTableSpec, mark string) (changed bool, err error) {
	differs, err := d.layoutDiffers(q, spec)
	if err != nil {
		return false, err
	}
	old := asideName(spec.table, mark)
	rest, err := d.dial.tableKind(q, old)
	if err != nil || !differs && rest == 0 {
		return false, err
	}
	if differs && rest != 0 {
		return false, fmt.Errorf("orm: %s und %s existieren beide in alter Form — manuell auflösen", spec.table, old)
	}
	have, err := d.dial.indexes(q)
	if err != nil {
		return false, err
	}
	spec.avoidClashes(have)
	if differs {
		err = d.rebuild(ctx, q, spec)
	} else {
		err = d.mergeLegacy(ctx, q, spec, old)
	}
	if err != nil {
		err = fmt.Errorf("orm: %s umbauen: %w", spec.table, err)
	}
	return true, err
}

// layoutDiffers: die Tabelle steht noch nicht im Zielaufbau.
func (d *DB) layoutDiffers(q queryer, spec geoTableSpec) (bool, error) {
	kind, err := d.dial.tableKind(q, spec.table)
	return kind != 0 && (kind == 'p') != spec.part, err
}

const copyBatchDefault = 5000

// copyInBatches zerlegt das Kopieren nach dem Wertebereich der ersten
// Schlüsselspalte in Schritte von höchstens copyBatch Zeilen (bei mehrspaltigen
// Schlüsseln können es mehr sein: ein Wert wird nie geteilt). Jeder Schritt ist
// ein kurzer Befehl: kein statement_timeout reißt eine Millionenzeilen-Kopie ab.
func (d *DB) copyInBatches(ctx context.Context, q queryer, from, keyCol string,
	stmt func(lo, hi string) (string, []any)) error {
	size := d.copyBatch
	if size <= 0 {
		size = copyBatchDefault
	}
	lo := ""
	for {
		var hi string
		err := q.QueryRowContext(ctx, fmt.Sprintf(
			`SELECT %q FROM (SELECT %q FROM %q WHERE %q > ? ORDER BY %q LIMIT %d) k ORDER BY %q DESC LIMIT 1`,
			keyCol, keyCol, from, keyCol, keyCol, size, keyCol), lo).Scan(&hi)
		if errors.Is(err, sql.ErrNoRows) {
			return nil // nichts mehr jenseits von lo
		}
		if err != nil {
			return err
		}
		query, args := stmt(lo, hi)
		if _, err := q.ExecContext(ctx, query, args...); err != nil {
			return err
		}
		if d.afterCopyBatch != nil {
			if err := d.afterCopyBatch(); err != nil {
				return err
			}
		}
		lo = hi
	}
}

// reconcileGlobal führt ein Model, das auf GeoGlobal wechselte, in die
// unpartitionierte Form: eine Tabelle in der Standardplatzierung statt einer
// Partition je Region.
func (d *DB) reconcileGlobal(ctx context.Context, q queryer, m *model) error {
	if m.kind == kindEventSourced {
		return d.refuseGlobalPartitioned(q, m)
	}
	// Reste einer Übernahme aus der Zeit vor GeoGlobal.
	if err := d.recoverStrays(ctx, q, m.table, []string{m.pk.column}); err != nil {
		return err
	}
	changed, err := d.reconcileLayout(ctx, q, d.layoutSpecs(m, false)[0], asideGlobal)
	if err != nil || !changed {
		return err
	}
	return d.restoreIncomingFKs(ctx, q, m)
}

// refuseGlobalPartitioned lehnt GeoGlobal auf einem event-sourced Model ab,
// dessen Tabellen schon partitioniert sind: Read-Model, Archiv und Snapshots
// hängen am Event-Log und ihr Umbau bleibt eine Betriebsentscheidung.
func (d *DB) refuseGlobalPartitioned(q queryer, m *model) error {
	for _, t := range []string{m.table, esArchiveTable(m), esSnapsTable(m)} {
		kind, err := d.dial.tableKind(q, t)
		if err != nil {
			return err
		}
		if kind == 'p' {
			return fmt.Errorf("orm: %s ist GeoGlobal deklariert, %s aber geo-partitioniert — "+
				"ORM++ baut event-sourced Tabellen nicht um. Entweder %s wieder ohne GeoGlobal deklarieren "+
				"oder Read-Model, Archiv und Snapshots von Hand als normale Tabellen neu anlegen "+
				"(CREATE TABLE neu, INSERT … SELECT, DROP TABLE, RENAME) und Migrate danach erneut starten",
				m.name, t, m.name)
		}
	}
	return nil
}

// ensureDeclaredIndexes stellt sicher, dass die Tabelle ihre Indizes wirklich
// trägt und sie einsatzbereit sind.
func (d *DB) ensureDeclaredIndexes(ctx context.Context, q queryer, m *model) error {
	have, err := d.dial.indexes(q)
	if err != nil {
		return err
	}
	var specs []indexSpec
	for _, ix := range modelIndexes(m, false) {
		specs = append(specs, ix.besides(have))
	}
	return d.ensureIndexes(ctx, q, m.table, specs)
}

// ensureIndexes legt fehlende Indizes an und wartet, bis alle gültig sind — allen
// voran die Eindeutigkeit, die beim Kopieren Dubletten aufdecken soll. YugabyteDB
// baut einen Index im Hintergrund auf; solange er nicht gültig ist, erzwingt er
// nichts, und unter gleichzeitiger DDL dauert das spürbar. Ungültige werden
// abgewartet und nach 30 Sekunden einmal neu angelegt (höchstens zwei Minuten).
func (d *DB) ensureIndexes(ctx context.Context, q queryer, table string, specs []indexSpec) error {
	stmts := map[string]string{}
	for _, ix := range specs {
		stmts[ix.name] = ix.createSQL(d.dial)
	}
	waited := map[string]int{}
	for range 240 {
		bad, err := d.unusableIndexes(q, table, stmts)
		if err != nil || len(bad) == 0 {
			return err
		}
		for _, ix := range bad {
			waited[ix]++
			// Ein abgebrochener Aufbau wird nie gültig: nach 30 Sekunden
			// Warten wird der Index einmal verworfen und neu angelegt. Nur
			// einmal, damit ein langsamer, aber laufender Aufbau unter Last
			// nicht immer wieder abgerissen wird.
			if waited[ix] == 60 {
				if err := d.execDDL(ctx, q, fmt.Sprintf(`DROP INDEX IF EXISTS %q`, ix)); err != nil {
					return err
				}
			}
			if err := d.execDDL(ctx, q, stmts[ix]); err != nil { // "existiert bereits" zählt als erledigt
				return fmt.Errorf("%w (%s)", err, stmts[ix])
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return fmt.Errorf("orm: Indizes auf %s werden nicht gültig: %s", table, strings.Join(slices.Sorted(maps.Keys(stmts)), ", "))
}

// unusableIndexes nennt die deklarierten Indizes, die fehlen oder nicht fertig
// gebaut sind.
func (d *DB) unusableIndexes(q queryer, table string, declared map[string]string) ([]string, error) {
	have, err := d.dial.indexes(q)
	if err != nil {
		return nil, err
	}
	var bad []string
	for _, name := range slices.Sorted(maps.Keys(declared)) {
		if st := have[name]; !sameName(st.table, table) || !st.valid {
			bad = append(bad, name)
		}
	}
	return bad, nil
}

// restoreIncomingFKs legt die Fremdschlüssel der Kindtabellen auf das jetzt
// unpartitionierte Ziel an. Auf dem partitionierten Ziel waren sie nicht
// darstellbar; ondelete=cascade/setnull läge sonst bei niemandem, weil die
// Engine GeoGlobal-Ziele nicht emuliert.
func (d *DB) restoreIncomingFKs(ctx context.Context, q queryer, m *model) error {
	found, err := d.dial.foreignKeys(ctx, q)
	if err != nil {
		return err
	}
	// Ob einer schon da ist, entscheidet die Spalte: Namen kürzt die Datenbank.
	have := map[foreignKeyRef]bool{}
	for _, fk := range found {
		have[fk.foreignKeyRef] = true
	}
	for child, f := range refsTo(m) {
		ref := foreignKeyRef{clipName(child.table, pgMaxName), clipName(f.column, pgMaxName), clipName(m.table, pgMaxName)}
		if child.kind == kindEventSourced || have[ref] { // Read-Models tragen nie FKs
			continue
		}
		err := constraintErr(d.execDDL(ctx, q, fmt.Sprintf(
			`ALTER TABLE %q ADD CONSTRAINT %q FOREIGN KEY (%q) REFERENCES %q (%q) ON DELETE %s`,
			child.table, constraintName(fmt.Sprintf("fk_%s_%s", child.table, f.column)),
			f.column, m.table, m.pk.column, f.refOn.sql())), ErrInvalidReference)
		switch {
		case errors.Is(err, ErrInvalidReference):
			// Ohne Fremdschlüssel setzt ORM++ die Regel selbst durch.
			slog.Warn("orm: kein Fremdschlüssel, der Bestand hat Verweise ohne Ziel", "tabelle", child.table, "spalte", f.column)
		case err != nil:
			return fmt.Errorf("orm: Fremdschlüssel %s.%s: %w", child.table, f.column, err)
		}
	}
	return nil
}

func prefixedCols(alias string, cols []string) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = fmt.Sprintf("%s.%q", alias, c)
	}
	return strings.Join(out, ", ")
}

// verifyPlacements prüft, dass jedes deklarierte Placement im Backend
// existiert. ORM++ legt keine Tablespaces an: Replikatzahl und
// Placement-Blöcke sind eine Betriebsentscheidung, keine ORM-Entscheidung.
func (d *DB) verifyPlacements(regs []regionPlacement) error {
	for _, r := range regs {
		if r.placement == "" {
			continue
		}
		ok, err := d.dial.placementExists(d.q(), r.placement)
		if err != nil {
			return fmt.Errorf("orm: Placement %q prüfen: %w", r.placement, err)
		}
		if !ok {
			return fmt.Errorf("orm: Region %s: Placement %q existiert nicht — Tablespace anlegen (Betriebsaufgabe, ORM++ legt keine an): %w",
				r.name, r.placement, ErrPlacementNotFound)
		}
	}
	return nil
}

func (d *DB) reconcilePartitions(ctx context.Context, q queryer, table string, key []string, regs []regionPlacement) error {
	cols, err := d.dial.tableColumns(q, table)
	if err != nil {
		return fmt.Errorf("orm: Schema von %s lesen: %w", table, err)
	}
	if len(cols) == 0 {
		return nil // Tabelle noch nicht angelegt
	}
	if err := d.recoverStrays(ctx, q, table, key); err != nil {
		return fmt.Errorf("orm: Reste einer Übernahme in %s: %w", table, err)
	}
	have, err := d.dial.geoPartitions(q, table)
	if err != nil {
		return fmt.Errorf("orm: Partitionen von %s lesen: %w", table, err)
	}
	for _, r := range regs {
		space, exists := have[r.name]
		if exists {
			if r.placement != "" && space != r.placement {
				return placementDriftErr(table, r, space)
			}
			continue
		}
		if err := d.createGeoPartition(ctx, q, table, key, r, have); err != nil {
			return fmt.Errorf("orm: Partition für Region %s auf %s: %w", r.name, table, err)
		}
	}
	return d.verifyAttached(q, table, regs)
}

// verifyAttached: "existiert bereits" zählt beim Anlegen als erledigt, auch wenn
// die Tabelle dieses Namens gar keine Partition ist.
func (d *DB) verifyAttached(q queryer, table string, regs []regionPlacement) error {
	have, err := d.dial.geoPartitions(q, table)
	if err != nil {
		return err
	}
	for _, r := range regs {
		if _, ok := have[r.name]; !ok {
			return fmt.Errorf("orm: %s: die Partition der Region %s ist nicht angeschlossen", table, r.name)
		}
	}
	return nil
}

// placementDriftErr: die Partition liegt woanders als deklariert. Bewusst
// ein Fehler und kein stiller Abgleich — die Zeilen liegen dann nicht in
// der Region, die die Deklaration verspricht.
func placementDriftErr(table string, r regionPlacement, space string) error {
	at := "im Default-Tablespace"
	if space != "" {
		at = fmt.Sprintf("in Tablespace %q", space)
	}
	return fmt.Errorf(`orm: %s: Partition der Region %s liegt %s, deklariert ist %q. `+
		`ALTER TABLE … SET TABLESPACE bindet sie nicht um (YugabyteDB meldet Erfolg, bewegt die Tablets aber nicht) — `+
		`eine Neubindung heißt DETACH, Neuanlage mit Tablespace, Kopie, ATTACH und ist eine Betriebsentscheidung. `+
		`Alternativ die Deklaration auf %q zurücksetzen: %w`,
		table, r.name, at, r.placement, space, ErrPlacementMismatch)
}

// createGeoPartition legt die Partition einer Region an. Hält die
// DEFAULT-Partition bereits Zeilen dieser Region, lehnen PG/YB die direkte
// Anlage ab — dann wird die Partition daneben gebaut, die Zeilen ziehen um und
// sie wird angeschlossen.
func (d *DB) createGeoPartition(ctx context.Context, q queryer, table string, key []string, r regionPlacement, have map[string]string) error {
	stranded := int64(0)
	if _, ok := have[geoDefaultRegion]; ok {
		var err error
		if stranded, err = d.countGeoRows(ctx, q, geoPartName(table, geoDefaultRegion), r.name); err != nil {
			return err
		}
	}
	if stranded == 0 {
		return d.execEach(ctx, q, d.dial.partitionSQL(table, []regionPlacement{r}))
	}
	key, err := d.rowKey(q, table, key)
	if err != nil {
		return err
	}
	return d.adoptRegion(ctx, q, table, key, r)
}

// rowKey: Ereignisse sind unveränderlich. Dieselbe Zeile ist dort nur dasselbe
// Ereignis, ein abweichendes unter gleicher Nummer bleibt erhalten.
func (d *DB) rowKey(q queryer, table string, key []string) ([]string, error) {
	cols, err := d.dial.tableColumns(q, table)
	if slices.Contains(cols, "event_id") {
		key = append(slices.Clip(key), "event_id")
	}
	return key, err
}

// adoptRegion übernimmt die Zeilen einer Region aus der DEFAULT-Partition.
// Schreibzugriffe warten, bis die Partition angeschlossen ist. Scheitert das,
// stehen die Zeilen wieder dort, wo sie waren.
func (d *DB) adoptRegion(ctx context.Context, q queryer, table string, key []string, r regionPlacement) error {
	a := d.dial.adoptRegionSQL(table, r)
	return d.withWritesHeld(ctx, q, lockSet{table: table}, func(h held) error {
		err := d.attachRegion(h, a)
		if err != nil && !d.transactionalDDL() {
			return errors.Join(err, d.putBack(h, table, a.part, key))
		}
		return err
	}, d.lockRegionLog(ctx, table, r.name))
}

// lockRegionLog hält die Nummernvergabe eines Event-Logs vor der Tabelle: Ein
// Append sähe sonst eine Region ohne ihre Ereignisse und begänne wieder bei 1.
func (d *DB) lockRegionLog(ctx context.Context, table, region string) func(queryer) error {
	return func(q queryer) error {
		for _, m := range d.reg.ordered {
			if m.kind == kindEventSourced && esEventsTable(m) == table {
				return d.dial.lockGeoSeq(ctx, q, table, region)
			}
		}
		return nil
	}
}

func (d *DB) attachRegion(h held, a regionAdoption) error {
	for _, stmt := range append(slices.Clip(a.prepare), a.move) {
		if err := h.run(stmt); err != nil {
			return err
		}
	}
	if d.afterCopyBatch != nil {
		if err := d.afterCopyBatch(); err != nil {
			return err
		}
	}
	if err := h.confirm(); err != nil {
		return err
	}
	for _, stmt := range a.attach {
		if err := h.run(stmt); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				err = fmt.Errorf("orm: doppelte Werte in %s — bereinigen (je Wert eine Zeile behalten) "+
					"und Migrate erneut starten: %w", a.part, constraintErr(err, ErrInvalidReference))
			}
			return err
		}
	}
	return nil
}

func (d *DB) execEach(ctx context.Context, q queryer, stmts []string) error {
	for _, s := range stmts {
		if err := d.execDDL(ctx, q, s); err != nil {
			return fmt.Errorf("%w (%s)", err, strings.Join(strings.Fields(s), " "))
		}
	}
	return nil
}

func (d *DB) countGeoRows(ctx context.Context, q queryer, table, geo string) (int64, error) {
	var n int64
	err := q.QueryRowContext(ctx,
		fmt.Sprintf(`SELECT COUNT(*) FROM %q WHERE "geo" = ?`, table), geo).Scan(&n)
	return n, err
}

// --- Umzug ---

// geoFilter schränkt einen Umzug ein: auf einen Mandanten oder auf einen
// einzelnen Datensatz.
type geoFilter struct {
	cond string // SQL-Bedingung mit ?-Platzhaltern, ohne führendes AND
	args []any
}

// MoveTenant verlegt sämtliche Daten eines Mandanten in eine andere
// Region: CRUD-Zeilen, ES-Read-Models, Event-Log und Archiv. Auf
// partitionierten Backends wandern die Zeilen dabei physisch in die
// Partition der Zielregion, auf kollabierten Backends bleibt es beim
// Spaltenwert (Verhaltensgleichheit).
//
// Der Umzug läuft batchweise und ist idempotent: nach einem Abbruch setzt
// ein erneuter Aufruf ihn fort. GeoGlobal-Modelle bleiben unberührt —
// sie sind per Definition in allen Regionen vorhanden. Er belegt den
// Mandanten wie Import und Purge (ErrTenantBusy) und wartet auf das Ende
// eines offenen ReplaceModel (ErrMigrationPending).
func (d *DB) MoveTenant(ctx context.Context, tenant ID, toRegion string) error {
	if !d.migrated {
		return fmt.Errorf("orm: Migrate muss vor MoveTenant laufen")
	}
	if tenant.IsZero() {
		return ErrNoTenant
	}
	if !d.validGeo(toRegion) {
		return fmt.Errorf("%w: %q", ErrRegionNotActive, toRegion)
	}
	ctx, release, err := d.tenants.claimTenant(ctx, tenant)
	if err != nil {
		return err
	}
	defer release()
	if err := d.tenants.verify(ctx, tenant); err != nil {
		return err
	}
	if err := d.refuseDuringReplace(ctx); err != nil {
		return err
	}
	if err := d.refuseTakenIDs(ctx, tenant, toRegion); err != nil {
		return err
	}
	if err := d.moveTenantRows(ctx, tenant, toRegion); err != nil {
		return err
	}
	// Eine währenddessen begonnene Migration hat Alt-Tabellen, die niemand mitgenommen hat.
	return d.refuseDuringReplace(ctx)
}

// refuseTakenIDs: Der Schlüssel partitionierter Tabellen trägt keinen
// Mandanten. Gehört eine ID am Ziel schon einem anderen, bliebe der Umzug
// mittendrin stecken und der Mandant auf zwei Regionen verteilt.
func (d *DB) refuseTakenIDs(ctx context.Context, tenant ID, to string) error {
	for _, m := range d.reg.ordered {
		if !m.tenanted() || m.opts.geoMode == geoGlobal {
			continue
		}
		for _, table := range movedTables(m) {
			column := "aggregate_id"
			if table == m.table {
				column = m.pkColumn()
			}
			id, err := takenAt(ctx, d.q(), table, column, tenant, to)
			if err != nil {
				return fmt.Errorf("orm: %s in %s prüfen: %w", m.name, to, err)
			}
			if id != "" {
				return fmt.Errorf("orm: %s %s gehört in %s einem anderen Mandanten, nichts verlegt: %w",
					m.name, id, to, ErrUniqueConflict)
			}
		}
	}
	return nil
}

// takenAt liefert eine ID des Mandanten, die in der Region geo ein anderer belegt ("" = keine).
func takenAt(ctx context.Context, q queryer, table, column string, tenant ID, geo string) (string, error) {
	found, err := queryStrings(ctx, q, fmt.Sprintf(`SELECT t.%[2]q FROM %[1]q t WHERE t.tenant_id = ? AND t.geo <> ?
		AND EXISTS (SELECT 1 FROM %[1]q o WHERE o.%[2]q = t.%[2]q AND o.geo = ? AND o.tenant_id <> ?) LIMIT 1`, table, column),
		[]any{tenant.String(), geo, geo, tenant.String()})
	if err != nil || len(found) == 0 {
		return "", err
	}
	return found[0], nil
}

// moveTenantRows zieht in Durchgängen um, bis nichts mehr außerhalb der
// Zielregion liegt: Was währenddessen mit der alten Heimat entsteht, holt der
// nächste nach.
func (d *DB) moveTenantRows(ctx context.Context, tenant ID, to string) error {
	f := geoFilter{cond: `"tenant_id" = ?`, args: []any{tenant.String()}}
	for pass := 1; ; pass++ {
		var left []string
		for _, m := range d.reg.ordered {
			if !m.tenanted() || m.opts.geoMode == geoGlobal {
				continue
			}
			if err := d.moveModel(ctx, d, m, f, to); err != nil {
				return fmt.Errorf("orm: %s nach %s verlegen: %w", m.name, to, err)
			}
			if d.afterModelMove != nil {
				d.afterModelMove(m.name)
			}
		}
		for _, m := range d.reg.ordered {
			if !m.tenanted() || m.opts.geoMode == geoGlobal {
				continue
			}
			for _, table := range movedTables(m) {
				outside, err := rowsOutside(ctx, d.q(), table, f, to)
				if err != nil {
					return err
				}
				if outside {
					left = append(left, table)
				}
			}
		}
		if len(left) == 0 {
			return nil
		}
		if pass == geoMovePasses {
			return fmt.Errorf("orm: nach %d Durchgängen liegen noch Zeilen des Mandanten außerhalb von %s (%s) — "+
				"Schreibzugriffe mit der alten Heimat anhalten und MoveTenant erneut aufrufen: %w",
				pass, to, strings.Join(left, ", "), ErrRegionHasData)
		}
	}
}

// movedTables sind die Tabellen, die ein Umzug bei diesem Model anfasst.
func movedTables(m *model) []string {
	if m.kind != kindEventSourced {
		return []string{m.table}
	}
	return []string{esEventsTable(m), esArchiveTable(m), esSnapsTable(m), m.table}
}

func rowsOutside(ctx context.Context, q queryer, table string, f geoFilter, geo string) (bool, error) {
	var one int
	err := q.QueryRowContext(ctx, fmt.Sprintf(`SELECT 1 FROM %q WHERE %s AND "geo" <> ? LIMIT 1`, table, f.cond),
		append(slices.Clone(f.args), geo)...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// openReplace nennt das Ziel einer offenen Migration, deren Alt-Tabellen ein
// Umzug dieser Instanz nicht mitnähme (0: keine). known ist false, wenn die
// Instanz zur älteren Generation gehört und die Schritte nicht kennt.
func (d *DB) openReplace(ctx context.Context, q queryer) (target int, known bool, err error) {
	st, err := readSchemaStateFrom(ctx, q)
	if err != nil || st.target <= st.current {
		return 0, false, err
	}
	if st.target > d.schemaVersion {
		return st.target, false, nil
	}
	for v := st.current + 1; v <= st.target; v++ {
		if slices.ContainsFunc(d.migrations[v], func(s MigrationStep) bool {
			_, ok := s.(*replaceStep)
			return ok
		}) {
			return st.target, true, nil
		}
	}
	return 0, false, nil
}

func replacePending(target int) error {
	return fmt.Errorf("orm: Umzug während der Migration auf v%d — erst FinalizeMigration(%d): %w",
		target, target, ErrMigrationPending)
}

// refuseDuringReplace: Die Alt-Tabellen ziehen nicht mit, ihr Nachlauf holte die
// Zeilen in die alte Region zurück. Auch die ältere Generation lehnt ab, sie
// kennt die neuen Tabellen nicht.
func (d *DB) refuseDuringReplace(ctx context.Context) error {
	target, _, err := d.openReplace(ctx, d.q())
	if err != nil || target == 0 {
		return err
	}
	return replacePending(target)
}

// checkSetGeo erlaubt SetGeo während eines ReplaceModel nur, wenn nichts
// umzieht. Die ältere Generation verlegt die Alt-Tabelle selbst, ihr Nachlauf
// zieht den Wechsel nach.
func (d *DB) checkSetGeo(ctx context.Context, q queryer, m *model, byID, byAggregate geoFilter, to string) error {
	target, known, err := d.openReplace(ctx, q)
	if err != nil || !known {
		return err
	}
	for _, table := range movedTables(m) {
		f := byAggregate
		if table == m.table {
			f = byID
		}
		if outside, err := rowsOutside(ctx, q, table, f, to); err != nil || outside {
			return cmp.Or(err, replacePending(target))
		}
	}
	return nil
}

// moveModel zieht die vom Filter erfassten Zeilen eines Models um. Auf
// partitionierten Backends bewegt das UPDATE des Partitionsschlüssels die
// Zeilen physisch (Row Movement).
func (d *DB) moveModel(ctx context.Context, h Handle, m *model, f geoFilter, to string) error {
	move := func(q queryer) error { return moveGeoColumn(ctx, q, m.table, f, to) }
	if m.kind != kindEventSourced {
		return move(h.q())
	}
	if err := d.moveHistory(ctx, h, m, f, to); err != nil {
		return err
	}
	return d.replaceAtTarget(ctx, h, m, m.table, []string{"id"}, f, to, move)
}

// moveHistory zieht Event-Log, Archiv und Snapshots um. Der Log zuerst: Er
// trägt die Heimatregion, an der das Geo-Pinning hängt.
func (d *DB) moveHistory(ctx context.Context, h Handle, m *model, f geoFilter, to string) error {
	if err := d.moveEvents(ctx, h, m, f, to); err != nil {
		return err
	}
	for _, t := range []string{esArchiveTable(m), esSnapsTable(m)} {
		move := func(q queryer) error { return moveGeoColumn(ctx, q, t, f, to) }
		if err := d.replaceAtTarget(ctx, h, m, t, esEventKey, f, to, move); err != nil {
			return err
		}
	}
	return nil
}

func moveGeoColumn(ctx context.Context, q queryer, table string, f geoFilter, to string) error {
	args := append([]any{to}, f.args...)
	_, err := q.ExecContext(ctx, fmt.Sprintf(
		`UPDATE %q SET "geo" = ? WHERE %s AND "geo" <> ?`, table, f.cond),
		append(args, to)...)
	return err
}

// replaceAtTarget verlegt Zeilen eines Aggregats mit move. Worker und Append
// schreiben am Ziel, sobald dort Events liegen: Dieselbe Zeile gibt es dann
// zweimal, und nur die neuere bleibt. Entsteht sie erst zwischen Aufräumen und
// Verlegen, scheitert das Verlegen am Schlüssel und beides läuft erneut.
func (d *DB) replaceAtTarget(ctx context.Context, h Handle, m *model, table string, key []string,
	f geoFilter, to string, move func(q queryer) error) error {
	for attempt := 1; ; attempt++ {
		err := inTransaction(ctx, h, func(h Handle) error {
			return atomically(ctx, h, func() error {
				if d.partModel(m) {
					if table == m.table && m.opts.geoMode == geoFlexible {
						if err := keepReplicas(ctx, h.q(), table, ownerKey(m, key), f); err != nil {
							return err
						}
					}
					if err := dropOutdated(ctx, h.q(), table, ownerKey(m, key), f, to); err != nil {
						return err
					}
				}
				return move(h.q())
			})
		})
		var pgErr *pgconn.PgError
		if attempt >= retryAttempts || !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			return err
		}
	}
}

// dropOutdated löscht je Schlüssel alle Stände bis auf einen: den mit der
// höchsten aggregate_seq, bei Gleichstand den am Ziel.
func dropOutdated(ctx context.Context, q queryer, table string, key []string, f geoFilter, to string) error {
	_, err := q.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %[1]q AS a WHERE %[2]s AND EXISTS (
		SELECT 1 FROM %[1]q b WHERE %[3]s AND b.geo <> a.geo AND (b.aggregate_seq > a.aggregate_seq
			OR b.aggregate_seq = a.aggregate_seq AND (b.geo = %[4]s OR a.geo <> %[4]s AND b.geo < a.geo)))`,
		table, f.cond, sameKey(key), sqlLit(to)), f.args...)
	return err
}

// sameKey verbindet die Zeilen a und b mit demselben Schlüssel.
func sameKey(key []string) string {
	same := make([]string, len(key))
	for i, k := range key {
		same[i] = fmt.Sprintf("b.%q = a.%q", k, k)
	}
	return strings.Join(same, " AND ")
}

// keepReplicas: Eine am Ziel neu projizierte Read-Model-Zeile kennt die Replikate der alten nicht.
func keepReplicas(ctx context.Context, q queryer, table string, key []string, f geoFilter) error {
	other := fmt.Sprintf(`FROM %q b WHERE %s AND b."geo_replicas" <> '[]'`, table, sameKey(key))
	_, err := q.ExecContext(ctx, fmt.Sprintf(
		`UPDATE %[1]q AS a SET "geo_replicas" = (SELECT MAX(b."geo_replicas") %[2]s)
		WHERE %[3]s AND a."geo_replicas" = '[]' AND EXISTS (SELECT 1 %[2]s)`,
		table, other, f.cond), f.args...)
	return err
}

// moveEvents hängt Event-Zeilen in die Zielregion um. Die Geo-Sequenz ist
// pro Region monoton, deshalb bekommen die Zeilen am Ziel neue seq-Werte
// am dortigen Ende — mit den alten würden sie mit bestehenden Events der
// Zielregion kollidieren. Projektionen der Zielregion sehen sie danach als
// Nachzügler und wenden sie erneut an (idempotent, at-least-once).
//
// Läuft der Aufruf bereits in einer Transaktion, bleibt er darin: eine
// eigene Transaktion aufzumachen wäre auf SQLite (eine Schreibverbindung)
// ein Deadlock und anderswo ein Schreibzugriff am Aufrufer vorbei.
func (d *DB) moveEvents(ctx context.Context, h Handle, m *model, f geoFilter, to string) error {
	ids, err := movingAggregates(ctx, h.q(), esEventsTable(m), f, to)
	for err == nil && len(ids) > 0 {
		var n int
		n, err = d.moveRetried(ctx, h, m, f, to, ids[:min(len(ids), d.moveBatch)])
		ids = ids[n:]
		if err == nil && d.afterMoveBatch != nil {
			err = d.afterMoveBatch()
		}
	}
	return err
}

// movingAggregates sind die Aggregate mit Events außerhalb des Ziels, die
// ältesten zuerst. Sie stehen vor den Sperren fest: Was danach entsteht, holt der
// nächste Durchgang, sonst käme ein Umzug gegen neue Aggregate nie ans Ende.
func movingAggregates(ctx context.Context, q queryer, ev string, f geoFilter, to string) ([]string, error) {
	return queryStrings(ctx, q, fmt.Sprintf(`SELECT "aggregate_id" FROM %q WHERE %s AND "geo" <> ?
		GROUP BY "aggregate_id" ORDER BY MIN("geo"), MIN("seq")`, ev, f.cond), append(slices.Clone(f.args), to))
}

// moveRetried verlegt einen Stapel und nennt, wie viele ids damit erledigt sind.
func (d *DB) moveRetried(ctx context.Context, h Handle, m *model, f geoFilter, to string, ids []string) (int, error) {
	for attempt := 1; ; attempt++ {
		var n int
		err := inTransaction(ctx, h, func(h Handle) (err error) {
			n, err = d.moveEventBatch(ctx, h, m, f, to, ids)
			return err
		})
		// Ohne Advisory-Sperren kann ein Append am Ziel dieselbe Nummer ziehen.
		if err == nil || h.inTx() || attempt > appendRetries || !isSeqCollision(err, esEventsTable(m)) {
			return n, err
		}
	}
}

// eventRef zeigt auf eine Zeile im Hot-Log oder Archiv.
type eventRef struct {
	table, agg, geo string
	aseq, seq       int64
}

// moveEventBatch verlegt ganze Aggregate samt Archiv und Snapshots: So steht in
// keiner Region ein Anfang ohne Ende. In derselben Transaktion sinken die
// Lesezeiger der Quellregionen, deren Sequenzen der nächste Append neu vergibt.
func (d *DB) moveEventBatch(ctx context.Context, h Handle, m *model, f geoFilter, to string, ids []string) (int, error) {
	ev := esEventsTable(m)
	from, err := sourceRegions(ctx, h.q(), ev, f, to, ids)
	if err != nil || len(from) == 0 {
		return len(ids), err
	}
	if ids, err = fittingAggregates(ctx, h.q(), m, f, from, ids, d.moveBatch); err != nil {
		return 0, err
	}
	if err := d.lockRegions(ctx, h.q(), ev, append(slices.Clone(from), to)); err != nil {
		return 0, err
	}
	batch, err := d.lockAggregates(ctx, h.q(), ev, f, from, ids)
	if err != nil || len(batch) == 0 { // leer: inzwischen verlegt
		return len(ids), err
	}
	archived, err := archivedRefs(ctx, h.q(), m, ids, f, from, to)
	if err != nil {
		return 0, err
	}
	if err := d.renumber(ctx, h.q(), ev, append(batch, archived...), to); err != nil {
		return 0, err
	}
	if err := d.moveSnapshots(ctx, h.q(), m, f, ids, to); err != nil {
		return 0, err
	}
	return len(ids), d.capCheckpoints(ctx, h.q(), m, from...)
}

// sourceRegions nennt die Regionen außerhalb des Ziels, in denen die Aggregate Events haben.
func sourceRegions(ctx context.Context, q queryer, ev string, f geoFilter, to string, ids []string) ([]string, error) {
	var from []string
	for in, args := range inIDs(ids) {
		found, err := queryStrings(ctx, q, fmt.Sprintf(
			`SELECT DISTINCT "geo" FROM %q WHERE %s AND "geo" <> ? AND "aggregate_id"%s`, ev, f.cond, in),
			append(append(slices.Clone(f.args), to), args...))
		if err != nil {
			return nil, err
		}
		from = append(from, found...)
	}
	slices.Sort(from)
	return slices.Compact(from), nil
}

// fittingAggregates kürzt ids auf den nächsten Stapel: zusammen höchstens
// limit Events samt Archiv, ein größeres Aggregat geht allein. Geteilt
// wird keines: Seine Nummern am Ziel müssen unter denen des Hot-Logs bleiben,
// sonst übergingen die Reaktoren den nächsten Append.
func fittingAggregates(ctx context.Context, q queryer, m *model, f geoFilter, from, ids []string,
	limit int) ([]string, error) {
	where := fmt.Sprintf(`%s AND "geo" IN (%s)`, f.cond, sqlLits(from))
	sizes := map[string]int{}
	for _, table := range []string{esEventsTable(m), esArchiveTable(m)} {
		if err := aggregateSizes(ctx, q, sizes, table, where, f.args, ids); err != nil {
			return nil, err
		}
	}
	events := 0
	for i, id := range ids {
		if events += sizes[id]; events > limit && i > 0 {
			return ids[:i], nil
		}
	}
	return ids, nil
}

func aggregateSizes(ctx context.Context, q queryer, sizes map[string]int, table, where string, args []any, ids []string) error {
	for in, more := range inIDs(ids) {
		query := fmt.Sprintf(`SELECT "aggregate_id", COUNT(*) FROM %q WHERE %s AND "aggregate_id"%s GROUP BY "aggregate_id"`,
			table, where, in)
		if err := addSizes(ctx, q, sizes, query, append(slices.Clone(args), more...)); err != nil {
			return err
		}
	}
	return nil
}

func addSizes(ctx context.Context, q queryer, sizes map[string]int, query string, args []any) error {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return err
		}
		sizes[id] += n
	}
	return rows.Err()
}

// lockAggregates sperrt die Events der Aggregate und liest sie danach erneut: Was
// ein Append während des Wartens festschrieb, zieht mit. Die Sperre hält auch
// die Archivierung von diesen Events fern.
func (d *DB) lockAggregates(ctx context.Context, q queryer, ev string, f geoFilter, from, ids []string) ([]eventRef, error) {
	var out []eventRef
	for in, args := range inIDs(ids) {
		query := fmt.Sprintf(`SELECT "aggregate_id", "aggregate_seq", "geo", "seq" FROM %q
			WHERE %s AND "geo" IN (%s) AND "aggregate_id"%s`, ev, f.cond, sqlLits(from), in)
		args = append(slices.Clone(f.args), args...)
		if lock := d.dial.forUpdate(); lock != "" {
			if _, err := queryEventRefs(ctx, q, ev, query+lock, args); err != nil {
				return nil, err
			}
		}
		refs, err := queryEventRefs(ctx, q, ev, query, args)
		if err != nil {
			return nil, err
		}
		out = append(out, refs...)
	}
	return out, nil
}

// moveSnapshots zieht die Stände der Aggregate eines Stapels mit.
func (d *DB) moveSnapshots(ctx context.Context, q queryer, m *model, f geoFilter, ids []string, to string) error {
	table := esSnapsTable(m)
	for in, args := range inIDs(ids) {
		part := geoFilter{cond: f.cond + ` AND "aggregate_id"` + in, args: append(slices.Clone(f.args), args...)}
		if d.partModel(m) {
			if err := dropOutdated(ctx, q, table, ownerKey(m, esEventKey), part, to); err != nil {
				return err
			}
		}
		if err := moveGeoColumn(ctx, q, table, part, to); err != nil {
			return err
		}
	}
	return nil
}

// archivedRefs liefert die archivierten Events der Aggregate eines Stapels.
// Reaktoren lesen Hot-Log und Archiv in einer Sequenz: Behielte das Archiv
// seine Nummern, spränge ihr Lesezeiger am Ziel über die neu nummerierten.
func archivedRefs(ctx context.Context, q queryer, m *model, ids []string, f geoFilter, from []string, to string) ([]eventRef, error) {
	arch := esArchiveTable(m)
	var out []eventRef
	for in, args := range inIDs(ids) {
		refs, err := queryEventRefs(ctx, q, arch, fmt.Sprintf(
			`SELECT "aggregate_id", "aggregate_seq", "geo", "seq" FROM %[1]q AS a
			 WHERE a.geo IN (%[2]s) AND a.aggregate_id%[3]s AND %[5]s AND NOT EXISTS (SELECT 1 FROM %[1]q b
				WHERE b.aggregate_id = a.aggregate_id AND b.aggregate_seq = a.aggregate_seq AND b.geo = %[4]s%[6]s)`,
			arch, sqlLits(from), in, sqlLit(to), f.cond, sameOwner(m, "b", "a")), append(args, f.args...))
		if err != nil {
			return nil, err
		}
		out = append(out, refs...)
	}
	return out, nil
}

func queryEventRefs(ctx context.Context, q queryer, table, query string, args []any) ([]eventRef, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []eventRef
	for rows.Next() {
		r := eventRef{table: table}
		if err := rows.Scan(&r.agg, &r.aseq, &r.geo, &r.seq); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// renumber hängt die Zeilen in ihrer bisherigen Reihenfolge ans Ende der
// Sequenz von to.
func (d *DB) renumber(ctx context.Context, q queryer, ev string, refs []eventRef, to string) error {
	slices.SortFunc(refs, func(a, b eventRef) int {
		return cmp.Or(cmp.Compare(a.geo, b.geo), cmp.Compare(a.seq, b.seq))
	})
	var top int64
	if err := q.QueryRowContext(ctx, fmt.Sprintf(
		`SELECT COALESCE(MAX("seq"), 0) FROM %q WHERE "geo" = ?`, ev), to).Scan(&top); err != nil {
		return err
	}
	tables := map[string][][]any{}
	for i, r := range refs {
		tables[r.table] = append(tables[r.table], []any{r.agg, r.aseq, r.geo, top + int64(i) + 1})
	}
	var moved int64
	for table, rows := range tables {
		n, err := d.setSeqs(ctx, q, table, to, rows)
		if err != nil {
			return err
		}
		moved += n
	}
	// Ohne diese Prüfung liefe die Schleife endlos, wenn ein Nebenläufiger
	// die Zeilen zwischen SELECT und UPDATE verändert hat.
	if moved == 0 {
		return fmt.Errorf("orm: %s: %d Zeilen zum Umzug gefunden, keine verändert — nebenläufige Änderung?", ev, len(refs))
	}
	return nil
}

// setSeqs verlegt die Zeilen (Aggregat, Version, Quelle, neue Nummer), wo es geht
// in einer Anweisung: Solange warten alle Appends beider Regionen.
func (d *DB) setSeqs(ctx context.Context, q queryer, table, to string, rows [][]any) (int64, error) {
	if d.writesInBulk() {
		res, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE %q AS t SET "geo" = ?, "seq" = v.seq FROM %s AS v(agg, aseq, geo, seq)
			WHERE t.aggregate_id = v.agg AND t.aggregate_seq = v.aseq AND t.geo = v.geo`,
			table, d.dial.unnest([]colKind{kText, kInt, kText, kInt})), append([]any{to}, columnArrays(rows)...)...)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}
	var moved int64
	for _, r := range rows {
		res, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE %q SET "geo" = ?, "seq" = ?
			WHERE "aggregate_id" = ? AND "aggregate_seq" = ? AND "geo" = ?`, table), to, r[3], r[0], r[1], r[2])
		if err != nil {
			return 0, err
		}
		n, _ := res.RowsAffected()
		moved += n
	}
	return moved, nil
}

// lockRegions sperrt die Geo-Sequenz mehrerer Regionen in fester Reihenfolge:
// So verklemmen sich zwei gegenläufige Umzüge nicht.
func (d *DB) lockRegions(ctx context.Context, q queryer, table string, geos []string) error {
	slices.Sort(geos)
	for _, geo := range geos {
		if err := d.dial.lockGeoSeq(ctx, q, table, geo); err != nil {
			return err
		}
	}
	return nil
}

func sqlLits(values []string) string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = sqlLit(v)
	}
	return strings.Join(out, ", ")
}
