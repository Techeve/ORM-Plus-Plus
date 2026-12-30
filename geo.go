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

// geoTableSpec beschreibt eine geo-partitionierte Tabelle eines Models:
// den fachlichen Schlüssel (identifiziert Zeilen beim Umhängen) und die
// DDL für eine Neuanlage in partitionierter Form.
type geoTableSpec struct {
	table  string
	key    []string
	create func(keepFK func(column string) bool) []string
}

// geoTables liefert die Tabellen eines Models, die der Geo-Partitionierung
// unterliegen. Der Event-Log fehlt bewusst: er ist auf PG/YB seit jeher
// partitioniert und braucht nie einen Umbau — nur den Regions-Abgleich.
func (d *DB) geoTables(m *model) []geoTableSpec {
	if !d.partModel(m) {
		return nil
	}
	if m.kind == kindEventSourced {
		return []geoTableSpec{
			{m.table, []string{"id"}, func(func(string) bool) []string { return esReadModelSQL(d, m) }},
			{esArchiveTable(m), esEventKey, func(func(string) bool) []string { return esArchiveSQL(d, m) }},
			{esSnapsTable(m), esEventKey, func(func(string) bool) []string { return esSnapshotsSQL(d, m) }},
		}
	}
	return []geoTableSpec{
		{m.table, []string{m.pk.column}, func(keepFK func(string) bool) []string { return tableSQL(d, m, keepFK) }},
	}
}

// reconcileGeoPartitions gleicht die physische Ablage gegen die aktive
// Topologie ab. Läuft bei JEDEM Migrate:
//
//   - Bestands-Tabellen, die vor der Topologie (oder vor dieser Version)
//     unpartitioniert entstanden sind, werden in die partitionierte Form
//     überführt (rebuildPartitioned).
//   - Fehlende Regions-Partitionen werden nachgelegt; Zeilen, die bis
//     dahin in der DEFAULT-Partition lagen, ziehen mit um.
func (d *DB) reconcileGeoPartitions(ctx context.Context) error {
	regs := d.regionPlacements()
	if !d.geoPartitioned() {
		return nil // Backend kollabiert alle Regionen, oder keine Topologie deklariert
	}
	if err := d.verifyPlacements(regs); err != nil {
		return err
	}
	// Ein Leader genügt: gleichzeitige Umbauten/Adopt-Läufe zweier
	// Instanzen würden sich um dieselben Zeilen streiten. Wer die Lease
	// nicht bekommt, lässt den Halter arbeiten.
	ok, err := d.acquireLease(ctx, "geo-partitions", geoLeaseTTL)
	if err != nil || !ok {
		return err
	}
	ctx, release := d.holdLease(ctx, "geo-partitions", geoLeaseTTL)
	defer release()
	// Jeder Schritt ist wiederaufnehmbar: nach einem Konfliktabbruch (YugabyteDB
	// meldet ihn unter fremder DDL auch beim Lesen) beginnt der Abgleich beim
	// Stand der Datenbank von vorn.
	return retryConflicts(ctx, func() error {
		return d.onConn(ctx, func(q queryer) error { return d.reconcileTables(ctx, q, regs) })
	})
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
			due, err := d.rebuildDue(q, spec.table)
			if err != nil {
				return err
			}
			if due {
				if err := d.rebuildPartitioned(ctx, q, spec); err != nil {
					return fmt.Errorf("orm: %s partitionieren: %w", spec.table, err)
				}
			}
			if err := d.reconcilePartitions(ctx, q, spec.table, spec.key, regs); err != nil {
				return err
			}
		}
		if m.kind == kindEventSourced && m.opts.geoMode != geoGlobal {
			if err := d.reconcilePartitions(ctx, q, esEventsTable(m), esEventKey, regs); err != nil {
				return err
			}
		}
	}
	return nil
}

// rebuildDue: die Tabelle ist noch unpartitioniert, oder ein abgebrochener
// Umbau hat Zeilen in der Alt-Tabelle zurückgelassen.
func (d *DB) rebuildDue(q queryer, table string) (bool, error) {
	kind, err := d.dial.tableKind(q, table)
	if err != nil || kind == 'r' {
		return kind == 'r', err
	}
	old, err := d.dial.tableKind(q, asideName(table, asideGeo))
	return old != 0, err
}

// rebuildPartitioned überführt eine unpartitionierte Bestands-Tabelle in
// die partitionierte Form: eingehende FKs lösen (auf ein partitioniertes
// Ziel sind sie nicht darstellbar — die Engine prüft weiter), Indizes
// beiseite benennen, Tabelle wegbenennen, partitioniert neu anlegen,
// Zeilen kopieren, Alt-Tabelle fallen lassen.
//
// Bewusst Schritt für Schritt statt einer großen Transaktion (YB) — jede
// Anweisung ist für sich wiederholbar, ein abgebrochener Lauf wird beim
// nächsten Migrate an der Marke `<tabelle>_vorgeo` fortgesetzt. Während
// der Kopie sichtbare Zeilen sind vollständig, sobald die Kopie durch ist;
// Schreibzugriffe treffen ab der Neuanlage die neue Tabelle und gehen
// nicht verloren (die Kopie überspringt vorhandene Schlüssel).
func (d *DB) rebuildPartitioned(ctx context.Context, q queryer, spec geoTableSpec) error {
	old := asideName(spec.table, asideGeo)
	oldKind, err := d.dial.tableKind(q, old)
	if err != nil {
		return err
	}
	curKind, err := d.dial.tableKind(q, spec.table)
	if err != nil {
		return err
	}
	if curKind == 'r' && oldKind != 0 {
		return fmt.Errorf("orm: %s und %s existieren beide unpartitioniert — manuell auflösen", spec.table, old)
	}

	if curKind == 'r' {
		fks, err := d.dial.incomingFKs(q, spec.table)
		if err != nil {
			return err
		}
		for _, fk := range fks {
			if err := d.execDDL(ctx, q, fmt.Sprintf(
				`ALTER TABLE %q DROP CONSTRAINT IF EXISTS %q`, fk[0], fk[1])); err != nil {
				return err
			}
		}
		// Indexnamen sind schemaweit — die Neuanlage würde sonst kollidieren.
		idxs, err := d.dial.tableIndexes(q, spec.table)
		if err != nil {
			return err
		}
		for _, ix := range idxs {
			if strings.HasSuffix(ix, asideGeo) {
				continue
			}
			if err := d.execDDL(ctx, q, fmt.Sprintf(
				`ALTER INDEX %q RENAME TO %q`, ix, asideName(ix, asideGeo))); err != nil {
				return err
			}
		}
		if err := d.execDDL(ctx, q, fmt.Sprintf(
			`ALTER TABLE %q RENAME TO %q`, spec.table, old)); err != nil {
			return err
		}
		curKind = 0
	}
	// Nach einem Abbruch steht die neue Tabelle vielleicht nur zum Teil. Zuerst
	// die Partitionen: nur so kommen Zeilen aus der DEFAULT-Partition mit.
	if curKind == 'p' {
		if err := d.reconcilePartitions(ctx, q, spec.table, spec.key, d.regionPlacements()); err != nil {
			return err
		}
	}
	keepFK, err := d.keptForeignKeys(ctx, q, old)
	if err != nil {
		return err
	}
	// "Existiert bereits" zählt als erledigt, was fehlt, kommt dazu.
	for _, stmt := range spec.create(keepFK) {
		if err := d.execDDL(ctx, q, stmt); err != nil {
			return fmt.Errorf("%w (%s)", err, strings.Join(strings.Fields(stmt), " "))
		}
	}
	if oldKind, err = d.dial.tableKind(q, old); err != nil || oldKind == 0 {
		return err
	}

	if err := d.copyMissingRows(ctx, q, old, spec.table, spec.key); err != nil {
		return duplicateRows(err, old, spec.table)
	}
	_, err = q.ExecContext(ctx, fmt.Sprintf(`DROP TABLE %q`, old))
	return err
}

// duplicateRows nennt bei verletzter Eindeutigkeit, was zu bereinigen ist. Aus
// dem Detail der Datenbank nur die Spalten: Die Werte gehören nicht ins Log.
func duplicateRows(err error, old, table string) error {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		return err
	}
	columns, _, found := strings.Cut(strings.TrimPrefix(pgErr.Detail, "Key "), "=")
	if !found {
		columns = pgErr.ConstraintName
	}
	return fmt.Errorf("orm: Zeilen aus %s verletzen in %s die Eindeutigkeit %s — Dubletten bereinigen "+
		"(je Wert eine Zeile behalten) und Migrate erneut starten, es setzt fort: %w",
		old, table, columns, constraintErr(err, ErrInvalidReference))
}

// copyMissingRows kopiert die Zeilen von from nach to über die Schnittmenge
// der Spalten (die Alt-Tabelle kann zusätzliche deprecated-Spalten tragen),
// idempotent per Schlüssel: vorhandene Zeilen bleiben unberührt.
func (d *DB) copyMissingRows(ctx context.Context, q queryer, from, to string, key []string) error {
	fromCols, err := d.dial.tableColumns(q, from)
	if err != nil {
		return err
	}
	toCols, err := d.dial.tableColumns(q, to)
	if err != nil {
		return err
	}
	have := map[string]bool{}
	for _, c := range toCols {
		have[c] = true
	}
	var cols []string
	for _, c := range fromCols {
		if have[c] {
			cols = append(cols, c)
		}
	}
	match := make([]string, len(key))
	for i, k := range key {
		match[i] = fmt.Sprintf("p.%q = a.%q", k, k)
	}
	return d.copyInBatches(ctx, q, from, key[0], func(lo, hi string, hasHi bool) (string, []any) {
		where := fmt.Sprintf(`a.%q > ?`, key[0])
		args := []any{lo}
		if hasHi {
			where += fmt.Sprintf(` AND a.%q <= ?`, key[0])
			args = append(args, hi)
		}
		return fmt.Sprintf(
			`INSERT INTO %q (%s) SELECT %s FROM %q a WHERE %s AND NOT EXISTS (SELECT 1 FROM %q p WHERE %s)`,
			to, quoteAll(cols...), prefixedCols("a", cols), from, where, to, strings.Join(match, " AND ")), args
	})
}

const copyBatchDefault = 5000

// copyInBatches zerlegt das Kopieren nach dem Wertebereich der ersten
// Schlüsselspalte in Schritte von höchstens copyBatch Zeilen (bei mehrspaltigen
// Schlüsseln können es mehr sein: ein Wert wird nie geteilt). Jeder Schritt
// ist ein eigener, kurzer Befehl: kein statement_timeout reißt eine
// Millionenzeilen-Kopie ab, keine Transaktion hält Sperren und Speicher. Ein
// Abbruch lässt die Alt-Tabelle unberührt; der nächste Lauf überspringt, was
// schon drüben ist (NOT EXISTS), und macht weiter.
func (d *DB) copyInBatches(ctx context.Context, q queryer, from, keyCol string,
	stmt func(lo, hi string, hasHi bool) (string, []any)) error {
	size := d.copyBatch
	if size <= 0 {
		size = copyBatchDefault
	}
	lo := ""
	for {
		var hi string
		hasHi := true
		err := q.QueryRowContext(ctx, fmt.Sprintf(
			`SELECT %q FROM (SELECT %q FROM %q WHERE %q > ? ORDER BY %q LIMIT %d) k ORDER BY %q DESC LIMIT 1`,
			keyCol, keyCol, from, keyCol, keyCol, size, keyCol), lo).Scan(&hi)
		if errors.Is(err, sql.ErrNoRows) {
			return nil // nichts mehr jenseits von lo
		}
		if err != nil {
			return err
		}
		query, args := stmt(lo, hi, hasHi)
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
// Partition je Region. Läuft bei jedem Migrate; ein abgebrochener Umbau
// (Marke `<tabelle>_vorglobal`) wird fortgesetzt.
func (d *DB) reconcileGlobal(ctx context.Context, q queryer, m *model) error {
	if m.kind == kindEventSourced {
		return d.refuseGlobalPartitioned(q, m)
	}
	kind, err := d.dial.tableKind(q, m.table)
	if err != nil {
		return err
	}
	old, err := d.dial.tableKind(q, asideName(m.table, asideGlobal))
	if err != nil {
		return err
	}
	if kind != 'p' && old == 0 {
		return nil
	}
	// Der Umbau ist wiederaufnehmbar: ein Konfliktabbruch (YugabyteDB meldet
	// unter gleichzeitiger DDL "catalog snapshot invalidated", SQLSTATE 40001,
	// auch bei Abfragen) lässt ihn ab dem Marker erneut laufen.
	for attempt := 1; ; attempt++ {
		err := d.rebuildUnpartitioned(ctx, q, m, kind)
		if err == nil {
			return nil
		}
		if !isRetryable(err) || attempt >= 10 {
			return fmt.Errorf("orm: %s auf GeoGlobal umstellen: %w", m.table, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
		if kind, err = d.dial.tableKind(q, m.table); err != nil {
			return err
		}
	}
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

// rebuildUnpartitioned ist die Umkehrung von rebuildPartitioned: Indizes
// beiseite benennen, Tabelle wegbenennen (`_vorglobal`), unpartitioniert neu
// anlegen, Zeilen kopieren, Alt-Tabelle fallen lassen, Fremdschlüssel der
// Kindtabellen nachziehen. Jeder Schritt ist wiederholbar; ein Abbruch setzt
// beim nächsten Migrate an der Marke fort.
//
// Schlägt die Kopie an der jetzt globalen Eindeutigkeit fehl, steht die Alt-
// Tabelle noch da: Dubletten dort bereinigen, Migrate erneut starten.
func (d *DB) rebuildUnpartitioned(ctx context.Context, q queryer, m *model, curKind byte) error {
	table, old := m.table, asideName(m.table, asideGlobal)
	oldKind, err := d.dial.tableKind(q, old)
	if err != nil {
		return err
	}
	if curKind == 'p' {
		if oldKind != 0 {
			return fmt.Errorf("%s (partitioniert) und %s existieren beide — manuell auflösen", table, old)
		}
		if err := d.setAsidePartitioned(ctx, q, table, old); err != nil {
			return err
		}
		if err := d.renameDeclaredIndexesAside(ctx, q, m); err != nil {
			return err
		}
	}
	keepFK, err := d.keptForeignKeys(ctx, q, old)
	if err != nil {
		return err
	}
	// Anlegen ist idempotent (execDDL kennt "existiert bereits"): auch eine
	// halb angelegte Tabelle eines abgebrochenen Laufs wird vervollständigt.
	for _, stmt := range tableSQL(d, m, keepFK) {
		if err := d.execDDL(ctx, q, stmt); err != nil {
			return fmt.Errorf("%w (%s)", err, strings.Join(strings.Fields(stmt), " "))
		}
	}
	if err := d.ensureDeclaredIndexes(ctx, q, m); err != nil {
		return err
	}
	if err := d.copyMissingRows(ctx, q, old, table, []string{m.pk.column}); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return fmt.Errorf("orm: Zeilen aus %s verletzen die globale Eindeutigkeit (%s) — "+
				"Dubletten in %s bereinigen (je Wert eine Zeile behalten) und Migrate erneut starten, "+
				"es setzt fort: %w", old, pgErr.ConstraintName, old, err)
		}
		return err
	}
	if err := d.execDDL(ctx, q, fmt.Sprintf(`DROP TABLE %q`, old)); err != nil {
		return err
	}
	return d.restoreIncomingFKs(ctx, q, m)
}

// setAsidePartitioned benennt Tabelle und Indizes einer partitionierten
// Tabelle beiseite (Indexnamen sind schemaweit).
func (d *DB) setAsidePartitioned(ctx context.Context, q queryer, table, old string) error {
	idxs, err := d.dial.tableIndexes(q, table)
	if err != nil {
		return err
	}
	for _, ix := range idxs {
		if strings.HasSuffix(ix, asideGlobal) {
			continue
		}
		if err := d.execDDL(ctx, q, fmt.Sprintf(`ALTER INDEX %q RENAME TO %q`, ix, asideName(ix, asideGlobal))); err != nil {
			return err
		}
	}
	return d.execDDL(ctx, q, fmt.Sprintf(`ALTER TABLE %q RENAME TO %q`, table, old))
}

// renameDeclaredIndexesAside benennt die deklarierten Indizes beiseite, auch
// wenn tableIndexes sie nicht liefert (YugabyteDB listet die Indizes einer
// partitionierten Tabelle nicht auf). Sonst hielte "existiert bereits" die
// Neuanlage für erledigt, und mit der Alt-Tabelle verschwände der Index.
func (d *DB) renameDeclaredIndexesAside(ctx context.Context, q queryer, m *model) error {
	have, err := d.dial.indexes(q)
	if err != nil {
		return err
	}
	for _, ix := range modelIndexes(m, false) {
		if owner := have[ix.name].table; owner != "" && !sameName(owner, asideName(m.table, asideGlobal)) {
			continue // gehört einer anderen Tabelle
		}
		aside := asideName(ix.name, asideGlobal)
		if err := d.execDDL(ctx, q, fmt.Sprintf(`ALTER INDEX IF EXISTS %q RENAME TO %q`, ix.name, aside)); err != nil {
			return err
		}
	}
	return nil
}

// ensureDeclaredIndexes stellt vor dem Kopieren sicher, dass die neue Tabelle
// ihre Indizes wirklich trägt und sie einsatzbereit sind — allen voran die
// Eindeutigkeit, die beim Kopieren Dubletten aufdecken soll. YugabyteDB baut
// einen Index im Hintergrund auf; solange er nicht gültig ist, erzwingt er
// nichts, und unter gleichzeitiger DDL dauert das spürbar. Fehlende Indizes
// werden angelegt, ungültige abgewartet und nach 30 Sekunden einmal neu
// angelegt (höchstens zwei Minuten).
func (d *DB) ensureDeclaredIndexes(ctx context.Context, q queryer, m *model) error {
	have, err := d.dial.indexes(q)
	if err != nil {
		return err
	}
	stmts := map[string]string{}
	for _, ix := range modelIndexes(m, false) {
		ix = ix.besides(have)
		stmts[ix.name] = ix.createSQL(d.dial)
	}
	waited := map[string]int{}
	for range 240 {
		bad, err := d.unusableIndexes(q, m, stmts)
		if err != nil {
			return err
		}
		if len(bad) == 0 {
			return nil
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
	return fmt.Errorf("orm: Indizes auf %s werden nicht gültig: %s", m.table, strings.Join(slices.Sorted(maps.Keys(stmts)), ", "))
}

// unusableIndexes nennt die deklarierten Indizes, die fehlen oder nicht fertig
// gebaut sind.
func (d *DB) unusableIndexes(q queryer, m *model, declared map[string]string) ([]string, error) {
	have, err := d.dial.indexes(q)
	if err != nil {
		return nil, err
	}
	var bad []string
	for _, name := range slices.Sorted(maps.Keys(declared)) {
		if st := have[name]; !sameName(st.table, m.table) || !st.valid {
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
	existing, err := d.dial.incomingFKs(q, m.table)
	if err != nil {
		return err
	}
	have := map[string]bool{}
	for _, fk := range existing {
		have[fk[1]] = true
	}
	for _, child := range m.referencedBy {
		if child.kind == kindEventSourced {
			continue // Read-Models tragen nie FKs
		}
		for _, f := range child.fields {
			name := fmt.Sprintf("fk_%s_%s", child.table, f.column)
			if f.ref != m || have[name] {
				continue
			}
			err := constraintErr(d.execDDL(ctx, q, fmt.Sprintf(
				`ALTER TABLE %q ADD CONSTRAINT %q FOREIGN KEY (%q) REFERENCES %q (%q) ON DELETE %s`,
				child.table, name, f.column, m.table, m.pk.column, f.refOn.sql())), ErrInvalidReference)
			switch {
			case errors.Is(err, ErrInvalidReference):
				// Ohne Fremdschlüssel setzt ORM++ die Regel selbst durch.
				slog.Warn("orm: kein Fremdschlüssel, der Bestand hat Verweise ohne Ziel", "tabelle", child.table, "spalte", f.column)
			case err != nil:
				return fmt.Errorf("orm: Fremdschlüssel %s.%s: %w", child.table, f.column, err)
			}
			have[name] = true // referencedBy kann ein Kind mehrfach führen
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
// Anlage ab — dann wird die Partition daneben gebaut, die Zeilen ziehen um
// und sie wird angeschlossen. Ein abgebrochener Lauf hinterlässt die noch
// nicht angeschlossene Tabelle; der nächste Aufruf führt ihn zu Ende.
func (d *DB) createGeoPartition(ctx context.Context, q queryer, table string, key []string, r regionPlacement, have map[string]string) error {
	pending, err := d.dial.tableColumns(q, geoPartName(table, r.name))
	if err != nil {
		return err
	}
	stranded := int64(0)
	if _, ok := have[geoDefaultRegion]; ok {
		if stranded, err = d.countGeoRows(ctx, q, geoPartName(table, geoDefaultRegion), r.name); err != nil {
			return err
		}
	}
	if len(pending) == 0 && stranded == 0 {
		return d.execEach(ctx, q, d.dial.partitionSQL(table, []regionPlacement{r}))
	}
	cols, err := d.dial.tableColumns(q, table)
	if err != nil {
		return err
	}
	// Ereignisse sind unveränderlich: Ersetzt wird dort nur die Kopie desselben
	// Ereignisses, ein abweichendes unter gleicher Nummer bleibt erhalten.
	if slices.Contains(cols, "event_id") {
		key = append(slices.Clip(key), "event_id")
	}
	return d.adoptRegion(ctx, q, d.dial.adoptRegionSQL(table, key, r))
}

// adoptAttempts: Schreibt jemand fortlaufend in die DEFAULT-Partition, gibt die
// Übernahme irgendwann auf.
const adoptAttempts = 20

// adoptRegion übernimmt die Zeilen einer Region aus der DEFAULT-Partition. Was
// währenddessen dorthin geschrieben wird, holt der nächste Durchgang: Erst wenn
// nichts mehr dort liegt, nimmt ATTACH die Partition an.
func (d *DB) adoptRegion(ctx context.Context, q queryer, a regionAdoption) error {
	if err := d.execEach(ctx, q, a.prepare); err != nil {
		return err
	}
	for attempt := 1; ; attempt++ {
		for _, stmt := range []string{a.dropStale, a.move} {
			if _, err := q.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		if d.afterCopyBatch != nil {
			if err := d.afterCopyBatch(); err != nil {
				return err
			}
		}
		err := d.execEach(ctx, q, a.attach)
		var pgErr *pgconn.PgError
		switch {
		case !errors.As(err, &pgErr):
			return err
		case pgErr.Code == "23505":
			return fmt.Errorf("orm: doppelte Werte in %s — bereinigen (je Wert eine Zeile behalten) "+
				"und Migrate erneut starten, es setzt fort: %w", a.part, err)
		case pgErr.Code != "23514" || attempt >= adoptAttempts:
			return err
		}
	}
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

// RemoveRegion entfernt eine Region physisch aus dem Cluster: die
// Partitionen werden abgeräumt und das Topologie-Register auf 'removed'
// gesetzt. Hält die Region noch Daten, schlägt der Aufruf fehl und nennt
// die betroffenen Tabellen — Zeilen zieht MoveTenant/SetGeo um, nicht
// diese Operation.
//
// Voraussetzung: die Region ist in dieser App-Ausgabe nicht mehr
// deklariert. Sonst legte der nächste Migrate sie sofort wieder an.
func (d *DB) RemoveRegion(ctx context.Context, name string) error {
	if !d.migrated {
		return fmt.Errorf("orm: Migrate muss vor RemoveRegion laufen")
	}
	if d.regions[name] {
		return fmt.Errorf("orm: Region %s ist noch in Topology deklariert — erst aus der Deklaration nehmen und ausrollen", name)
	}
	var registered int
	if err := d.q().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM ormpp_geo_regions WHERE name = ?`, name).Scan(&registered); err != nil {
		return err
	}
	if registered == 0 {
		return fmt.Errorf("orm: Region %q ist nicht registriert: %w", name, ErrRegionNotActive)
	}
	var withData []string
	var drop []string
	for _, m := range d.reg.ordered {
		tables := []string{m.table}
		partTables := map[string]bool{m.table: d.partModel(m)}
		if m.kind == kindEventSourced {
			ev, ar, sn := esEventsTable(m), esArchiveTable(m), esSnapsTable(m)
			tables = append(tables, ev, ar, sn)
			partTables[ev] = d.dial.partitionClause() != "" && m.opts.geoMode != geoGlobal
			partTables[ar] = d.partModel(m)
			partTables[sn] = d.partModel(m)
		}
		for _, t := range tables {
			cols, err := d.dial.tableColumns(d.q(), t)
			if err != nil {
				return err
			}
			if len(cols) == 0 {
				continue
			}
			n, err := d.countGeoRows(ctx, d.q(), t, name)
			if err != nil {
				return err
			}
			if n > 0 {
				withData = append(withData, fmt.Sprintf("%s (%d)", t, n))
				continue
			}
			if partTables[t] {
				drop = append(drop, geoPartName(t, name))
			}
		}
	}
	if len(withData) > 0 {
		return fmt.Errorf("orm: Region %s hält noch Daten: %s — vorher mit MoveTenant/SetGeo umziehen: %w",
			name, strings.Join(withData, ", "), ErrRegionHasData)
	}
	for _, t := range drop {
		if _, err := d.q().ExecContext(ctx, `DROP TABLE IF EXISTS `+quoteIdent(t)); err != nil {
			return fmt.Errorf("orm: Partition %s entfernen: %w", t, err)
		}
	}
	_, err := d.q().ExecContext(ctx,
		`UPDATE ormpp_geo_regions SET status = 'removed' WHERE name = ?`, name)
	return err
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
	if err := d.moveTenantRows(ctx, tenant, toRegion); err != nil {
		return err
	}
	// Eine währenddessen begonnene Migration hat Alt-Tabellen, die niemand mitgenommen hat.
	return d.refuseDuringReplace(ctx)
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
	same := make([]string, len(key))
	for i, k := range key {
		same[i] = fmt.Sprintf("b.%q = a.%q", k, k)
	}
	_, err := q.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %[1]q AS a WHERE %[2]s AND EXISTS (
		SELECT 1 FROM %[1]q b WHERE %[3]s AND b.geo <> a.geo AND (b.aggregate_seq > a.aggregate_seq
			OR b.aggregate_seq = a.aggregate_seq AND (b.geo = %[4]s OR a.geo <> %[4]s AND b.geo < a.geo)))`,
		table, f.cond, strings.Join(same, " AND "), sqlLit(to)), f.args...)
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
	for attempt := 1; ; {
		var n int
		err := inTransaction(ctx, h, func(h Handle) (err error) {
			n, err = d.moveEventBatch(ctx, h, m, f, to)
			return err
		})
		switch {
		case err == nil && n == 0:
			return nil
		case err == nil:
			attempt = 1
		// Ohne Advisory-Sperren kann ein Append am Ziel dieselbe Nummer ziehen.
		case h.inTx() || attempt > appendRetries || !isSeqCollision(err, esEventsTable(m)):
			return err
		default:
			attempt++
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
func (d *DB) moveEventBatch(ctx context.Context, h Handle, m *model, f geoFilter, to string) (int, error) {
	ev := esEventsTable(m)
	outside := append(append([]any{}, f.args...), to)
	from, err := queryStrings(ctx, h.q(), fmt.Sprintf(
		`SELECT DISTINCT "geo" FROM %q WHERE %s AND "geo" <> ?`, ev, f.cond), outside)
	if err != nil || len(from) == 0 {
		return 0, err
	}
	if err := d.lockRegions(ctx, h.q(), ev, append(slices.Clone(from), to)); err != nil {
		return 0, err
	}
	// Nur gesperrte Regionen: Eine inzwischen dazugekommene folgt im nächsten Stapel.
	ids, err := nextAggregates(ctx, h.q(), ev, f, from)
	if err != nil || len(ids) == 0 {
		return 0, err
	}
	batch, err := d.lockAggregates(ctx, h.q(), ev, f, from, ids)
	if err != nil || len(batch) == 0 {
		return 0, err
	}
	archived, err := archivedRefs(ctx, h.q(), m, ids, f, from, to)
	if err != nil {
		return 0, err
	}
	if err := renumber(ctx, h.q(), ev, append(batch, archived...), to); err != nil {
		return 0, err
	}
	if err := d.moveSnapshots(ctx, h.q(), m, f, ids, to); err != nil {
		return 0, err
	}
	return len(batch), d.capCheckpoints(ctx, h.q(), m, from...)
}

// nextAggregates wählt die Aggregate des nächsten Stapels: zusammen höchstens
// geoMoveBatch Events, ein größeres Aggregat geht allein.
func nextAggregates(ctx context.Context, q queryer, ev string, f geoFilter, from []string) ([]string, error) {
	where := fmt.Sprintf(`%s AND "geo" IN (%s)`, f.cond, sqlLits(from))
	oldest, err := queryStrings(ctx, q, fmt.Sprintf(
		`SELECT "aggregate_id" FROM %q WHERE %s ORDER BY "geo", "seq" LIMIT %d`, ev, where, geoMoveBatch), f.args)
	if err != nil {
		return nil, err
	}
	var ids []string
	seen := map[string]bool{}
	for _, id := range oldest {
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	sizes, err := aggregateSizes(ctx, q, ev, where, f.args, ids)
	if err != nil {
		return nil, err
	}
	events := 0
	for i, id := range ids {
		if events += sizes[id]; events > geoMoveBatch && i > 0 {
			return ids[:i], nil
		}
	}
	return ids, nil
}

func aggregateSizes(ctx context.Context, q queryer, ev, where string, args []any, ids []string) (map[string]int, error) {
	sizes := map[string]int{}
	for in, more := range inIDs(ids) {
		query := fmt.Sprintf(`SELECT "aggregate_id", COUNT(*) FROM %q WHERE %s AND "aggregate_id"%s GROUP BY "aggregate_id"`,
			ev, where, in)
		if err := addSizes(ctx, q, sizes, query, append(slices.Clone(args), more...)); err != nil {
			return nil, err
		}
	}
	return sizes, nil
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
		sizes[id] = n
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
func renumber(ctx context.Context, q queryer, ev string, refs []eventRef, to string) error {
	slices.SortFunc(refs, func(a, b eventRef) int {
		return cmp.Or(cmp.Compare(a.geo, b.geo), cmp.Compare(a.seq, b.seq))
	})
	var top int64
	if err := q.QueryRowContext(ctx, fmt.Sprintf(
		`SELECT COALESCE(MAX("seq"), 0) FROM %q WHERE "geo" = ?`, ev), to).Scan(&top); err != nil {
		return err
	}
	var moved int
	for i, r := range refs {
		res, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE %q SET "geo" = ?, "seq" = ?
			WHERE "aggregate_id" = ? AND "aggregate_seq" = ? AND "geo" = ?`, r.table),
			to, top+int64(i)+1, r.agg, r.aseq, r.geo)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		moved += int(n)
	}
	// Ohne diese Prüfung liefe die Schleife endlos, wenn ein Nebenläufiger
	// die Zeilen zwischen SELECT und UPDATE verändert hat.
	if moved == 0 {
		return fmt.Errorf("orm: %s: %d Zeilen zum Umzug gefunden, keine verändert — nebenläufige Änderung?", ev, len(refs))
	}
	return nil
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
