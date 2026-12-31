package orm

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
)

// Ein Umbau ohne Transaktion (YugabyteDB) kann zwischen den Umbenennungen
// abbrechen, eine Übernahme zwischen Umhängen und Anschließen. Beides wird zu
// Ende geführt, ohne eine Zeile zu verlieren.

// healSwaps läuft, bevor irgendetwas Tabellen anlegt: Unter dem echten Namen
// fehlte sonst die Tabelle.
func (d *DB) healSwaps(ctx context.Context) error {
	if d.dial.partitionClause() == "" {
		return nil
	}
	if older, err := d.olderInstance(ctx); err != nil || older {
		return err
	}
	done := func() (bool, error) {
		tables, err := schemaTables(ctx, d.q())
		return !slices.ContainsFunc(d.healSpecs(), func(s geoTableSpec) bool { return swapBroken(s.table, tables) }), err
	}
	if ok, err := done(); err != nil || ok {
		return err
	}
	ok, err := d.awaitLease(ctx, geoLease, geoLeaseTTL, done)
	if err != nil || !ok {
		return err
	}
	ctx, release := d.holdLease(ctx, geoLease, geoLeaseTTL)
	defer release()
	return retryConflicts(ctx, func() error {
		return d.onConn(ctx, func(q queryer) error {
			for _, spec := range d.healSpecs() {
				if err := d.healSwap(ctx, q, spec); err != nil {
					return fmt.Errorf("orm: abgebrochenen Umbau von %s zu Ende führen: %w", spec.table, err)
				}
			}
			return nil
		})
	})
}

// healSpecs sind alle Tabellen, die je umgebaut werden, auch ohne deklarierte Topologie.
func (d *DB) healSpecs() []geoTableSpec {
	var out []geoTableSpec
	for _, m := range d.reg.ordered {
		out = append(out, d.layoutSpecs(m, d.partModel(m))...)
	}
	return out
}

func swapBroken(table string, tables map[string]bool) bool {
	has := func(mark string) bool { return tables[asideName(table, mark)] }
	return has(asideOld) || has(asideNew) || !tables[table] && (has(asideGeo) || has(asideGlobal))
}

func (d *DB) healSwap(ctx context.Context, q queryer, spec geoTableSpec) error {
	tables, err := schemaTables(ctx, q)
	if err != nil || !swapBroken(spec.table, tables) {
		return err
	}
	name := func(mark string) string { return asideName(spec.table, mark) }
	current, built, retired := tables[spec.table], tables[name(asideNew)], tables[name(asideOld)]
	switch {
	case retired && built && current: // jemand hat die Tabelle mitten im Tausch neu angelegt
		err = d.absorbRecreated(ctx, q, spec)
	case retired && (built || current): // im zweiten Fall fehlen nur noch Indexnamen
		err = d.finishHealed(ctx, q, spec)
	case current && built: // ein Rest wird nie weitergeführt, so kommt nichts Gelöschtes zurück
		return d.execDDL(ctx, q, fmt.Sprintf(`DROP TABLE %q CASCADE`, name(asideNew)))
	case !current && retired:
		return d.renameTable(ctx, q, name(asideOld), spec.table)
	case !current && built:
		return fmt.Errorf("orm: %s fehlt und nur %s ist da — manuell auflösen", spec.table, name(asideNew))
	case !current && tables[name(asideGeo)]:
		return d.renameTable(ctx, q, name(asideGeo), spec.table)
	case !current:
		return d.renameTable(ctx, q, name(asideGlobal), spec.table)
	}
	if err != nil {
		return err
	}
	return d.execDDL(ctx, q, fmt.Sprintf(`DROP TABLE IF EXISTS %q`, name(asideOld)))
}

func (d *DB) renameTable(ctx context.Context, q queryer, from, to string) error {
	return d.execDDL(ctx, q, fmt.Sprintf(`ALTER TABLE %q RENAME TO %q`, from, to))
}

func (d *DB) finishHealed(ctx context.Context, q queryer, spec geoTableSpec) error {
	have, err := d.dial.indexes(q)
	if err != nil {
		return err
	}
	spec.avoidClashes(have)
	return d.finishSwap(ctx, q, spec, func(stmt string) error { return d.execDDL(ctx, q, stmt) })
}

// absorbRecreated nimmt mit, was in die neu angelegte Tabelle geschrieben wurde,
// und führt den Tausch zu Ende.
func (d *DB) absorbRecreated(ctx context.Context, q queryer, spec geoTableSpec) error {
	err := d.withWritesHeld(ctx, q, lockSet{table: spec.table}, func(h held) error {
		if err := d.insertMissing(h.ctx, h.q, spec, spec.table, asideName(spec.table, asideNew)); err != nil {
			return err
		}
		if err := h.confirm(); err != nil {
			return err
		}
		return h.run(fmt.Sprintf(`DROP TABLE %q`, spec.table))
	})
	if err != nil {
		return err
	}
	return d.finishHealed(ctx, q, spec)
}

// schemaTables sind die Tabellen im Schema.
func schemaTables(ctx context.Context, q queryer) (map[string]bool, error) {
	names, err := readCatalog(ctx, q, func(rows *sql.Rows) (name string, err error) {
		err = rows.Scan(&name)
		return name, err
	}, `SELECT relname FROM pg_class WHERE relkind IN ('r', 'p') AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid`)
	out := make(map[string]bool, len(names))
	for _, n := range names {
		out[n] = true
	}
	return out, err
}

// mergeLegacy: Ältere Stände legten die Tabelle im Betrieb leer neu an und ließen
// die noch nicht kopierten Zeilen daneben.
func (d *DB) mergeLegacy(ctx context.Context, q queryer, spec geoTableSpec, old string) error {
	if err := d.completeTable(ctx, q, spec, old); err != nil {
		return err
	}
	err := d.withWritesHeld(ctx, q, lockSet{table: spec.table}, func(h held) error {
		if err := d.insertMissing(h.ctx, h.q, spec, old, spec.table); err != nil {
			return err
		}
		if err := d.carryDualWrite(h.ctx, h.q, spec.table, old, spec.table, h.run); err != nil {
			return err
		}
		return h.confirm()
	})
	if err != nil {
		return err
	}
	return d.execDDL(ctx, q, fmt.Sprintf(`DROP TABLE %q`, old))
}

// completeTable ergänzt, was an einer halb angelegten Tabelle fehlt.
func (d *DB) completeTable(ctx context.Context, q queryer, spec geoTableSpec, old string) error {
	// Zuerst die Partitionen: nur so kommen Zeilen aus der DEFAULT-Partition mit.
	if spec.part {
		if err := d.reconcilePartitions(ctx, q, spec.table, spec.key, d.regionPlacements()); err != nil {
			return err
		}
	}
	keep, err := d.keptForeignKeys(ctx, q, old)
	if err != nil {
		return err
	}
	// "Existiert bereits" zählt als erledigt, was fehlt, kommt dazu.
	for _, stmt := range spec.create(keep) {
		if err := d.execDDL(ctx, q, stmt); err != nil {
			return fmt.Errorf("%w (%s)", err, strings.Join(strings.Fields(stmt), " "))
		}
	}
	return d.ensureIndexes(ctx, q, spec.table, spec.indexes)
}

// insertMissing ergänzt in to die Zeilen aus from, die dort fehlen. Dieselbe
// Zeile hat denselben Schlüssel und denselben Mandanten: Was einem anderen
// gehört, ist keine Kopie.
func (d *DB) insertMissing(ctx context.Context, q queryer, spec geoTableSpec, from, to string) error {
	cols, err := d.sharedColumns(q, from, to)
	if err != nil {
		return err
	}
	if err := d.refuseForeignRows(ctx, q, spec, from, to, cols); err != nil {
		return err
	}
	match := rowMatch(spec.key, spec.m.tenanted())
	err = d.copyInBatches(ctx, q, from, spec.key[0], func(lo, hi string) (string, []any) {
		return fmt.Sprintf(`INSERT INTO %q (%s) SELECT %s FROM %q a WHERE a.%q > ? AND a.%q <= ?
			AND NOT EXISTS (SELECT 1 FROM %q p WHERE %s)`,
			to, quoteAll(cols...), prefixedCols("a", cols), from, spec.key[0], spec.key[0], to, match), []any{lo, hi}
	})
	if err != nil {
		return duplicateRows(err, from)
	}
	return firstRow(ctx, q, fmt.Sprintf(`SELECT %s FROM %q a WHERE NOT EXISTS (SELECT 1 FROM %q p WHERE %s) LIMIT 1`,
		rowKeyExpr(spec.key), from, to, match), func(key string) error {
		return fmt.Errorf("orm: Zeile %s aus %s hat in %s kein Gegenstück — nicht gelöscht", key, from, to)
	})
}

// refuseForeignRows meldet, wo ein Schlüssel im Ziel einem anderen Mandanten gehört.
func (d *DB) refuseForeignRows(ctx context.Context, q queryer, spec geoTableSpec, from, to string, cols []string) error {
	if !spec.m.tenanted() {
		return nil
	}
	clash := rowMatch(spec.key, false) + ` AND p.tenant_id <> a.tenant_id`
	if slices.Contains(cols, "geo") {
		clash += ` AND p.geo = a.geo`
	}
	return firstRow(ctx, q, fmt.Sprintf(`SELECT %s FROM %q a WHERE EXISTS (SELECT 1 FROM %q p WHERE %s) LIMIT 1`,
		rowKeyExpr(spec.key), from, to, clash), func(key string) error {
		return fmt.Errorf("orm: Schlüssel %s in %s gehört in %s einem anderen Mandanten — manuell auflösen: %w",
			key, from, to, ErrUniqueConflict)
	})
}

func rowMatch(key []string, tenanted bool) string {
	match := make([]string, len(key))
	for i, k := range key {
		match[i] = fmt.Sprintf("p.%q = a.%q", k, k)
	}
	if tenanted {
		match = append(match, "p.tenant_id = a.tenant_id")
	}
	return strings.Join(match, " AND ")
}

func rowKeyExpr(key []string) string {
	parts := make([]string, len(key))
	for i, k := range key {
		parts[i] = fmt.Sprintf("a.%q::text", k)
	}
	return strings.Join(parts, " || '/' || ")
}

// firstRow meldet die erste Zeile der Abfrage als Fehler, keine Zeile als Erfolg.
func firstRow(ctx context.Context, q queryer, query string, fail func(string) error) error {
	var found string
	switch err := q.QueryRowContext(ctx, query).Scan(&found); err {
	case nil:
		return fail(found)
	case sql.ErrNoRows:
		return nil
	default:
		return err
	}
}

// tableIDs nennt je Tabelle ihre Kennung in der Datenbank; ohne Umbauten ist die Liste leer.
func (d *DB) tableIDs(ctx context.Context) (map[string]int64, error) {
	if d.dial.partitionClause() == "" {
		return nil, nil
	}
	type table struct {
		name string
		id   int64
	}
	list, err := readCatalog(ctx, d.q(), func(rows *sql.Rows) (t table, err error) {
		err = rows.Scan(&t.name, &t.id)
		return t, err
	}, `SELECT relname, oid::bigint FROM pg_class WHERE relkind IN ('r', 'p')
		AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid`)
	out := make(map[string]int64, len(list))
	for _, t := range list {
		out[t.name] = t.id
	}
	return out, err
}

// sameTables: Ein Lesestand von vor einem Umbau sieht die neu gebaute Tabelle leer.
func (d *DB) sameTables(ctx context.Context, before map[string]int64) error {
	now, err := d.tableIDs(ctx)
	if err != nil {
		return err
	}
	for _, t := range d.tenantTables() {
		if t = clipName(t, pgMaxName); before[t] != now[t] {
			return fmt.Errorf("%w: %s wurde während des Exports umgebaut, bitte erneut exportieren", ErrMigrationPending, t)
		}
	}
	return nil
}
