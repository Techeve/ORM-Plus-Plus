package orm

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
)

// recoverStrays holt Zeilen aus einer nicht angeschlossenen Partition zurück, die
// eine abgebrochene Übernahme hinterlassen hat.
func (d *DB) recoverStrays(ctx context.Context, q queryer, table string, key []string) error {
	regions, err := d.knownRegions(ctx, q)
	if err != nil {
		return err
	}
	for _, r := range regions {
		part := clipName(geoPartName(table, r), pgMaxName)
		stray, err := d.detached(ctx, q, part)
		if err != nil || !stray {
			if err != nil {
				return err
			}
			continue
		}
		rowKey, err := d.rowKey(q, table, key)
		if err != nil {
			return err
		}
		err = d.withWritesHeld(ctx, q, lockSet{table: table}, func(h held) error {
			return d.putBack(h, table, part, rowKey)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// knownRegions sind die deklarierten und die je registrierten Regionen.
func (d *DB) knownRegions(ctx context.Context, q queryer) ([]string, error) {
	names, err := readCatalog(ctx, q, func(rows *sql.Rows) (name string, err error) {
		err = rows.Scan(&name)
		return name, err
	}, `SELECT name FROM ormpp_geo_regions`)
	for _, r := range d.regionDecls {
		names = append(names, r.name)
	}
	slices.Sort(names)
	return slices.Compact(names), err
}

// detached: die Tabelle gibt es, sie ist keine Partition und gehört keinem Model.
func (d *DB) detached(ctx context.Context, q queryer, name string) (bool, error) {
	if slices.ContainsFunc(d.reg.ordered, func(m *model) bool { return sameName(m.table, name) }) {
		return false, nil
	}
	var n int
	err := q.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_class WHERE relname = ? AND relkind = 'r'
		AND NOT relispartition AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid`, name).Scan(&n)
	return n > 0, err
}

// putBack hängt die Zeilen einer nicht angeschlossenen Partition zurück in die
// Tabelle und entfernt sie. Was dort schon steht, ist jünger.
func (d *DB) putBack(h held, table, part string, key []string) error {
	m := d.modelOfTable(table)
	if m == nil {
		return fmt.Errorf("orm: %s gehört zu keinem Model", table)
	}
	if err := d.insertMissing(h.ctx, h.q, geoTableSpec{table: table, key: key, m: m}, part, table); err != nil {
		return err
	}
	if err := h.confirm(); err != nil {
		return err
	}
	return h.run(`DROP TABLE ` + quoteIdent(part))
}

// modelOfTable findet das Model zu einer Tabelle oder Nebentabelle.
func (d *DB) modelOfTable(table string) *model {
	for _, m := range d.reg.ordered {
		if sameName(m.table, table) || m.kind == kindEventSourced && slices.ContainsFunc(
			[]string{esEventsTable(m), esArchiveTable(m), esSnapsTable(m)},
			func(t string) bool { return sameName(t, table) }) {
			return m
		}
	}
	return nil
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
	tables, err := d.regionTables(name)
	if err != nil {
		return err
	}
	if err := d.requireEmptyRegion(ctx, name, tables); err != nil {
		return err
	}
	for _, t := range tables {
		if t.part == "" {
			continue
		}
		if err := d.dropEmptyPartition(ctx, name, t); err != nil {
			return fmt.Errorf("orm: Partition %s entfernen: %w", t.part, err)
		}
	}
	_, err = d.q().ExecContext(ctx,
		`UPDATE ormpp_geo_regions SET status = 'removed' WHERE name = ?`, name)
	return err
}

// regionTable: wo Zeilen einer Region liegen können.
type regionTable struct {
	table string
	part  string // ihre Partition für die Region ("" = keine)
}

func (d *DB) regionTables(region string) ([]regionTable, error) {
	var out []regionTable
	for _, m := range d.reg.ordered {
		tables := []string{m.table}
		parted := map[string]bool{m.table: d.partModel(m)}
		if m.kind == kindEventSourced {
			ev, ar, sn := esEventsTable(m), esArchiveTable(m), esSnapsTable(m)
			tables = append(tables, ev, ar, sn)
			parted[ev] = d.dial.partitionClause() != "" && m.opts.geoMode != geoGlobal
			parted[ar], parted[sn] = d.partModel(m), d.partModel(m)
		}
		for _, t := range tables {
			cols, err := d.dial.tableColumns(d.q(), t)
			if err != nil {
				return nil, err
			}
			rt := regionTable{table: t}
			if parted[t] {
				rt.part = clipName(geoPartName(t, region), pgMaxName)
			}
			if len(cols) > 0 {
				out = append(out, rt)
			}
		}
	}
	return out, nil
}

func (d *DB) requireEmptyRegion(ctx context.Context, region string, tables []regionTable) error {
	var withData []string
	for _, t := range tables {
		n, err := d.countRegion(ctx, d.q(), region, t)
		if err != nil {
			return err
		}
		if n > 0 {
			withData = append(withData, fmt.Sprintf("%s (%d)", t.table, n))
		}
	}
	if len(withData) > 0 {
		return fmt.Errorf("orm: Region %s hält noch Daten: %s — vorher mit MoveTenant/SetGeo umziehen: %w",
			region, strings.Join(withData, ", "), ErrRegionHasData)
	}
	return nil
}

// countRegion zählt auch, was in einer nicht angeschlossenen Partition liegt.
func (d *DB) countRegion(ctx context.Context, q queryer, region string, t regionTable) (int64, error) {
	n, err := d.countGeoRows(ctx, q, t.table, region)
	if err != nil || t.part == "" || d.dial.partitionClause() == "" {
		return n, err
	}
	stray, err := d.detached(ctx, q, t.part)
	if err != nil || !stray {
		return n, err
	}
	var more int64
	err = q.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+quoteIdent(t.part)).Scan(&more)
	return n + more, err
}

// dropEmptyPartition zählt unmittelbar vor dem Löschen erneut, auf PostgreSQL
// unter Sperre: Inzwischen kann geschrieben worden sein.
func (d *DB) dropEmptyPartition(ctx context.Context, region string, t regionTable) error {
	drop := func(q queryer, run ddlRun) error {
		n, err := d.countRegion(ctx, q, region, t)
		if err != nil {
			return err
		}
		if n > 0 {
			return fmt.Errorf("orm: Region %s hält wieder Daten in %s: %w", region, t.table, ErrRegionHasData)
		}
		return run(`DROP TABLE IF EXISTS ` + quoteIdent(t.part))
	}
	if d.transactionalDDL() {
		return d.retryLocked(ctx, t.table, func() error {
			return d.lockedTx(ctx, lockSet{table: t.table}.locks(false), func(h held) error { return drop(h.q, h.run) })
		})
	}
	return drop(d.q(), func(stmt string) error { return d.execDDL(ctx, d.q(), stmt) })
}
