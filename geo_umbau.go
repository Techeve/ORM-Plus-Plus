package orm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// Ein Umbau baut die Tabelle unter vorläufigem Namen und tauscht erst am Schluss:
// Unter ihrem echten Namen steht immer der vollständige Stand. Bricht etwas ab,
// bleibt der alte in Betrieb.

const (
	asideNew = "_ormppneu" // im Bau, wird nie weitergeführt
	asideOld = "_ormppweg" // nach dem Tausch abgelöst
)

// ddlRun führt eine Schema-Anweisung des Umbaus aus: in der Umbau-Transaktion
// oder, ohne eine, mit den Wiederholungen von execDDL.
type ddlRun func(stmt string) error

// transactionalDDL: PostgreSQL baut in einer Transaktion um. YugabyteDB kann das
// nicht und sperrt stattdessen die Schreibzugriffe (withWritesHeld).
func (d *DB) transactionalDDL() bool { return d.dial.name() == "postgres" }

// rebuild überführt die Tabelle in ihren Zielaufbau.
func (d *DB) rebuild(ctx context.Context, q queryer, spec geoTableSpec) error {
	set, err := d.rebuildLocks(q, spec)
	if err != nil {
		return err
	}
	err = d.withWritesHeld(ctx, q, set, func(h held) error {
		if due, err := d.layoutDiffers(h.q, spec); err != nil || !due {
			return err
		}
		if err := d.buildAside(h.ctx, h.q, spec, h.run); err != nil {
			return err
		}
		// Wer die Sperre verloren hat, tauscht nicht: Es kann geschrieben worden sein.
		if err := h.confirm(); err != nil {
			return err
		}
		return d.swapAside(h.ctx, h.q, spec, h.run)
	})
	if err != nil {
		return err
	}
	return d.execDDL(ctx, q, fmt.Sprintf(`DROP TABLE IF EXISTS %q`, asideName(spec.table, asideOld)))
}

func (d *DB) rebuildLocks(q queryer, spec geoTableSpec) (lockSet, error) {
	set := lockSet{table: spec.table}
	if spec.tenantFK() {
		set.refs = append(set.refs, "ormpp_tenants")
	}
	for _, f := range spec.refs(d) {
		if !slices.Contains(set.refs, f.ref.table) && f.ref.table != spec.table {
			set.refs = append(set.refs, f.ref.table)
		}
	}
	fks, err := d.dial.incomingFKs(q, spec.table)
	for _, fk := range fks {
		if !slices.Contains(set.children, fk[0]) {
			set.children = append(set.children, fk[0])
		}
	}
	return set, err
}

// buildAside legt den Zielaufbau unter vorläufigem Namen an und füllt ihn.
func (d *DB) buildAside(ctx context.Context, q queryer, spec geoTableSpec, run ddlRun) error {
	tmp := asideName(spec.table, asideNew)
	if err := run(fmt.Sprintf(`DROP TABLE IF EXISTS %q CASCADE`, tmp)); err != nil {
		return err
	}
	for _, stmt := range d.asideSQL(spec) {
		if err := run(stmt); err != nil {
			return err
		}
	}
	if !d.transactionalDDL() { // der Index entsteht erst nach und nach
		if err := d.ensureIndexes(ctx, q, tmp, asideIndexes(spec)); err != nil {
			return err
		}
	}
	if err := d.carryRules(q, spec.table, tmp, run); err != nil {
		return err
	}
	if err := d.copyRows(ctx, q, spec.table, tmp, spec.key[0]); err != nil {
		return duplicateRows(err, spec.table)
	}
	if err := sameRowCount(ctx, q, spec.table, tmp); err != nil {
		return err
	}
	if err := d.addAsideFKs(ctx, q, spec, run); err != nil {
		return err
	}
	return d.carryDualWrite(ctx, q, spec.table, spec.table, tmp, run)
}

// asideSQL ist das Schema des Ziels unter vorläufigem Namen, ohne Fremdschlüssel:
// Sie sperrten ihre Zieltabellen für die ganze Dauer der Kopie.
func (d *DB) asideSQL(spec geoTableSpec) []string {
	tmp := asideName(spec.table, asideNew)
	var out []string
	for _, stmt := range spec.create(func(string) bool { return false }) {
		if isCreateIndex(stmt) {
			continue
		}
		// Nur an diesen Stellen: Eine Spalte kann heißen wie die Tabelle.
		for _, clause := range []string{"CREATE TABLE ", "PARTITION OF "} {
			stmt = strings.Replace(stmt, clause+strconv.Quote(spec.table), clause+strconv.Quote(tmp), 1)
		}
		out = append(out, strings.ReplaceAll(stmt, tenantReference, ""))
	}
	// Die Indizes vor die Partitionen: Jede übernimmt sie beim Anlegen, in ihrer Region.
	return slices.Insert(out, 1, createIndexSQL(d.dial, asideIndexes(spec))...)
}

func isCreateIndex(stmt string) bool {
	return strings.HasPrefix(stmt, "CREATE INDEX") || strings.HasPrefix(stmt, "CREATE UNIQUE INDEX")
}

func asideIndexes(spec geoTableSpec) []indexSpec {
	out := slices.Clone(spec.indexes)
	for i := range out {
		out[i].name, out[i].table = asideName(out[i].name, asideNew), asideName(spec.table, asideNew)
	}
	return out
}

// duplicateRows nennt bei verletzter Eindeutigkeit, was zu bereinigen ist. Aus
// dem Detail der Datenbank nur die Spalten: Die Werte gehören nicht ins Log.
func duplicateRows(err error, table string) error {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		return err
	}
	columns, _, found := strings.Cut(strings.TrimPrefix(pgErr.Detail, "Key "), "=")
	if !found {
		columns = pgErr.ConstraintName
	}
	return fmt.Errorf("orm: Zeilen aus %s verletzen die Eindeutigkeit %s — Dubletten bereinigen "+
		"(je Wert eine Zeile behalten) und Migrate erneut starten: %w",
		table, columns, constraintErr(err, ErrInvalidReference))
}

func sameRowCount(ctx context.Context, q queryer, from, to string) error {
	var was, is int64
	err := q.QueryRowContext(ctx, fmt.Sprintf(`SELECT (SELECT COUNT(*) FROM %q), (SELECT COUNT(*) FROM %q)`,
		from, to)).Scan(&was, &is)
	if err == nil && was != is {
		err = fmt.Errorf("orm: %s hat %d Zeilen, die neu gebaute Tabelle %d — nicht getauscht", from, was, is)
	}
	return err
}

// addAsideFKs legt die Fremdschlüssel unter den Namen an, die sie behalten.
func (d *DB) addAsideFKs(ctx context.Context, q queryer, spec geoTableSpec, run ddlRun) error {
	keep, err := d.keptForeignKeys(ctx, q, spec.table)
	if err != nil {
		return err
	}
	add := func(column, clause string) error {
		return run(fmt.Sprintf(`ALTER TABLE %q ADD CONSTRAINT %q %s`, asideName(spec.table, asideNew),
			constraintName(spec.table+"_"+column+"_fkey"), clause))
	}
	if spec.tenantFK() {
		if err := add("tenant_id", `FOREIGN KEY ("tenant_id")`+tenantReference); err != nil {
			return err
		}
	}
	for _, f := range spec.refs(d) {
		if keep != nil && !keep(f.column) {
			continue
		}
		if err := add(f.column, foreignKeyClause(f)); err != nil {
			return err
		}
	}
	return nil
}

// swapAside stellt die gebaute Tabelle unter den echten Namen. Eingehende
// Fremdschlüssel fallen vorher: Auf ein partitioniertes Ziel sind sie nicht
// darstellbar, die Engine prüft weiter. Ohne Transaktion fehlt die Tabelle
// zwischen den beiden Umbenennungen, deshalb steht dort nichts anderes.
func (d *DB) swapAside(ctx context.Context, q queryer, spec geoTableSpec, run ddlRun) error {
	fks, err := d.dial.incomingFKs(q, spec.table)
	if err != nil {
		return err
	}
	for _, fk := range fks {
		if err := run(`ALTER TABLE ` + quoteIdent(fk[0]) + ` DROP CONSTRAINT IF EXISTS ` + quoteIdent(fk[1])); err != nil {
			return err
		}
	}
	if err := d.freeIndexNames(q, spec, spec.table, run); err != nil {
		return err
	}
	if err := run(fmt.Sprintf(`ALTER TABLE %q RENAME TO %q`, spec.table, asideName(spec.table, asideOld))); err != nil {
		return err
	}
	return d.finishSwap(ctx, q, spec, run)
}

// finishSwap ist der Rest des Tauschs, nachdem die alte Tabelle beiseite steht.
// Geschehene Schritte sind ohne Wirkung: Ein Abbruch wird so zu Ende geführt.
func (d *DB) finishSwap(ctx context.Context, q queryer, spec geoTableSpec, run ddlRun) error {
	kind, err := d.dial.tableKind(q, asideName(spec.table, asideNew))
	if err != nil {
		return err
	}
	if kind != 0 {
		if err := run(fmt.Sprintf(`ALTER TABLE %q RENAME TO %q`, asideName(spec.table, asideNew), spec.table)); err != nil {
			return err
		}
	}
	if err := d.freeIndexNames(q, spec, asideName(spec.table, asideOld), run); err != nil {
		return err
	}
	for _, names := range finalIndexNames(spec) {
		if err := run(fmt.Sprintf(`ALTER INDEX IF EXISTS %q RENAME TO %q`, names[0], names[1])); err != nil {
			return err
		}
	}
	return nil
}

// freeIndexNames benennt die Indizes der abgelösten Tabelle um: Indexnamen gelten
// im ganzen Schema. YugabyteDB listet die einer partitionierten Tabelle nicht
// auf, deshalb zählen auch die deklarierten.
func (d *DB) freeIndexNames(q queryer, spec geoTableSpec, old string, run ddlRun) error {
	names, err := d.dial.tableIndexes(q, old)
	if err != nil {
		return err
	}
	have, err := d.dial.indexes(q)
	if err != nil {
		return err
	}
	for _, final := range finalIndexNames(spec) {
		if owner := have[final[1]].table; owner != "" && sameName(owner, old) {
			names = append(names, final[1])
		}
	}
	slices.Sort(names)
	for _, n := range slices.Compact(names) {
		if strings.HasSuffix(n, asideOld) {
			continue
		}
		if err := run(`ALTER INDEX IF EXISTS ` + quoteIdent(n) + ` RENAME TO ` + quoteIdent(asideName(n, asideOld))); err != nil {
			return err
		}
	}
	return nil
}

// pkeyName ist der Name, den PostgreSQL dem Primärschlüssel einer Tabelle gibt.
func pkeyName(table string) string { return clipName(table, pgMaxName-len("_pkey")) + "_pkey" }

// finalIndexNames sind die Paare (Name im Bau, endgültiger Name) der neuen Tabelle.
func finalIndexNames(spec geoTableSpec) [][2]string {
	out := [][2]string{{pkeyName(asideName(spec.table, asideNew)), pkeyName(spec.table)}}
	for _, s := range spec.indexes {
		out = append(out, [2]string{asideName(s.name, asideNew), s.name})
	}
	return out
}

// copyRows kopiert alle Zeilen in die neue, leere Tabelle über die Spalten, die
// beide kennen.
func (d *DB) copyRows(ctx context.Context, q queryer, from, to, keyCol string) error {
	cols, err := d.sharedColumns(q, from, to)
	if err != nil {
		return err
	}
	return d.copyInBatches(ctx, q, from, keyCol, func(lo, hi string) (string, []any) {
		return fmt.Sprintf(`INSERT INTO %q (%s) SELECT %s FROM %q WHERE %q > ? AND %q <= ?`,
			to, quoteAll(cols...), quoteAll(cols...), from, keyCol, keyCol), []any{lo, hi}
	})
}

// sharedColumns: die alte Tabelle kann zusätzliche deprecated-Spalten tragen.
func (d *DB) sharedColumns(q queryer, from, to string) ([]string, error) {
	fromCols, err := d.dial.tableColumns(q, from)
	if err != nil {
		return nil, err
	}
	toCols, err := d.dial.tableColumns(q, to)
	return slices.DeleteFunc(fromCols, func(c string) bool { return !slices.Contains(toCols, c) }), err
}
