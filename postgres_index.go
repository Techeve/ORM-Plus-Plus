package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Index-Katalog und Tausch im laufenden Betrieb auf PostgreSQL und YugabyteDB.

const swapPause = 100 * time.Millisecond

// YugabyteDB wartet beim Aufbau, bis alle Verbindungen der Datenbank den neuen
// Katalog kennen, ab Werk bis zu 15 Minuten. Zwei gleichzeitige Aufbauten warten
// dabei aufeinander: der Tausch gibt nach einer Minute nach und beginnt neu.
const (
	ybCatalogWait    = "yb_wait_for_backends_catalog_version_timeout"
	ybCatalogWaitErr = "waiting for postgres backends to catch up"
)

var errIndexForm = errors.New("orm: Index steht nicht in der erwarteten Form")

// indexes: eine Abfrage für alle Tabellen des aktuellen Schemas.
func (pgDialect) indexes(q queryer) (map[string]indexState, error) {
	return scanIndexes(q, `
		SELECT c.relname, t.relname, x.indisunique, x.indisvalid AND x.indisready,
			EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = x.indexrelid),
			NOT EXISTS (SELECT 1 FROM pg_inherits h
				JOIN pg_class ci ON ci.oid = h.inhrelid
				JOIN pg_index cx ON cx.indexrelid = h.inhrelid
				JOIN pg_class ct ON ct.oid = cx.indrelid
				WHERE h.inhparent = x.indexrelid AND ci.reltablespace <> ct.reltablespace),
			-- indnullsnotdistinct kennt erst PostgreSQL 15, über JSON auch ältere Server.
			x.indpred IS NOT NULL OR COALESCE((pg_catalog.to_jsonb(x)->>'indnullsnotdistinct'::pg_catalog.text)::boolean, false),
			COALESCE(a.attname, '')
		FROM pg_index x
		JOIN pg_class c ON c.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		CROSS JOIN LATERAL pg_catalog.unnest(x.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
		LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
		WHERE t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid AND k.ord <= x.indnkeyatts
		ORDER BY c.relname, k.ord`)
}

// columnIndexes: auch Ausdrücke zählen. Teile eines Index der partitionierten
// Tabelle fallen mit diesem.
func (pgDialect) columnIndexes(q queryer, table, column string) ([]string, error) {
	return queryStrings(bgCtx(), q, `
		SELECT DISTINCT c.relname FROM pg_depend d
		JOIN pg_class c ON c.oid = d.objid AND c.relkind IN ('i', 'I')
		JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
		WHERE d.classid = 'pg_class'::pg_catalog.regclass::pg_catalog.oid
			AND d.refclassid = 'pg_class'::pg_catalog.regclass::pg_catalog.oid
			AND d.refobjid = pg_catalog.to_regclass(pg_catalog.format('%I', ?::text))::pg_catalog.oid AND a.attname = ?
			AND NOT EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = c.oid)`, []any{table, column})
}

func (pgDialect) blobColumns(q queryer, table string) ([]string, error) {
	return queryStrings(bgCtx(), q, `SELECT attname FROM pg_attribute WHERE attrelid = pg_catalog.to_regclass(pg_catalog.format('%I', ?::text))::pg_catalog.oid
		AND atttypid = 'bytea'::pg_catalog.regtype::pg_catalog.oid AND NOT attisdropped`, []any{table})
}

// swapIndex baut den Ersatz unter einem Zwischennamen und tauscht ihn ein, alles
// auf einer Verbindung.
func (p pgDialect) swapIndex(ctx context.Context, d *DB, s indexSpec) error {
	return d.onConn(ctx, func(q queryer) error {
		if p.n == "yugabyte" {
			// Kennt eine ältere Ausgabe die Einstellung nicht, bleibt es bei ihrer Frist.
			_, _ = q.ExecContext(ctx, "SET "+ybCatalogWait+" = 60000")
			defer func() { _, _ = q.ExecContext(context.WithoutCancel(ctx), "RESET "+ybCatalogWait) }()
		}
		for attempt := 1; ; attempt++ {
			err := p.swapOn(ctx, q, s)
			if err == nil || attempt == ddlConflictAttempts || !swapAgain(err) {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt) * swapPause):
			}
		}
	})
}

// swapAgain: ein Konflikt, eine zu lange Wartezeit, oder der Katalog stand anders
// als gelesen. Der nächste Durchgang liest ihn neu.
func swapAgain(err error) bool {
	msg := err.Error()
	return isTransientConflict(err) || errors.Is(err, errIndexForm) ||
		strings.Contains(msg, ybCatalogWaitErr) ||
		strings.Contains(msg, "already exists") || strings.Contains(msg, "does not exist")
}

// swapOn ist ein Durchgang. Er beginnt beim Stand des Katalogs und setzt damit
// auch einen abgebrochenen Tausch fort; Erfolg ist erst, was der Katalog zeigt.
func (p pgDialect) swapOn(ctx context.Context, q queryer, s indexSpec) error {
	have, err := p.indexes(q)
	if err != nil {
		return err
	}
	s.table = clipName(s.table, pgMaxName)
	s = s.besides(have)
	if have[s.name].fits(s) {
		return p.dropRests(ctx, q, s, "")
	}
	tmp := s
	tmp.name = swapName(s.name)
	ready, keep := have[tmp.name].fits(tmp), ""
	if ready {
		keep = tmp.name
	}
	if err := p.dropRests(ctx, q, s, keep); err != nil {
		return err
	}
	if !ready {
		if err := p.buildIndex(ctx, q, s); err != nil {
			_ = p.dropRests(ctx, q, s, "") // nach Möglichkeit; sonst räumt der nächste Lauf
			return err
		}
	}
	if err := p.takeName(ctx, q, tmp.name, s); err != nil {
		return err
	}
	return p.expectIndex(q, s)
}

func (p pgDialect) expectIndex(q queryer, s indexSpec) error {
	have, err := p.indexes(q)
	if err == nil && !have[s.name].fits(s) {
		err = fmt.Errorf("%w: %s (%+v)", errIndexForm, s.name, have[s.name])
	}
	return err
}

// dropRests räumt weg, was ein abgebrochener Tausch liegen ließ: den
// Zwischenindex samt seinen Teilen und Teile, die an keinem Index hängen. Nur auf
// der Tabelle von s und ihren Partitionen: fremde Indizes bleiben stehen.
func (p pgDialect) dropRests(ctx context.Context, q queryer, s indexSpec, keep string) error {
	have, err := p.indexes(q)
	if err != nil {
		return err
	}
	var rests []string
	for n, st := range have {
		if n != keep && !st.attached && strings.HasSuffix(n, "_"+indexHash(s.name)) {
			rests = append(rests, n)
		}
	}
	if len(rests) == 0 {
		return nil
	}
	parts, err := partitionNames(q, s.table)
	if err != nil {
		return err
	}
	slices.Sort(rests)
	for _, n := range rests {
		if table := have[n].table; !sameName(table, s.table) && !slices.Contains(parts, table) {
			continue
		}
		if err := lockedDDL(ctx, q, "DROP INDEX IF EXISTS "+quoteIdent(n)); err != nil {
			return err
		}
	}
	return nil
}

func partitionNames(q queryer, table string) ([]string, error) {
	return queryStrings(bgCtx(), q, `
		SELECT c.relname FROM pg_inherits h
		JOIN pg_class c ON c.oid = h.inhrelid
		JOIN pg_class t ON t.oid = h.inhparent
		WHERE t.relname = ? AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid`,
		[]any{table})
}

// lockedDDL wartet auf seine Sperre nur kurz: eine wartende Sperre hielte auch
// alle folgenden Anweisungen der Anwendung auf.
func lockedDDL(ctx context.Context, q queryer, stmt string) error {
	return execOn(ctx, q, "SET LOCAL lock_timeout = '3s'; "+stmt)
}

// execOn: meldet YugabyteDB ein CREATE als "existiert bereits" (es wiederholt
// selbst), entscheidet der Katalog, der danach gelesen wird.
func execOn(ctx context.Context, q queryer, stmt string) error {
	_, err := q.ExecContext(ctx, stmt)
	if err != nil && alreadyApplied(stmt, err) {
		return nil
	}
	return err
}

// buildIndex legt den Zwischenindex von s an und prüft ihn im Katalog.
func (p pgDialect) buildIndex(ctx context.Context, q queryer, s indexSpec) error {
	tmp := s
	tmp.name = swapName(s.name)
	kind, err := p.tableKind(q, s.table)
	if err != nil {
		return err
	}
	if kind == 'p' {
		err = p.buildPartitioned(ctx, q, s)
	} else {
		// CONCURRENTLY muss allein in seinem Aufruf stehen.
		err = execOn(ctx, q, tmp.sqlOn(p, "CONCURRENTLY ", quoteIdent(tmp.table)))
	}
	if err != nil {
		return err
	}
	return p.expectIndex(q, tmp)
}

// buildPartitioned: auf einer partitionierten Tabelle geht CONCURRENTLY nur je
// Partition. Die Hülle wird gültig, sobald jede ihren Teil hat.
func (p pgDialect) buildPartitioned(ctx context.Context, q queryer, s indexSpec) error {
	tmp := s
	tmp.name = swapName(s.name)
	if err := lockedDDL(ctx, q, tmp.sqlOn(p, "", "ONLY "+quoteIdent(tmp.table))); err != nil {
		return err
	}
	parts, err := partitionsWithout(q, tmp.table, tmp.name)
	if err != nil {
		return err
	}
	have, err := p.indexes(q)
	if err != nil {
		return err
	}
	for _, part := range parts {
		child := tmp
		child.name = partIndexName(part.table, s, have)
		stmt := child.sqlOn(p, "CONCURRENTLY ", quoteIdent(part.table))
		if part.tablespace != "" {
			stmt += " TABLESPACE " + quoteIdent(part.tablespace)
		}
		if err := execOn(ctx, q, stmt); err != nil {
			return err
		}
		if err := lockedDDL(ctx, q, "ALTER INDEX "+quoteIdent(tmp.name)+" ATTACH PARTITION "+quoteIdent(child.name)); err != nil {
			return err
		}
	}
	return nil
}

type tablePartition struct{ table, tablespace string }

// partitionsWithout nennt die Partitionen, die noch keinen Teil von parent tragen
// (eine inzwischen angelegte bekommt ihn von selbst).
func partitionsWithout(q queryer, table, parent string) ([]tablePartition, error) {
	return readCatalog(bgCtx(), q, func(rows *sql.Rows) (p tablePartition, err error) {
		err = rows.Scan(&p.table, &p.tablespace)
		return p, err
	}, `
		SELECT c.relname, COALESCE(ts.spcname, '')
		FROM pg_inherits h
		JOIN pg_class c ON c.oid = h.inhrelid
		JOIN pg_class t ON t.oid = h.inhparent
		LEFT JOIN pg_tablespace ts ON ts.oid = c.reltablespace
		WHERE t.relname = ? AND t.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
			AND NOT EXISTS (SELECT 1 FROM pg_inherits ih
				JOIN pg_class i ON i.oid = ih.inhparent
				JOIN pg_index x ON x.indexrelid = ih.inhrelid
				WHERE i.relname = ? AND i.relnamespace = t.relnamespace AND x.indrelid = c.oid)
		ORDER BY c.relname`, table, parent)
}

// takeName ersetzt den alten Index durch den fertigen neuen. Zwischen beiden
// Schritten fehlt der Name, nicht der Index: die Eindeutigkeit hält tmp.
func (p pgDialect) takeName(ctx context.Context, q queryer, tmp string, s indexSpec) error {
	kind, err := p.tableKind(q, s.table)
	if err != nil {
		return err
	}
	if p.n == "postgres" && kind != 'p' {
		err = execOn(ctx, q, "DROP INDEX CONCURRENTLY IF EXISTS "+quoteIdent(s.name))
	} else {
		err = lockedDDL(ctx, q, "DROP INDEX IF EXISTS "+quoteIdent(s.name))
	}
	if err != nil {
		return err
	}
	return lockedDDL(ctx, q, "ALTER INDEX "+quoteIdent(tmp)+" RENAME TO "+quoteIdent(s.name))
}
