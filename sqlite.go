package orm

import (
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"modernc.org/sqlite" // CGO-freier SQLite-Treiber
)

func init() {
	sqlite.MustRegisterDeterministicScalarFunction("ormpp_lower", 1,
		func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
			if s, ok := args[0].(string); ok {
				return strings.ToLower(s), nil
			}
			return args[0], nil
		})
}

type sqliteDriver struct {
	path   string
	memory bool
}

// SQLite öffnet eine eingebettete SQLite-Datenbank (Datei oder ":memory:").
// WAL-Modus, aktivierte Foreign Keys und busy_timeout sind fest eingestellt.
func SQLite(path string) Driver {
	if path == ":memory:" {
		return sqliteDriver{path: "ormpp-" + NewID().String(), memory: true}
	}
	return sqliteDriver{path: path}
}

// dsn baut die Verbindungsangabe. Im Speicher teilen sich Schreib- und
// Lese-Pool über den Shared Cache dieselbe Datenbank, sonst sähe jede
// Verbindung ihre eigene, leere. read_uncommitted, weil Tabellensperren dort
// am busy_timeout vorbei sofort scheitern.
func (d sqliteDriver) dsn(params string) string {
	if d.memory {
		params += "&mode=memory&cache=shared&_pragma=read_uncommitted(1)"
	}
	return "file:" + url.PathEscape(d.path) + "?" + params
}

// createPrivate legt eine neue Datei nur für den Eigentümer lesbar an, SQLite
// übernimmt die Rechte für -wal und -shm. Vorhandene bleiben, wie sie sind.
func (d sqliteDriver) createPrivate() {
	if d.memory {
		return
	}
	// Scheitert das Anlegen, meldet es das Öffnen danach.
	if f, err := os.OpenFile(d.path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600); err == nil {
		_ = f.Close()
	}
}

func (d sqliteDriver) connect() (*sql.DB, dialect, error) {
	d.createPrivate()
	// secure_delete überschreibt Gelöschtes, statt es in freien Seiten zu lassen.
	sdb, err := sql.Open("sqlite", d.dsn("_txlock=immediate&_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)"+
		"&_pragma=busy_timeout(5000)&_pragma=secure_delete(1)"))
	if err != nil {
		return nil, nil, fmt.Errorf("orm: SQLite öffnen: %w", err)
	}
	// Eine Verbindung: SQLite hat genau einen Schreiber. Lesende Pfade
	// laufen über den getrennten Lese-Pool (connectRead).
	sdb.SetMaxOpenConns(1)
	return sdb, sqliteDialect{}, nil
}

// connectRead öffnet den Lese-Pool: WAL erlaubt beliebig viele Leser
// parallel zum Schreiber; query_only macht die Verbindungen hart lesend.
func (d sqliteDriver) connectRead() (*sql.DB, error) {
	rdb, err := sql.Open("sqlite", d.dsn("_pragma=query_only(1)&_pragma=busy_timeout(5000)"))
	if err != nil {
		return nil, fmt.Errorf("orm: SQLite-Lese-Pool öffnen: %w", err)
	}
	rdb.SetMaxOpenConns(4)
	return rdb, nil
}

type sqliteDialect struct{}

func (sqliteDialect) name() string { return "sqlite" }

// scrub schreibt die Datei neu, damit kein früherer Stand in freien Seiten oder
// im WAL stehen bleibt.
func (sqliteDialect) scrub(ctx ctxType, d *DB) error {
	if _, err := d.sql.ExecContext(ctx, "VACUUM"); err != nil {
		return err
	}
	var busy, pages, moved int
	if err := d.sql.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &pages, &moved); err != nil {
		return err
	}
	if busy != 0 {
		return errors.New("orm: WAL nicht geleert, ein Leser ist noch offen")
	}
	return nil
}

func (sqliteDialect) maxConns() int { return 1 }

func (sqliteDialect) rebind(query string) string { return query }

func (sqliteDialect) columnType(k colKind) string {
	switch k {
	case kInt, kBool:
		return "INTEGER"
	case kFloat:
		return "REAL"
	case kBlob:
		return "BLOB"
	default: // kText, kJSON
		return "TEXT"
	}
}

// blobColumnSQL: SQLite typisiert dynamisch — BLOB-Werte lassen sich ohne
// DDL in jede Spalte schreiben, die Typaffinität ist nur ein Hinweis.
func (sqliteDialect) blobColumnSQL(queryer, string, string) ([]string, error) { return nil, nil }

func (sqliteDialect) zeroLiteral(k colKind) string {
	switch k {
	case kInt, kBool, kFloat:
		return "0"
	case kBlob:
		return "x''"
	case kJSON:
		return "'null'" // gültiges JSON — '' wäre beim Lesen ein Parse-Fehler
	default:
		return "''"
	}
}

func (sqliteDialect) autoPK() string { return "INTEGER PRIMARY KEY" }

func (sqliteDialect) keepsAnyText() bool { return true }

func (sqliteDialect) maxIndexEntry() int { return 0 }

func (sqliteDialect) limitAll() string { return "-1" }

func (sqliteDialect) unnest([]colKind) string { return "" }

// sqliteInParams: Darüber geht die Liste als ein JSON-Parameter hinein, SQLite
// nimmt höchstens 32766 Parameter je Anweisung.
const sqliteInParams = 1000

func (sqliteDialect) inList(col string, kind colKind, vals []any) (string, []any) {
	if len(vals) > sqliteInParams {
		item, list := "value", vals
		if kind == kBlob {
			item, list = "unhex(value)", hexAll(vals)
		}
		if text, err := json.Marshal(list); err == nil {
			return fmt.Sprintf("%q IN (SELECT %s FROM json_each(?))", col, item), []any{string(text)}
		}
	}
	return fmt.Sprintf("%q IN (%s)", col, strings.TrimSuffix(strings.Repeat("?, ", len(vals)), ", ")), vals
}

func hexAll(vals []any) []any {
	out := make([]any, len(vals))
	for i, v := range vals {
		b, _ := v.([]byte)
		out[i] = hex.EncodeToString(b)
	}
	return out
}

// forUpdate: SQLite emuliert über die serialisierte Schreib-Connection
// (txlock=immediate) — verhaltensgleich, kein Suffix nötig.
func (sqliteDialect) forUpdate() string { return "" }

// forKeyShare: wie forUpdate trägt die Schreib-Transaktion die Sperre.
func (sqliteDialect) forKeyShare() string { return "" }

// SQLite kollabiert alle Regionen physisch: keine Partitionierung,
// die Geo-Spalte trägt weiter das deklarierte Daten-Geo.
func (sqliteDialect) partitionClause() string { return "" }

// NOCASE faltet wie lower() mit der Sortierfolge "C" auf den Servern nur ASCII.
func (sqliteDialect) prefixKey(col string) string { return fmt.Sprintf(`%q COLLATE NOCASE`, col) }

// LIKE faltet in SQLite nur ASCII, "Ä" und "ä" blieben verschieden.
func (sqliteDialect) like(col string) string {
	return fmt.Sprintf(`ormpp_lower(%q) LIKE ormpp_lower(?) ESCAPE '\'`, col)
}

func (sqliteDialect) nullsLargest(desc bool) string {
	if desc {
		return " NULLS FIRST"
	}
	return " NULLS LAST"
}

func (sqliteDialect) readSnapshotSQL() string { return "" }

func (sqliteDialect) partitionSQL(string, []regionPlacement) []string { return nil }

func (sqliteDialect) adoptRegionSQL(string, regionPlacement) regionAdoption {
	return regionAdoption{}
}

// Ohne Partitionen gibt es nichts zu platzieren — die Deklaration bleibt
// gültig, nur ohne physische Wirkung (Verhaltensgleichheit).
func (sqliteDialect) placementExists(queryer, string) (bool, error) { return true, nil }

func (sqliteDialect) geoPartitions(queryer, string) (map[string]string, error) { return nil, nil }

func (d sqliteDialect) tableKind(q queryer, table string) (byte, error) {
	cols, err := d.tableColumns(q, table)
	if err != nil || len(cols) == 0 {
		return 0, err
	}
	return 'r', nil
}

func (sqliteDialect) incomingFKs(queryer, string) ([][2]string, error) { return nil, nil }

func (sqliteDialect) foreignKeys(ctx ctxType, q queryer) ([]foreignKeyInfo, error) {
	return queryForeignKeys(ctx, q, `
		SELECT m.name, f."from", f."table", f.on_delete
		FROM sqlite_master m JOIN pragma_foreign_key_list(m.name) f
		WHERE m.type = 'table'`)
}

func (sqliteDialect) tableIndexes(queryer, string) ([]string, error) { return nil, nil }

// indexes: nur selbst angelegte (mit SQL-Text); Schlüssel-Indizes der Tabelle fehlen.
// Ein Präfix-Schlüssel (NOCASE) zählt wie auf den Servern als Ausdruck.
func (sqliteDialect) indexes(q queryer) (map[string]indexState, error) {
	return scanIndexes(q, `
		SELECT m.name, m.tbl_name, l."unique", 1, 0, 1, l.partial,
			CASE WHEN x.coll = 'NOCASE' THEN '' ELSE COALESCE(x.name, '') END
		FROM sqlite_master m
		JOIN pragma_index_list(m.tbl_name) l ON l.name = m.name
		JOIN pragma_index_xinfo(m.name) x
		WHERE m.type = 'index' AND m.sql IS NOT NULL AND x."key" = 1
		ORDER BY m.name, x.seqno`)
}

// columnIndexes: SQLite entfernt keine Spalte, auf der noch ein Index liegt.
func (sqliteDialect) columnIndexes(q queryer, table, column string) ([]string, error) {
	return queryStrings(bgCtx(), q, `
		SELECT DISTINCT m.name FROM sqlite_master m JOIN pragma_index_xinfo(m.name) x
		WHERE m.type = 'index' AND m.sql IS NOT NULL AND m.tbl_name = ? AND x."key" = 1 AND x.name = ?`,
		[]any{table, column})
}

func (sqliteDialect) blobColumns(q queryer, table string) ([]string, error) {
	return queryStrings(bgCtx(), q, `SELECT name FROM pragma_table_info(?) WHERE type = 'BLOB'`, []any{table})
}

// swapIndex: die Transaktion hält die Eindeutigkeit, ein Zwischenname ist nicht nötig.
func (p sqliteDialect) swapIndex(ctx ctxType, d *DB, s indexSpec) error {
	tx, err := d.sql.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, stmt := range []string{fmt.Sprintf(`DROP INDEX IF EXISTS %q`, s.name), s.createSQL(p)} {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// SQLite schreibt mit genau einer Verbindung (MaxOpenConns=1) — die Vergabe
// ist bereits serialisiert.
func (sqliteDialect) lockGeoSeq(ctxType, queryer, string, string) error { return nil }

func (sqliteDialect) serializesAppends() bool { return true }

func (sqliteDialect) yugabyte() bool { return false }

// SQLite-DDL ist transaktional: Ein veralteter Trigger wird ohne Lücke ersetzt.
func (sqliteDialect) installDualWriteTriggers(ctx ctxType, d *DB, table, pk string, tenanted bool) error {
	return d.Tx(ctx, func(tx Tx) error {
		for _, t := range sqliteDualWriteTriggers(table, pk, tenanted) {
			if err := replaceSQLiteTrigger(ctx, tx.q(), t); err != nil {
				return err
			}
		}
		return nil
	})
}

type sqliteTrigger struct{ name, create string }

func sqliteDualWriteTriggers(table, pk string, tenanted bool) []sqliteTrigger {
	now := `strftime('%Y-%m-%dT%H:%M:%fZ','now')`
	// Tenant und Region stammen aus der Zeile vor der Änderung.
	trigger := func(suffix, event, pkRow, row, op string) sqliteTrigger {
		name := "ormpp_dw_" + table + "_" + suffix
		return sqliteTrigger{name: name, create: fmt.Sprintf(`CREATE TRIGGER %q AFTER %s ON %q BEGIN
			INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
			VALUES ('%s', %s.%q, '%s', %s, %s.geo, %s);
		END`, name, event, table, table, pkRow, pk, op, triggerTenant(row, tenanted), row, now)}
	}
	return []sqliteTrigger{
		trigger("ins", "INSERT", "NEW", "NEW", "insert"),
		trigger("upd", "UPDATE", "NEW", "OLD", "update"),
		trigger("del", "DELETE", "OLD", "OLD", "delete"),
	}
}

// triggerTenant ist der Ausdruck für den Tenant der Zeile row (NEW oder OLD).
func triggerTenant(row string, tenanted bool) string {
	if !tenanted {
		return "''"
	}
	return row + ".tenant_id"
}

// replaceSQLiteTrigger vergleicht mit dem Text, den SQLite zum Trigger speichert.
func replaceSQLiteTrigger(ctx ctxType, q queryer, t sqliteTrigger) error {
	var have string
	err := q.QueryRowContext(ctx,
		`SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?`, t.name).Scan(&have)
	switch {
	case err == nil && have == t.create:
		return nil
	case err == nil:
		if _, err := q.ExecContext(ctx, fmt.Sprintf(`DROP TRIGGER %q`, t.name)); err != nil {
			return err
		}
	case err != sql.ErrNoRows:
		return err
	}
	_, err = q.ExecContext(ctx, t.create)
	return err
}

func (sqliteDialect) tableColumns(q queryer, table string) ([]string, error) {
	rows, err := q.QueryContext(bgCtx(), fmt.Sprintf("PRAGMA table_info(%q)", table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var (
			cid     int
			name    string
			ctype   string
			notnull int
			dflt    any
			pk      int
		)
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols = append(cols, name)
	}
	return cols, rows.Err()
}
