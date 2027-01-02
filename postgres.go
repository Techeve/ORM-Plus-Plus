package orm

import (
	"context"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// Vorgaben des Verbindungspools. Zu wenige offene Verbindungen machen aus
// einer langsamen Region einen toten Knoten: ein Dutzend hängender Abfragen
// belegt sie alle. Die Lebensdauer lässt Verbindungen nach Failover und
// Neustart des Servers nicht ewig am alten Knoten kleben.
const (
	poolMaxOpen      = 30
	poolConnLifetime = 10 * time.Minute
	poolIdleTime     = 5 * time.Minute
	poolCloseWait    = 5 * time.Second
)

type pgDriver struct {
	dsn string
	yb  bool
}

// Postgres verbindet mit PostgreSQL (pgx-Pool).
func Postgres(dsn string) Driver { return pgDriver{dsn: dsn} }

// Yugabyte verbindet mit YugabyteDB (YSQL, PG-Wire-Protokoll). Die DSN
// sollte die regional nahen Endpunkte enthalten; Verbindungen verteilen sich
// reihum auf alle.
func Yugabyte(dsn string) Driver { return pgDriver{dsn: dsn, yb: true} }

func (p pgDriver) connect() (*sql.DB, dialect, error) {
	which := "PostgreSQL"
	if p.yb {
		which = "YugabyteDB"
	}
	sdb, err := p.open()
	if err != nil {
		return nil, nil, fmt.Errorf("orm: %s öffnen: %w", which, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := sdb.PingContext(ctx); err != nil {
		_ = sdb.Close()
		return nil, nil, fmt.Errorf("orm: %s erreichen: %w", which, err)
	}
	cfg, err := p.poolConfig()
	if err != nil {
		return nil, nil, err
	}
	if p.plaintextByDefault(cfg.ConnConfig) {
		slog.Warn("orm: die DSN sagt nichts über TLS, die Verbindung zur Datenbank kann unverschlüsselt " +
			"zustande kommen; empfohlen ist sslmode=verify-full")
	}
	advisory, err := advisoryLocksAvailable(ctx, sdb)
	if err != nil {
		_ = sdb.Close()
		return nil, nil, fmt.Errorf("orm: %s auf Advisory-Sperren prüfen: %w", which, err)
	}
	d := pgDialect{advisory: advisory, conns: int(cfg.MaxConns)}
	if p.yb {
		d.n = "yugabyte"
	} else {
		d.n = "postgres"
	}
	return sdb, d, nil
}

// plaintextByDefault: Niemand hat TLS vorgegeben, und zu einem anderen Rechner
// käme die Verbindung notfalls auch ohne zustande.
func (p pgDriver) plaintextByDefault(cfg *pgx.ConnConfig) bool {
	if p.dsnSets("sslmode") || os.Getenv("PGSSLMODE") != "" {
		return false
	}
	unprotected := func(host string, secure *tls.Config) bool { return secure == nil && !ownMachine(host) }
	return unprotected(cfg.Host, cfg.TLSConfig) || slices.ContainsFunc(cfg.Fallbacks, func(f *pgconn.FallbackConfig) bool {
		return unprotected(f.Host, f.TLSConfig)
	})
}

// ownMachine: eigener Rechner oder Unix-Socket.
func ownMachine(host string) bool {
	if host == "" || host == "localhost" || strings.HasPrefix(host, "/") || strings.HasPrefix(host, "@") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (p pgDriver) dsnSets(param string) bool {
	return regexp.MustCompile(`\b` + param + `\s*=`).MatchString(p.dsn)
}

// poolConfig ergänzt die DSN um die Vorgaben, soweit sie nichts anderes sagt.
func (p pgDriver) poolConfig() (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(p.dsn)
	if err != nil {
		return nil, err
	}
	if !p.dsnSets("pool_max_conns") {
		cfg.MaxConns = poolMaxOpen
	}
	if !p.dsnSets("pool_max_conn_lifetime") {
		cfg.MaxConnLifetime = poolConnLifetime
	}
	if !p.dsnSets("pool_max_conn_lifetime_jitter") {
		cfg.MaxConnLifetimeJitter = cfg.MaxConnLifetime / 5 // nicht alle zugleich ersetzen
	}
	if !p.dsnSets("pool_max_conn_idle_time") {
		cfg.MaxConnIdleTime = poolIdleTime
	}
	if cfg.ConnConfig.ConnectTimeout == 0 && !p.dsnSets("connect_timeout") {
		cfg.ConnConfig.ConnectTimeout = connectTimeout
	}
	cfg.ConnConfig.DialFunc = newDialer(cfg.ConnConfig.ConnectTimeout).DialContext
	if p.yb {
		cfg.BeforeConnect = spreadServers()
	}
	return cfg, nil
}

// open nimmt den Pool von pgx unter database/sql: Er bedient Wartende der Reihe
// nach, database/sql zieht sie zufällig, und unter Last warteten einzelne
// Aufrufe ein Vielfaches des Mittels.
func (p pgDriver) open() (*sql.DB, error) {
	cfg, err := p.poolConfig()
	if err != nil {
		return nil, err
	}
	return openPool(cfg)
}

// registryConns: Ladung und Nachschlagen des Tenant-Registers, mehr läuft nie zugleich.
const registryConns = 2

func (p pgDriver) connectRegistry() (*sql.DB, error) {
	cfg, err := p.poolConfig()
	if err != nil {
		return nil, err
	}
	cfg.MaxConns, cfg.MinConns, cfg.MinIdleConns = registryConns, 0, 0
	return openPool(cfg)
}

func openPool(cfg *pgxpool.Config) (*sql.DB, error) {
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		return nil, err
	}
	sdb := sql.OpenDB(poolConnector{Connector: stdlib.GetPoolConnector(pool), pool: pool})
	sdb.SetMaxIdleConns(0) // im Leerlauf hält sie der Pool
	return sdb, nil
}

// poolConnector schließt mit der sql.DB auch den Pool darunter.
type poolConnector struct {
	driver.Connector
	pool *pgxpool.Pool
}

// Close wartet nur kurz auf belegte Verbindungen: Eine hängende Region soll das
// Beenden nicht aufhalten.
func (c poolConnector) Close() error {
	closed := make(chan struct{})
	go func() {
		c.pool.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(poolCloseWait):
	}
	return nil
}

// spreadServers verteilt neue Verbindungen reihum auf die Server der DSN. pgx
// nimmt sonst immer den ersten erreichbaren, und ein Knoten bediente allein
// den ganzen Cluster. Die übrigen Server folgen gemischt als Ersatz, damit die
// Last eines ausgefallenen nicht geschlossen auf seinen Nachbarn fällt.
func spreadServers() func(context.Context, *pgx.ConnConfig) error {
	var turn atomic.Uint64
	turn.Store(rand.Uint64N(1 << 32)) // Instanzen beginnen nicht alle beim selben
	return func(_ context.Context, c *pgx.ConnConfig) error {
		servers := serversOf(c)
		first := int(turn.Add(1) % uint64(len(servers)))
		servers[0], servers[first] = servers[first], servers[0]
		rest := servers[1:]
		rand.Shuffle(len(rest), func(i, j int) { rest[i], rest[j] = rest[j], rest[i] })

		order := slices.Concat(servers...)
		c.Host, c.Port, c.TLSConfig = order[0].Host, order[0].Port, order[0].TLSConfig
		c.Fallbacks = order[1:]
		return nil
	}
}

// serversOf liefert je Server seine Verbindungsarten in der Reihenfolge von
// pgx: Bei sslmode=prefer steht TLS vor unverschlüsselt, und so muss es bleiben.
func serversOf(c *pgx.ConnConfig) [][]*pgconn.FallbackConfig {
	first := &pgconn.FallbackConfig{Host: c.Host, Port: c.Port, TLSConfig: c.TLSConfig}
	servers := [][]*pgconn.FallbackConfig{{first}}
	for _, f := range c.Fallbacks {
		last := servers[len(servers)-1]
		if f.Host == last[0].Host && f.Port == last[0].Port {
			servers[len(servers)-1] = append(last, f)
			continue
		}
		servers = append(servers, []*pgconn.FallbackConfig{f})
	}
	return servers
}

// advisoryLocksAvailable prüft einmal beim Verbinden, ob das Backend
// Advisory-Sperren kennt. YugabyteDB bis 2024.2 meldet "advisory locks are
// not yet implemented" — und zwar als Fehler, der die laufende Transaktion
// abbricht. Deshalb eine eigene Probe statt eines Rückfalls im Schreibpfad.
func advisoryLocksAvailable(ctx context.Context, sdb *sql.DB) (bool, error) {
	return probeAdvisory(ctx, func(ctx context.Context) error {
		tx, err := sdb.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		// try: Die Probe wartet nicht, hält gerade jemand die Sperre.
		_, err = tx.ExecContext(ctx, `SELECT pg_catalog.pg_try_advisory_xact_lock(0)`)
		return err
	})
}

// probeAdvisory schaltet die Sperren nur ab, wenn das Backend sie nicht kennt:
// Nach einer Störung liefen sonst Instanzen mit und ohne Sperren nebeneinander.
func probeAdvisory(ctx context.Context, probe func(context.Context) error) (bool, error) {
	for attempt := 1; ; attempt++ {
		err := probe(ctx)
		var pgErr *pgconn.PgError
		switch {
		case err == nil:
			return true, nil
		case errors.As(err, &pgErr) && (pgErr.Code == "0A000" || strings.Contains(pgErr.Message, "advisory locks are not")):
			return false, nil
		case attempt >= retryAttempts:
			return false, err
		}
		select {
		case <-ctx.Done():
			return false, errors.Join(ctx.Err(), err)
		case <-time.After(min(retryBackoff<<(attempt-1), retryBackoffMax)):
		}
	}
}

type pgDialect struct {
	n        string
	advisory bool
	conns    int
}

func (d pgDialect) maxConns() int { return d.conns }

// serializesAppends: ohne Advisory-Sperren wird die Geo-Sequenz nicht
// gesperrt, sondern eine Kollision erkannt und der Append wiederholt.
func (d pgDialect) serializesAppends() bool { return d.advisory }

// scrub: Auf den Servern räumt die Datenbank selbst auf.
func (pgDialect) scrub(ctxType, *DB) error { return nil }

func (d pgDialect) yugabyte() bool { return d.n == "yugabyte" }

func (d pgDialect) name() string { return d.n }

func (pgDialect) rebind(query string) string { return rebindDollar(query) }

func (pgDialect) tableColumns(q queryer, table string) ([]string, error) {
	return readCatalog(bgCtx(), q, scanString,
		`SELECT column_name FROM information_schema.columns
		 WHERE table_name = ? AND table_schema = pg_catalog.current_schema()`, table)
}

func (pgDialect) columnType(k colKind) string {
	switch k {
	case kInt, kBool:
		return "BIGINT"
	case kFloat:
		return "DOUBLE PRECISION"
	case kBlob:
		return "BYTEA"
	case kJSON:
		return "JSONB"
	default:
		return "TEXT"
	}
}

// blobColumnSQL bringt eine Klartext-Spalte auf BYTEA (EncryptFields).
// TEXT-Inhalte werden dabei zu ihren UTF-8-Bytes — der Backfill erkennt
// sie am fehlenden Ciphertext-Versionsbyte als noch unverschlüsselt.
// Der Rewrite läuft auch auf YugabyteDB (2024.1+); parallele Schreiber
// sind während der Backfill-Phase per Migrations-Lease ausgeschlossen.
func (pgDialect) blobColumnSQL(q queryer, table, col string) ([]string, error) {
	var udt string
	err := q.QueryRowContext(bgCtx(), `SELECT udt_name FROM information_schema.columns
		WHERE table_name = ? AND column_name = ? AND table_schema = pg_catalog.current_schema()`, table, col).Scan(&udt)
	if err != nil {
		return nil, fmt.Errorf("orm: Spaltentyp %s.%s lesen: %w", table, col, err)
	}
	if udt == "bytea" {
		return nil, nil
	}
	return []string{fmt.Sprintf(
		`ALTER TABLE %q ALTER COLUMN %q TYPE BYTEA USING convert_to(%q, 'UTF8')`, table, col, col)}, nil
}

func (pgDialect) zeroLiteral(k colKind) string {
	switch k {
	case kInt, kBool, kFloat:
		return "0"
	case kBlob:
		return `'\x'`
	case kJSON:
		return "'null'" // gültiges JSON(B) — '' wäre beim Lesen ein Parse-Fehler
	default:
		return "''"
	}
}

func (pgDialect) autoPK() string { return "BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY" }

func (pgDialect) keepsAnyText() bool { return false }

func (d pgDialect) maxIndexEntry() int {
	if d.n == "yugabyte" {
		return 0
	}
	return 2600 // ein Drittel einer Seite (2704), abzüglich Tenant und Region
}

func (pgDialect) limitAll() string { return "ALL" }

// inList übergibt das ganze Feld als einen Parameter: So bleibt der Text der
// Anweisung für jede Länge gleich und füllt keinen Cache.
func (d pgDialect) inList(col string, kind colKind, vals []any) (string, []any) {
	return fmt.Sprintf("%q = ANY(?::%s[])", col, d.columnType(kind)), []any{vals}
}

func (d pgDialect) unnest(kinds []colKind) string {
	lists := make([]string, len(kinds))
	for i, k := range kinds {
		lists[i] = "?::" + d.columnType(k) + "[]"
	}
	// Mit mehreren Listen ist unnest eine Schreibweise, die immer pg_catalog meint.
	name := "unnest("
	if len(lists) == 1 {
		name = "pg_catalog.unnest("
	}
	return name + strings.Join(lists, ", ") + ")"
}

func (pgDialect) forUpdate() string { return " FOR UPDATE" }

func (pgDialect) forKeyShare() string { return " FOR KEY SHARE" }

func (pgDialect) like(col string) string { return fmt.Sprintf(`%q ILIKE ?`, col) }

// Sortierfolge "C": Bytefolge wie in SQLite, und nur so trägt ein Index den Bereich.
func (pgDialect) prefixKey(col string) string { return fmt.Sprintf(`lower(%q COLLATE "C")`, col) }

func (pgDialect) nullsLargest(bool) string { return "" } // Standard, und nur so nutzt ein Index die Sortierung

// readSnapshotSQL: DEFERRABLE, weil YugabyteDB sonst mitten im Lesen mit
// "Restart read required" abbrechen kann.
func (pgDialect) readSnapshotSQL() string {
	return `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE`
}

func (pgDialect) partitionClause() string { return ` PARTITION BY LIST ("geo")` }

// partitionSQL: eine LIST-Partition je deklarierter Region plus eine
// DEFAULT-Partition für 'local' und noch nicht deklarierte Geos. Ist für
// eine Region ein Placement deklariert, landet ihre Partition im
// zugehörigen Tablespace — auf YB hält dessen replica_placement die
// Zeilen physisch in der Region.
func (d pgDialect) partitionSQL(table string, regions []regionPlacement) []string {
	stmts := []string{fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %q PARTITION OF %q DEFAULT`,
		geoPartName(table, geoDefaultRegion), table)}
	for _, r := range regions {
		stmts = append(stmts, tablespaceDefault(r.placement)+fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s PARTITION OF %q FOR VALUES IN (%s)%s`,
			quoteIdent(geoPartName(table, r.name)), table, sqlLit(r.name), d.tablespaceClause(r.placement)))
	}
	return stmts
}

// adoptRegionSQL: Partition daneben anlegen — mit Tablespace, denn die
// Bindung greift nur beim CREATE TABLE —, die Zeilen der Region aus der
// DEFAULT-Partition dorthin umhängen und anschließen. Der deckungsgleiche
// CHECK erspart ATTACH den Scan der neuen Partition.
func (d pgDialect) adoptRegionSQL(table string, r regionPlacement) regionAdoption {
	part := quoteIdent(geoPartName(table, r.name))
	def := geoPartName(table, geoDefaultRegion)
	lit := sqlLit(r.name)
	ck := quoteIdent("ck_" + geoPartName(table, r.name) + "_geo")
	return regionAdoption{
		part: clipName(geoPartName(table, r.name), pgMaxName),
		prepare: []string{
			fmt.Sprintf(`CREATE TABLE %s (LIKE %q INCLUDING DEFAULTS INCLUDING CONSTRAINTS)%s`,
				part, table, d.tablespaceClause(r.placement)),
			fmt.Sprintf(`ALTER TABLE %s ADD CONSTRAINT %s CHECK ("geo" = %s)`, part, ck, lit),
		},
		// Umgehängt wird in einer Anweisung: Jede Zeile steht an genau einer Stelle.
		move: fmt.Sprintf(`WITH moved AS (DELETE FROM %q WHERE "geo" = %s RETURNING *) INSERT INTO %s SELECT * FROM moved`,
			def, lit, part),
		attach: []string{
			tablespaceDefault(r.placement) + fmt.Sprintf(`ALTER TABLE %q ATTACH PARTITION %s FOR VALUES IN (%s)`, table, part, lit),
			fmt.Sprintf(`ALTER TABLE %s DROP CONSTRAINT IF EXISTS %s`, part, ck),
		},
	}
}

func (pgDialect) placementExists(q queryer, name string) (bool, error) {
	var one int
	err := q.QueryRowContext(bgCtx(), `SELECT 1 FROM pg_tablespace WHERE spcname = ?`, name).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

// Katalogabfragen nennen ihre Funktionen mit pg_catalog und vergleichen oid mit
// oid: Gleichnamiges aus dem eigenen Schema greift so nicht ein.
func (pgDialect) geoPartitions(q queryer, table string) (map[string]string, error) {
	type partition struct{ bound, space string }
	found, err := readCatalog(bgCtx(), q, func(rows *sql.Rows) (p partition, err error) {
		err = rows.Scan(&p.bound, &p.space)
		return p, err
	}, `
		SELECT pg_catalog.pg_get_expr(c.relpartbound, c.oid), COALESCE(ts.spcname, '')
		FROM pg_class p
		JOIN pg_inherits i ON i.inhparent = p.oid
		JOIN pg_class c ON c.oid = i.inhrelid
		LEFT JOIN pg_tablespace ts ON ts.oid = c.reltablespace
		WHERE p.relname = ? AND p.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid`, table)
	if err != nil {
		return nil, err
	}
	parts := map[string]string{}
	for _, p := range found {
		parts[partitionRegion(p.bound)] = p.space
	}
	return parts, nil
}

// partitionRegion liest die Region aus einer Partitionsgrenze
// ("FOR VALUES IN ('eu-central')" bzw. "DEFAULT"). Gelesen wird das erste
// Literal; ORM++ legt je Region genau einen Wert an.
func partitionRegion(bound string) string {
	i := strings.IndexByte(bound, '\'')
	if i < 0 {
		return geoDefaultRegion
	}
	var b strings.Builder
	for j := i + 1; j < len(bound); j++ {
		if bound[j] != '\'' {
			b.WriteByte(bound[j])
			continue
		}
		if j+1 < len(bound) && bound[j+1] == '\'' { // '' = eingebettetes Hochkomma
			b.WriteByte('\'')
			j++
			continue
		}
		break
	}
	return b.String()
}

func (pgDialect) tableKind(q queryer, table string) (byte, error) {
	var kind string
	err := q.QueryRowContext(bgCtx(), `
		SELECT relkind FROM pg_class
		WHERE relname = ? AND relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND relkind IN ('r', 'p')`, table).Scan(&kind)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return kind[0], nil
}

func (pgDialect) incomingFKs(q queryer, table string) ([][2]string, error) {
	return readCatalog(bgCtx(), q, func(rows *sql.Rows) (fk [2]string, err error) {
		err = rows.Scan(&fk[0], &fk[1])
		return fk, err
	}, `
		SELECT cl.relname, c.conname
		FROM pg_constraint c
		JOIN pg_class cl ON cl.oid = c.conrelid
		JOIN pg_class tg ON tg.oid = c.confrelid
		WHERE c.contype = 'f' AND tg.relname = ?
		  AND tg.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND cl.relname <> tg.relname`, table)
}

func (pgDialect) foreignKeys(ctx ctxType, q queryer) ([]foreignKeyInfo, error) {
	return queryForeignKeys(ctx, q, `
		SELECT cl.relname, a.attname, tg.relname,
			CASE c.confdeltype WHEN 'c' THEN 'CASCADE' WHEN 'n' THEN 'SET NULL' ELSE 'RESTRICT' END
		FROM pg_constraint c
		JOIN pg_class cl ON cl.oid = c.conrelid
		JOIN pg_class tg ON tg.oid = c.confrelid
		JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
		WHERE c.contype = 'f' AND pg_catalog.array_length(c.conkey, 1) = 1
		  AND cl.relnamespace = pg_catalog.current_schema()::pg_catalog.regnamespace::pg_catalog.oid
		  AND tg.relnamespace = cl.relnamespace`)
}

func (pgDialect) tableIndexes(q queryer, table string) ([]string, error) {
	return readCatalog(bgCtx(), q, scanString,
		`SELECT indexname FROM pg_indexes WHERE tablename = ? AND schemaname = pg_catalog.current_schema()`, table)
}

// lockGeoSeq nimmt eine Advisory-Sperre auf (Tabelle, Geo) bis zum Ende der
// laufenden Transaktion.
//
// Nötig, weil die Sequenz als MAX(seq)+1 vergeben wird: Ohne Sperre lesen
// zwei parallele Appends denselben Wert und der zweite scheitert am
// Unique-Index. Eine Wiederholung fängt das nur außerhalb einer fremden
// Transaktion auf — innerhalb einer solchen kann ORM++ nicht neu starten,
// und der Fehler schlüge bis zum Aufrufer durch. Advisory statt Zeilensperre,
// weil es keine Zeile gibt, die man sperren könnte: Der erste Append einer
// Region findet die Tabelle leer vor.
//
// Ohne Advisory-Sperren (YugabyteDB 2024.2) bleibt es beim Wettlauf mit
// Erkennung: der Unique-Index (geo, seq) meldet die Kollision, Append
// wiederholt außerhalb einer fremden Transaktion. Innerhalb einer solchen
// schlägt die Kollision durch — dort kann ORM++ nicht neu starten.
func (d pgDialect) lockGeoSeq(ctx ctxType, q queryer, table, geo string) error {
	if !d.advisory {
		return nil
	}
	_, err := q.ExecContext(ctx, `SELECT pg_catalog.pg_advisory_xact_lock(?)`, advisoryKey(table, geo))
	return err
}

// advisoryKey bildet (Tabelle, Geo) auf den bigint-Schlüssel der
// Advisory-Sperre ab. Eine Kollision zweier Paare serialisiert unnötig,
// bleibt aber korrekt.
func advisoryKey(table, geo string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(table))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(geo))
	return int64(h.Sum64())
}

// tablespaceClause bindet eine Partition an ihre Region. In einer Datenbank mit
// Colocation teilen sich auf YugabyteDB sonst alle Tabellen ein Tablet, und der
// Tablespace bliebe ohne Fehler wirkungslos.
func (d pgDialect) tablespaceClause(placement string) string {
	switch {
	case placement == "":
		return ""
	case d.n == "yugabyte":
		return " WITH (COLOCATION = false) TABLESPACE " + quoteIdent(placement)
	}
	return " TABLESPACE " + quoteIdent(placement)
}

// tablespaceDefault steht vor jeder Anweisung, die einer Partition Indizes
// verschafft: sie erben den Tablespace der Partition nicht.
func tablespaceDefault(placement string) string {
	if placement == "" {
		return ""
	}
	return "SET LOCAL default_tablespace = " + sqlLit(placement) + "; "
}

// geoPartName ist der Tabellenname der Geo-Partition einer Region.
func geoPartName(table, region string) string {
	if region == geoDefaultRegion {
		return table + "_geo_default"
	}
	return table + "_geo_" + region
}

func sqlLit(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// quoteIdent schützt Bezeichner aus Namen der Anwendung: %q maskiert Go-Art,
// die SQL nicht kennt.
func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// Der Trigger bleibt stehen, geänderter Inhalt kommt über die Funktion: So geht
// keine Änderung verloren, und YugabyteDB braucht kein DDL in Transaktionen.
func (pgDialect) installDualWriteTriggers(ctx ctxType, d *DB, table, pk string, tenanted bool) error {
	fn := dualWriteFunction(table)
	if err := replacePGFunction(ctx, d, fn, pgDualWriteBody(table, pk, tenanted)); err != nil {
		return err
	}
	exists, err := pgHasTrigger(ctx, d.q(), table, fn+"_t")
	if err != nil {
		return err
	}
	if !exists {
		if err := d.execDDL(ctx, d.q(), pgDualWriteTriggerSQL(table, fn)); err != nil {
			return err
		}
	}
	return dropClippedTrigger(ctx, d, table)
}

// dualWriteFunction: Lange Namen kürzte PostgreSQL, zwei Tabellen teilten sich dann die Funktion.
func dualWriteFunction(table string) string { return constraintName("ormpp_dw_" + table) }

// dropClippedTrigger räumt den Trigger ab, den frühere Ausgaben unter dem gekürzten
// Namen anlegten. Erst nach dem neuen, damit keine Änderung durchrutscht.
func dropClippedTrigger(ctx ctxType, d *DB, table string) error {
	full := "ormpp_dw_" + table
	if dualWriteFunction(table) == full {
		return nil
	}
	old := clipName(full+"_t", pgMaxName)
	if exists, err := pgHasTrigger(ctx, d.q(), table, old); err != nil || !exists {
		return err
	}
	return d.execDDL(ctx, d.q(), fmt.Sprintf(`DROP TRIGGER %q ON %q`, old, table))
}

func pgDualWriteTriggerSQL(table, fn string) string {
	return fmt.Sprintf(`CREATE TRIGGER %q AFTER INSERT OR UPDATE OR DELETE ON %q
		FOR EACH ROW EXECUTE FUNCTION %q()`, fn+"_t", table, fn)
}

func pgHasTrigger(ctx ctxType, q queryer, table, trigger string) (bool, error) {
	var n int
	err := q.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = pg_catalog.current_schema() AND c.relname = ? AND t.tgname = ?`,
		table, pgName(trigger)).Scan(&n)
	return n > 0, err
}

// carryDualWrite: Liegt auf der Tabelle from der Nachlauf eines offenen
// ReplaceModel von table, bekommt to ihn auch, bevor sie in Betrieb geht.
func (d *DB) carryDualWrite(ctx ctxType, q queryer, table, from, to string, run ddlRun) error {
	fn := dualWriteFunction(table)
	if exists, err := pgHasTrigger(ctx, q, from, fn+"_t"); err != nil || !exists {
		return err
	}
	if exists, err := pgHasTrigger(ctx, q, to, fn+"_t"); err != nil || exists {
		return err
	}
	return run(pgDualWriteTriggerSQL(to, fn))
}

// pgName kürzt wie der Katalog.
func pgName(name string) string { return name[:min(len(name), pgMaxName)] }

func replacePGFunction(ctx ctxType, d *DB, name, body string) error {
	var have string
	err := d.q().QueryRowContext(ctx, `
		SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = pg_catalog.current_schema() AND p.proname = ?`, pgName(name)).Scan(&have)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	if have == body {
		return nil
	}
	return d.execDDL(ctx, d.q(), fmt.Sprintf(
		`CREATE OR REPLACE FUNCTION %q() RETURNS trigger AS $ormpp$%s$ormpp$ LANGUAGE plpgsql`, name, body))
}

// pgDualWriteBody: Tenant und Region stammen aus der Zeile vor der Änderung.
func pgDualWriteBody(table, pk string, tenanted bool) string {
	queue := func(pkRow, row, op string) string {
		return fmt.Sprintf(`INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, geo, changed_at)
    VALUES ('%s', %s.%q, '%s', %s, %s.geo, pg_catalog.to_char(pg_catalog.now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'));`,
			table, pkRow, pk, op, triggerTenant(row, tenanted), row)
	}
	return fmt.Sprintf(`
BEGIN
  IF TG_OP = 'INSERT' THEN
    %s
  ELSIF TG_OP = 'UPDATE' THEN
    %s
  ELSE
    %s
  END IF;
  RETURN NULL;
END `, queue("NEW", "NEW", "insert"), queue("NEW", "OLD", "update"), queue("OLD", "OLD", "delete"))
}
