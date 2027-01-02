package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type ctxType = context.Context

func bgCtx() context.Context { return context.Background() }

// Handle ist entweder *DB oder eine laufende Transaktion (Tx) —
// Repositories arbeiten auf beidem identisch.
type Handle interface {
	db() *DB
	q() queryer
	inTx() bool
}

// DB ist die zentrale ORM++-Instanz einer Anwendung.
type DB struct {
	sql     *sql.DB
	sqlRead *sql.DB // getrennter Lese-Pool (SQLite/WAL); nil = sql verwenden
	sqlReg  *sql.DB // eigener Pool des Tenant-Registers; nil = Lese-Pool verwenden
	dial    dialect
	opts    openOptions
	reg     *registry
	tenants *TenantRegistry

	schemaVersion int
	regions       map[string]bool // deklarierte Topologie; leer = implizit "local"
	regionDecls   []RegionDecl    // inkl. Placement — persistiert in ormpp_geo_regions
	migrated      bool
	indexes       indexSync
	indexRetry    time.Duration // Abstand der Versuche des Index-Abgleichs

	// Migration (Phase 3):
	instanceID    ID
	hostname      string
	migrations    map[int][]MigrationStep // Version → Schritte (MigrationTo)
	dwMu          sync.Mutex
	activeReplace map[string]*compiledReplace // Alt-Tabelle → Schritt (Dual-Write-Drain)
	drainMu       sync.Mutex                  // ein Dual-Write-Nachlauf je Instanz

	// Hintergrundarbeit:
	workMu     sync.Mutex // workers, leaseUntil, leaseRetry
	workers    []*regionWorker
	leaseUntil map[string]time.Time // Lease-Gültigkeit im Speicher
	leaseRetry map[string]time.Time // nächster Versuch bei fremder Lease
	workSlots  chan struct{}        // begrenzt gleichzeitige Aufgaben auf den halben Pool

	// Event Sourcing (Phase 2):
	esTypes   *typeDict                   // Typ-Wörterbuch, geladen bei Migrate
	upcasters map[string]map[int]upcaster // Event-Name → fromVersion → Upcaster
	appendMu  sync.Mutex
	appends   map[appendKey]*appendQueue // laufende Appends je Log und Region
	reactorMu sync.Mutex
	reactors  []*reactor
	watchMu   sync.Mutex
	watchers  map[*watcher]struct{}

	macKeys  sync.Map                    // Hauptschlüssel → *macKeys (Verified)
	enforced atomic.Pointer[enforcement] // was beim Lesen zurückgewiesen wird (enforce.go)

	lookup        lookupState  // Suchindex der encrypted,lookup-Felder
	oldWriterSeen atomic.Bool  // eine ältere Instanz läuft neben umgestellten Suchwerten
	format        atomic.Int32 // Stand im Instanzregister

	// Fehlerinjektion der Tests: wird vor der Arbeit je Region gerufen.
	faultHook      func(ctx context.Context, geo string) error
	copyBatch      int           // Zeilen je Kopierschritt beim Tabellenumbau; 0 = Standard
	afterCopyBatch func() error  // Testhaken: nach jedem Kopierschritt
	afterModelMove func(string)  // Testhaken: nach jedem umgezogenen Model
	afterMoveBatch func() error  // Testhaken: nach jedem Stapel des Event-Logs
	lockPatience   time.Duration // wie lange eine DDL auf ihre Sperre wartet; 0 = Standard
	regionTimeout  time.Duration // Frist je Region und Aufgabe
	regionPause    time.Duration // Pause einer scheiternden Region
	beatEvery      time.Duration // Abstand der Herzschläge
	appendWait     time.Duration // Frist je Zeilensperre im gemeinsamen Schreiber

	// Schrittweiten der Hintergrundarbeit, siehe worker_state.go.
	aggregateTimeout time.Duration // Frist je Aggregat innerhalb eines Laufs
	foldStep         int64         // Events je Abschnitt eines langen Aggregats
	foldChunk        int           // Aggregate je Schreibtransaktion
	archiveSlice     int64         // Events je Archiv-Transaktion
	work             workState

	// Stapel- und Satzgrößen; in Tests verkürzt.
	pageBytes     int   // Datenmenge je gelesener Seite Events
	maintainBatch int   // Aggregate je Snapshot- oder Archivlauf
	rebuildBatch  int   // Aggregate je gelesener Seite
	importBatch   int   // Sätze je Stapel eines Imports
	maxRecord     int64 // Länge eines Satzes im Import
	moveBatch     int   // Events je Stapel eines Umzugs
	backfillBytes int   // Datenmenge je Stapel eines ReplaceModel
	sealedChunk   int   // Zeilen je Anweisung auf Verified-Models
	sealedBytes   int   // Datenmenge je Lesen eines Stapels auf Verified-Models
	rowAttempts   int   // Anläufe eines Stapels ohne Fortschritt

	afterBackfillBatch func() // Testhaken: nach jedem Stapel eines ReplaceModel

	beatCancel   context.CancelFunc
	beatWG       sync.WaitGroup
	workerCancel context.CancelFunc
	workerWG     sync.WaitGroup
}

func (d *DB) db() *DB    { return d }
func (d *DB) q() queryer { return dialq{q: autocommit{d.sql}, dial: d.dial} }
func (d *DB) inTx() bool { return false }

// qr liefert den Lese-Queryer: der getrennte Lese-Pool, wo vorhanden
// (SQLite/WAL), sonst der normale Pool. Nur für Reads AUSSERHALB von
// Transaktionen — in einer Tx müssen Reads die Tx-Verbindung nutzen.
func (d *DB) qr() queryer {
	if d.sqlRead != nil {
		return dialq{q: d.sqlRead, dial: d.dial}
	}
	return dialq{q: failover{autocommit{d.sql}}, dial: d.dial}
}

// onConn führt fn auf einer festen Verbindung aus, für zusammengehörige DDL: im
// Verbund verteilt der Pool die Anweisungen auf Knoten, und ein Knoten kennt die
// DDL eines anderen erst nach einem Moment.
func (d *DB) onConn(ctx context.Context, fn func(q queryer) error) error {
	conn, err := d.sql.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	return fn(dialq{q: autocommit{conn}, dial: d.dial})
}

// readQ wählt den richtigen Lese-Queryer für ein Handle.
func readQ(h Handle) queryer {
	if h.inTx() {
		return h.q()
	}
	return h.db().qr()
}

// Tx ist eine laufende Transaktion.
type Tx interface {
	Handle
}

type txHandle struct {
	parent     *DB
	tx         *sql.Tx
	onCommit   []func()
	onRollback []func()
}

// afterCommit führt fn nach dem Commit aus, außerhalb einer Tx sofort.
func afterCommit(h Handle, fn func()) {
	if t, ok := h.(*txHandle); ok {
		t.onCommit = append(t.onCommit, fn)
		return
	}
	fn()
}

// afterRollback nimmt Änderungen an Objekten im Speicher zurück, wenn die Tx
// scheitert oder wiederholt wird.
func afterRollback(h Handle, fn func()) {
	if t, ok := h.(*txHandle); ok {
		t.onRollback = append(t.onRollback, fn)
	}
}

func (t *txHandle) db() *DB    { return t.parent }
func (t *txHandle) q() queryer { return dialq{q: t.tx, dial: t.parent.dial} }
func (t *txHandle) inTx() bool { return true }

// Open baut die Verbindung auf und initialisiert die Instanz.
// Schema-Änderungen macht erst Migrate.
func Open(driver Driver, opts ...OpenOption) (*DB, error) {
	o := openOptions{
		instanceGeo:         "local",
		defaultSnapshotEach: 100,
	}
	for _, fn := range opts {
		fn(&o)
	}
	sdb, dial, err := driver.connect()
	if err != nil {
		return nil, err
	}
	var rdb *sql.DB
	if rp, ok := driver.(readPooler); ok {
		if rdb, err = rp.connectRead(); err != nil {
			_ = sdb.Close()
			return nil, err
		}
	}
	var regDB *sql.DB
	if rp, ok := driver.(registryPooler); ok {
		if regDB, err = rp.connectRegistry(); err != nil {
			_ = sdb.Close()
			return nil, err
		}
	}
	host, _ := os.Hostname()
	d := &DB{
		sql:              sdb,
		sqlRead:          rdb,
		sqlReg:           regDB,
		dial:             dial,
		opts:             o,
		reg:              newRegistry(),
		schemaVersion:    1,
		regions:          map[string]bool{},
		upcasters:        map[string]map[int]upcaster{},
		watchers:         map[*watcher]struct{}{},
		appends:          map[appendKey]*appendQueue{},
		instanceID:       NewID(),
		hostname:         host,
		migrations:       map[int][]MigrationStep{},
		leaseUntil:       map[string]time.Time{},
		leaseRetry:       map[string]time.Time{},
		workSlots:        make(chan struct{}, max(dial.maxConns()/2, 1)),
		regionTimeout:    workerTaskTimeout,
		regionPause:      workerTaskPause,
		beatEvery:        heartbeatEvery,
		appendWait:       appendLockWait,
		aggregateTimeout: aggregateTaskTimeout,
		foldStep:         foldStepEvents,
		foldChunk:        foldChunkAggregates,
		archiveSlice:     archiveSliceEvents,
		indexRetry:       indexRetryIn,
		work:             workState{maxBatch: projectBatch},
		pageBytes:        batchBytes,
		maintainBatch:    maintainBatch,
		rebuildBatch:     rebuildBatch,
		importBatch:      importBatch,
		maxRecord:        maxRecordBytes,
		moveBatch:        geoMoveBatch,
		backfillBytes:    batchBytes,
		sealedChunk:      sealedChunk,
		sealedBytes:      batchBytes,
		rowAttempts:      rowChangedAttempts,
	}
	d.format.Store(int32(currentFormat))
	d.tenants = newTenantRegistry(d)
	return d, nil
}

// Close stoppt die Worker, meldet die Instanz im Register ab (Leases werden
// freigegeben) und schließt den Verbindungspool.
func (d *DB) Close() error {
	d.stopIndexSync()
	if d.workerCancel != nil {
		d.workerCancel()
		d.workerWG.Wait()
		d.workerCancel = nil
	}
	if d.beatCancel != nil {
		d.beatCancel()
		d.beatWG.Wait()
		d.beatCancel = nil
	}
	if d.migrated {
		d.deregisterInstance(bgCtx())
	}
	if d.sqlRead != nil {
		_ = d.sqlRead.Close()
	}
	if d.sqlReg != nil {
		_ = d.sqlReg.Close()
	}
	return d.sql.Close()
}

// Register deklariert ein Model. Validierungsfehler werden gesammelt und
// schlagen bei Migrate fehl (Register selbst hat laut API keinen Fehlerkanal).
func Register[T any](d *DB, mode ModelMode, opts ...ModelOption) {
	register(d.reg, reflect.TypeFor[T](), mode, opts...)
}

// SchemaVersion deklariert die Schema-Version, die diese App-Ausgabe erwartet.
func SchemaVersion(d *DB, v int) { d.schemaVersion = v }

// RegionDecl ist eine deklarierte Region.
type RegionDecl struct {
	name      string
	placement string
}

// RegionOption konfiguriert eine Region.
type RegionOption func(*RegionDecl)

// Placement ordnet die Region einem physischen Standort zu (YB-Tablespace).
func Placement(p string) RegionOption {
	return func(r *RegionDecl) { r.placement = p }
}

// Region deklariert eine Region der Topologie.
func Region(name string, opts ...RegionOption) RegionDecl {
	r := RegionDecl{name: name}
	for _, o := range opts {
		o(&r)
	}
	return r
}

// Topology deklariert die Regionen des Clusters. Auf SQLite/Single-Region-
// Backends kollabieren alle Regionen physisch auf eine — die Deklaration
// bleibt gültig und Daten-Geos werden gegen sie validiert.
func Topology(d *DB, regions ...RegionDecl) {
	for _, r := range regions {
		d.regions[r.name] = true
		d.regionDecls = append(d.regionDecls, r)
	}
}

// persistTopology schreibt die deklarierte Topologie ins Register
// ormpp_geo_regions (additiv; Lebenszyklus bootstrapping/draining folgt
// in Phase 5 — deklarierte Regionen sind hier sofort active).
func (d *DB) persistTopology(ctx context.Context) error {
	for _, r := range d.regionDecls {
		if _, err := d.q().ExecContext(ctx, `
			INSERT INTO ormpp_geo_regions (name, status, placement, topology_version, created_at)
			VALUES (?, 'active', ?, 1, ?)
			ON CONFLICT (name) DO UPDATE SET placement = excluded.placement, status = excluded.status`,
			r.name, r.placement, nowUTC().Format(timeFormat)); err != nil {
			return fmt.Errorf("orm: Region %s registrieren: %w", r.name, err)
		}
	}
	return nil
}

// geoPartitioned: physische Geo-Partitionierung ist aktiv — das Backend
// partitioniert nativ UND eine Topologie ist deklariert. Steuert nur die
// physische Ablage (DDL, Conflict-Targets), nie Verhalten.
func (d *DB) geoPartitioned() bool {
	return d.dial.partitionClause() != "" && len(d.regions) > 0
}

// partModel: die Tabellen dieses Models sind physisch geo-partitioniert.
// GeoGlobal-Modelle sind per Definition in allen Regionen — unpartitioniert.
func (d *DB) partModel(m *model) bool {
	return d.geoPartitioned() && m.opts.geoMode != geoGlobal
}

// geoEngine: die Engine übernimmt Constraint-Semantik, die auf
// partitionierten Tabellen kein natives Pendant hat (FK-Ziel, Cross-Geo-
// Unique, Upsert-Zielwahl). Bewusst NUR an der Topologie festgemacht,
// nicht am Backend: SQLite kollabiert physisch, verhält sich aber
// identisch — sonst bräche die Verhaltensgleichheit.
func (d *DB) geoEngine(m *model) bool {
	return len(d.regions) > 0 && m.opts.geoMode != geoGlobal
}

// validGeo prüft ein Daten-Geo gegen die deklarierte Topologie.
func (d *DB) validGeo(geo string) bool {
	if len(d.regions) == 0 {
		return geo == "local"
	}
	return d.regions[geo]
}

// dataGeo löst das Daten-Geo aus dem Context auf (mit Topologie-Validierung).
func (d *DB) dataGeo(ctx context.Context) (string, error) {
	if g, ok := geoFrom(ctx); ok {
		if !d.validGeo(g.home) {
			return "", fmt.Errorf("%w: %q", ErrRegionNotActive, g.home)
		}
		return g.home, nil
	}
	return d.defaultGeo()
}

// homeGeo liefert das Geo, auf das Zugriffe auf ein Model beschnitten
// werden: die Heimatregion des Tenants aus WithGeo. So fasst eine Abfrage
// nur diese Partition an und hängt nicht an Regionen, die nichts mit dem
// Tenant zu tun haben (fällt eine aus, bleibt der Tenant unberührt).
//
// Ausgenommen sind Fälle ohne bekannte Heimat: SingleTenant und
// TenantFree-Zeilen tragen das Geo des schreibenden Knotens, GeoFlexible
// legt die Heimat je Datensatz fest, GeoGlobal ist nicht partitioniert, und
// ohne WithGeo gibt es nichts zu beschneiden. Die Regel hängt an der
// Topologie, nicht am Backend (Verhaltensgleichheit).
func (d *DB) homeGeo(ctx context.Context, m *model) (string, bool) {
	if !m.tenanted() || !d.geoEngine(m) || m.opts.geoMode == geoFlexible {
		return "", false
	}
	if t, ok := tenantFrom(ctx); !ok || t == SingleTenant {
		return "", false
	}
	g, ok := geoFrom(ctx)
	if !ok || !d.validGeo(g.home) {
		return "", false
	}
	return g.home, true
}

// homeGeoOr liefert die Heimatregion oder "" (keine Beschneidung).
func (d *DB) homeGeoOr(ctx context.Context, m *model) string {
	geo, _ := d.homeGeo(ctx, m)
	return geo
}

// scopeToHome hängt die Heimat-Bedingung an eine fertige WHERE-Klausel.
func (d *DB) scopeToHome(ctx context.Context, m *model, query string, args []any) (string, []any) {
	geo, ok := d.homeGeo(ctx, m)
	if !ok {
		return query, args
	}
	cond, args := d.geoIs(geo, args[:len(args):len(args)])
	return query + ` AND ` + cond, args
}

// geoIs ist die Bedingung auf eine Region. Mit Topologie steht sie als fester Wert
// in der Abfrage: Als Parameter bezöge PostgreSQL beim Planen jede Partition ein
// und wartete auf eine Sperre, die eine fremde Region gerade hält.
func (d *DB) geoIs(geo string, args []any) (string, []any) {
	if len(d.regions) == 0 {
		return `"geo" = ?`, append(args, geo)
	}
	return `"geo" = ` + sqlLit(geo), args
}

// defaultGeo liefert das Daten-Geo, wenn keins im Context steht.
func (d *DB) defaultGeo() (string, error) {
	if len(d.regions) == 0 {
		return "local", nil
	}
	if len(d.regions) == 1 {
		for r := range d.regions {
			return r, nil
		}
	}
	return "", ErrNoGeo
}

// StartWorkers startet die Hintergrund-Verarbeitung dieser Instanz:
// eingebaute Projektionen, OnEvent-Reaktoren und Snapshot-Erzeugung.
// Mit partitionierten Regionen arbeitet je Region ein eigener Worker.
// ctx-Abbruch oder Close stoppt die Worker sauber.
func (d *DB) StartWorkers(ctx context.Context) error {
	if d.workerCancel != nil {
		return nil
	}
	if err := d.checkReactors(); err != nil {
		return err
	}
	wctx, cancel := context.WithCancel(ctx)
	d.workerCancel = cancel
	workers := d.regionWorkers()
	d.workMu.Lock()
	d.workers = workers
	d.workMu.Unlock()
	for _, w := range workers {
		d.startLoop(wctx, w.wake, w.processOnce)
	}
	d.startLoop(wctx, nil, d.processDualWrite)
	return nil
}

// Keys liefert den bei Open gesetzten Schluesselgeber — nil, wenn keine
// Verschluesselung konfiguriert ist.
//
// Damit koennen Artefakte AUSSERHALB der Datenbank denselben Schluessel
// und dieselbe Rotation benutzen: eine Sicherung, die die Felder beim
// Schreiben entschluesselt, muss sie wieder verschluesseln koennen, ohne
// dass die Anwendung einen ZWEITEN Schluesselweg aufmacht. Zwei Wege
// waeren zwei Stellen zum Vergessen.
func (d *DB) Keys() KeyProvider { return d.opts.keys }

// Tenants liefert das eingebaute Tenant-Register.
func (d *DB) Tenants() *TenantRegistry { return d.tenants }

// Tx führt fn in einer Transaktion aus; Fehler oder Panic ⇒ Rollback.
//
// Bricht die Datenbank die Transaktion wegen eines Schreibkonflikts oder
// Deadlocks ab (SQLSTATE 40001/40P01, auch beim Commit), läuft fn bis zu
// zehnmal mit Jitter neu — fn muss deshalb wiederholbar sein: Wirkungen
// außerhalb der Transaktion (Mails, externe Aufrufe, Zähler im Speicher)
// gehören hinter das Tx. Ein beendeter Kontext bricht sofort ab. Kennt ein
// YugabyteDB-Knoten eine Schemaänderung noch nicht, dauert es bis zu 15 s.
func (d *DB) Tx(ctx context.Context, fn func(tx Tx) error) error {
	return retryConflicts(ctx, func() error { return d.txOnce(ctx, fn) })
}

// txOnce ist Tx ohne Wiederholung — für Aufrufer, die Konflikte selbst
// behandeln (Append wendet Events im Speicher an und darf nicht doppelt
// laufen).
func (d *DB) txOnce(ctx context.Context, fn func(tx Tx) error) error {
	stx, err := d.sql.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	th := &txHandle{parent: d, tx: stx}
	committed := false
	defer func() { // greift auch bei Panic und runtime.Goexit
		if committed {
			return
		}
		_ = stx.Rollback()
		for _, undo := range slices.Backward(th.onRollback) {
			undo()
		}
	}()
	if err := fn(th); err != nil {
		_ = stx.Rollback() // gibt die Verbindung für die Nachfrage frei
		return nameTable(ctx, d.q(), err)
	}
	if err := stx.Commit(); err != nil {
		return err
	}
	committed = true
	for _, done := range th.onCommit {
		done()
	}
	return nil
}

// readSnapshot öffnet eine Lese-Tx, in der alle Abfragen denselben Stand sehen.
func (d *DB) readSnapshot(ctx context.Context) (q queryer, done func(), err error) {
	pool := d.sql
	if d.sqlRead != nil {
		pool = d.sqlRead
	}
	tx, err := pool.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, err
	}
	if stmt := d.dial.readSnapshotSQL(); stmt != "" {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			_ = tx.Rollback()
			return nil, nil, err
		}
	}
	return (&txHandle{parent: d, tx: tx}).q(), func() { _ = tx.Rollback() }, nil
}

// inTransaction nutzt die laufende Transaktion des Handles oder öffnet eine.
func inTransaction(ctx context.Context, h Handle, fn func(h Handle) error) error {
	if h.inTx() {
		return fn(h)
	}
	return h.db().Tx(ctx, func(tx Tx) error { return fn(tx) })
}

// atomically nimmt bei einem Fehler nur zurück, was fn geschrieben hat. Die
// umgebende Transaktion bleibt benutzbar, wie nach einer einzelnen Anweisung.
func atomically(ctx context.Context, h Handle, fn func() error) error {
	if _, err := h.q().ExecContext(ctx, `SAVEPOINT ormpp_set`); err != nil {
		return err
	}
	err := fn()
	if err != nil {
		if _, rbErr := h.q().ExecContext(ctx, `ROLLBACK TO SAVEPOINT ormpp_set`); rbErr != nil {
			return errors.Join(err, rbErr)
		}
	}
	if _, relErr := h.q().ExecContext(ctx, `RELEASE SAVEPOINT ormpp_set`); err == nil {
		err = relErr
	}
	return err
}

// Migrate validiert die Registry, bootstrapt Systemtabellen, registriert die
// Instanz und bringt das Schema auf die deklarierte Version: Erstinstallation
// direkt, gleiche Version als No-op (mit Drift-Prüfung), höhere Version über
// die Online-Zustandsmaschine expanding → backfill → dual-write. Der
// Abschluss (Contract) ist explizit: FinalizeMigration.
func (d *DB) Migrate(ctx context.Context, plans ...MigrationPlan) error {
	plan := MigrationPlan{BatchSize: 1000}
	if len(plans) > 0 {
		plan = plans[0]
		if plan.BatchSize <= 0 {
			plan.BatchSize = 1000
		}
	}
	// Mit 0 gälte jede Datenbank als leer, die Drift-Prüfung liefe nie.
	if d.schemaVersion < 1 {
		return fmt.Errorf("orm: SchemaVersion %d — Versionen beginnen bei 1", d.schemaVersion)
	}
	if err := d.reg.resolve(); err != nil {
		return err
	}
	// encrypted-Felder: Provider ist Pflicht; ES-Modelle folgen später
	// (Event-Payloads/Snapshots — siehe doc/API.md §5.5).
	for _, m := range d.reg.ordered {
		for _, f := range m.fields {
			if !f.encrypted {
				continue
			}
			if d.opts.keys == nil {
				return fmt.Errorf("orm: %s.%s ist encrypted — orm.Encryption(KeyProvider) bei Open fehlt", m.name, f.name)
			}
			if m.kind == kindEventSourced {
				return fmt.Errorf("orm: %s.%s: encrypted auf EventSourced-Modellen kommt später (v1: CRUD)", m.name, f.name)
			}
		}
	}
	if err := d.checkTableNames(); err != nil {
		return err
	}
	if err := d.checkIntegrityKey(); err != nil {
		return err
	}
	if err := d.checkMigrationSteps(); err != nil {
		return err
	}
	d.stopIndexSync()
	if err := d.bootstrapSystemTables(ctx); err != nil {
		return err
	}
	// Vor jeder Änderung am Schema der Anwendung.
	if err := d.checkSealed(ctx); err != nil {
		return err
	}
	if err := d.checkNewEnumColumns(ctx); err != nil {
		return err
	}
	if err := d.checkEventPrefix(ctx); err != nil {
		return err
	}
	if err := d.awaitBoundReaders(ctx); err != nil {
		return err
	}
	if err := d.joinRegister(ctx); err != nil {
		return err
	}
	d.startHeartbeat()
	// Vor jeder DDL: ein deklariertes Placement, das es nicht gibt, soll
	// als solches gemeldet werden und nicht als Tablespace-Fehler mitten
	// im CREATE TABLE.
	if err := d.verifyPlacements(d.regionPlacements()); err != nil {
		return err
	}

	// Vor jedem Anlegen: Ein abgebrochener Umbau lässt sonst eine Tabelle fehlen,
	// die gleich leer neu entstünde.
	if err := d.healSwaps(ctx); err != nil {
		return err
	}

	st, err := d.readSchemaState(ctx)
	if err != nil {
		return err
	}
	sum := d.reg.checksum()

	if st.current == 0 {
		// Mehrere Instanzen starten gleichzeitig auf einer leeren Datenbank:
		// eine legt an, die anderen warten und finden den fertigen Stand vor.
		ok, err := d.awaitLease(ctx, migrationLease, migrationLeaseTTL, func() (bool, error) {
			st, err = d.readSchemaState(ctx)
			return st.current > 0, err
		})
		if err != nil {
			return err
		}
		if ok {
			held, release := d.holdLease(ctx, migrationLease, migrationLeaseTTL)
			defer release()
			ctx = held
			if st, err = d.readSchemaState(ctx); err != nil {
				return err
			}
		}
	}

	// Vor dem Upgrade: auch seine Schritte lesen schon mit dem, was nachgewiesen ist.
	if err := runSteps(ctx, d.reopenBinding, d.markFilled, d.loadEnforcement); err != nil {
		return err
	}
	// Vor dem Upgrade: auch eines, das auf halbem Weg scheitert, kann schon
	// Zeilen ohne Hash geschrieben haben.
	if err := d.dropSealedMarks(ctx, st); err != nil {
		return err
	}

	switch {
	case st.current == 0:
		if err := d.install(ctx, st, sum); err != nil {
			return err
		}
	case d.schemaVersion < st.current:
		return fmt.Errorf("orm: deklarierte SchemaVersion %d ist älter als DB-Stand %d", d.schemaVersion, st.current)
	case d.schemaVersion == st.current:
		if sum != st.checksum {
			return fmt.Errorf("%w (DB-Stand v%d)", ErrSchemaDrift, st.current)
		}
		// Idempotenter No-op — auch für Alt-Instanzen während einer laufenden
		// Migration einer neueren Generation.
	default:
		if err := d.runUpgrade(ctx, st, plan); err != nil {
			return err
		}
	}

	// Auch ohne neue Schema-Version: Frühere Ausgaben ließen Spalten strenger stehen als deklariert.
	if err := d.relaxColumns(ctx); err != nil {
		return err
	}

	if d.schemaVersion >= max(st.current, st.target) {
		if err := d.recordRules(ctx); err != nil {
			return err
		}
	}
	// Auch ohne neue Schema-Version: nachgelaufener Klartext und Vermerke früherer Stände.
	if err := d.settleReleases(ctx, plan.BatchSize); err != nil {
		return err
	}

	// Bewusst außerhalb der Versions-Fallunterscheidung: ES-Nebentabellen
	// (inkl. der geo-Spalte der Snapshots) müssen auch bei unveränderter
	// Schema-Version entstehen — Bibliotheks-Upgrades ändern die
	// App-Schema-Version nicht. Idempotent, No-op wenn alles da ist.
	for _, m := range d.reg.ordered {
		if m.kind == kindEventSourced {
			// Wiederholbar: YugabyteDB bricht auch Katalogabfragen ab, während
			// eine andere Instanz Indizes baut.
			if err := retryConflicts(ctx, func() error { return d.ensureESTables(ctx, m) }); err != nil {
				return err
			}
		}
	}
	if err := d.persistTopology(ctx); err != nil {
		return err
	}
	// Ebenso versionsunabhängig: eine Region, die erst nachträglich
	// deklariert wird, ändert die Schema-Version nicht — ihre Partitionen
	// (und der Umbau unpartitionierter Bestands-Tabellen) müssen trotzdem
	// passieren.
	if err := d.reconcileGeoPartitions(ctx); err != nil {
		return err
	}
	if err := d.reformat(ctx, d.timeReformat(), plan.BatchSize); err != nil {
		return err
	}
	if err := d.convertEncrypted(ctx, plan.BatchSize); err != nil {
		return err
	}
	if err := d.settleForms(ctx, plan.BatchSize); err != nil {
		return err
	}
	if err := d.tenants.bootstrap(ctx); err != nil {
		return err
	}
	if err := d.bootstrapEventTypes(ctx); err != nil {
		return err
	}
	if err := d.validateUpcasters(); err != nil {
		return err
	}
	// Zuletzt und auf jeder Instanz: erst jetzt steht das Schema fest.
	if err := d.loadForeignKeys(ctx); err != nil {
		return err
	}
	d.migrated = true
	return d.startIndexSync(ctx)
}

// convertEncrypted bringt die gespeicherten Werte verschlüsselter Felder auf den heutigen Stand und
// hält fest, was danach beim Lesen gilt.
func (d *DB) convertEncrypted(ctx context.Context, batch int) error {
	if err := d.bindEncrypted(ctx, batch); err != nil {
		return err
	}
	if err := d.reformat(ctx, d.lookupFillReformat(), batch); err != nil {
		return err
	}
	if err := d.convertLookups(ctx, batch); err != nil {
		return err
	}
	if err := d.reformat(ctx, d.fillReformat(), batch); err != nil {
		return err
	}
	return runSteps(ctx, d.markFilled, d.markBound, d.loadEnforcement)
}

func runSteps(ctx context.Context, steps ...func(context.Context) error) error {
	for _, step := range steps {
		if err := step(ctx); err != nil {
			return err
		}
	}
	return nil
}

// install bringt eine Datenbank ohne Stand direkt auf die deklarierte Version, ohne Schritte.
func (d *DB) install(ctx context.Context, st schemaState, sum string) error {
	if err := d.applySchema(ctx); err != nil {
		return err
	}
	// Eine abgebrochene Installation hat Tabellen ohne ihre Indizes hinterlassen. Steht
	// schon ein Stand 0 da, ist die Anlage in Betrieb: dort meldet der Abgleich Dubletten.
	if st.checksum == "" {
		if err := d.addMissingIndexes(ctx); err != nil {
			return err
		}
	}
	return d.writeSchemaState(ctx, d.q(), schemaState{current: d.schemaVersion, phase: phaseIdle, checksum: sum})
}

// execDDL fuehrt eine Schema-Anweisung aus und wiederholt sie bei einem
// voruebergehenden Konflikt.
//
// YugabyteDB serialisiert Katalogaenderungen ueber den Cluster: laeuft
// anderswo gleichzeitig eine DDL, meldet der Server "Restart read
// required" (SQLSTATE 40001). Das ist kein Fehler der Anweisung, sondern
// die Aufforderung, sie zu wiederholen — YB erwartet das von jeder
// Anwendung. Betroffen ist genau der Fall, den die Architektur vorsieht:
// mehrere Instanzen rufen beim Rollout gleichzeitig Migrate.
//
// "Existiert bereits" ist bei CREATE und ADD COLUMN der Zielzustand: eine
// andere Instanz war schneller, oder YB hat trotz gemeldetem Fehlschlag
// committet. YB meldet das aber schon, bevor das Objekt fuer diese
// Verbindung sichtbar ist — Erfolg ist es deshalb erst, wenn sie es sieht.
// Bis dahin wird die Anweisung wiederholt: bricht die andere Instanz ab,
// legt diese das Objekt an.
//
// Eine Sperre, die nicht frei wird, hält den Aufruf höchstens ddlLockPatience auf.
func (d *DB) execDDL(ctx context.Context, q queryer, stmt string) error {
	return d.retryLocked(ctx, ddlObject(stmt), func() error { return d.applyDDL(ctx, q, stmt) })
}

func (d *DB) applyDDL(ctx context.Context, q queryer, stmt string) error {
	deadline := time.Now().Add(ddlVisibleTimeout)
	for conflicts := 0; ; {
		_, err := q.ExecContext(ctx, d.boundedDDL(stmt))
		if err == nil {
			return nil
		}
		pause := ddlVisiblePoll
		if alreadyApplied(stmt, err) {
			visible, readErr := d.ddlVisible(q, stmt)
			if visible {
				return nil
			}
			if readErr != nil && !isTransientConflict(readErr) {
				return readErr
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("nach %s nicht sichtbar: %w", ddlVisibleTimeout, err)
			}
		} else {
			conflicts++
			if !isTransientConflict(err) || conflicts == ddlConflictAttempts {
				return err
			}
			pause = time.Duration(conflicts) * 50 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}

const (
	ddlConflictAttempts = 8
	ddlVisiblePoll      = 100 * time.Millisecond
	pgMaxName           = 63
	ddlVisibleTimeout   = 30 * time.Second // auf ausgelasteten YB-Knoten dauert es mehrere Sekunden
)

var (
	tablespaceSet   = regexp.MustCompile(`^\s*SET LOCAL default_tablespace = '(?:[^']|'')*';\s*`)
	createTableStmt = regexp.MustCompile(`^\s*CREATE TABLE (?:IF NOT EXISTS )?"?([^"\s(]+)`)
	addColumnStmt   = regexp.MustCompile(`^\s*ALTER TABLE "?([^"\s]+)"? ADD COLUMN "?([^"\s]+)`)
)

// ddlVisible prüft, ob diese Instanz die angelegte Tabelle bzw. Spalte sieht.
// Andere Objekte (Indizes, Trigger) liest niemand gleich danach.
func (d *DB) ddlVisible(q queryer, stmt string) (bool, error) {
	stmt = ddlBody(stmt)
	m := createTableStmt.FindStringSubmatch(stmt)
	if m == nil {
		m = addColumnStmt.FindStringSubmatch(stmt)
	}
	if m == nil {
		return true, nil
	}
	for _, name := range m[1:] {
		if len(name) > pgMaxName {
			return true, nil // im Katalog gekürzt, unter diesem Namen nicht auffindbar
		}
	}
	cols, err := d.dial.tableColumns(q, m[1])
	if len(m) == 2 {
		return len(cols) > 0, err
	}
	return slices.Contains(cols, m[2]), err
}

// ddlBody ist die Anweisung ohne die Tablespace-Vorgabe davor.
func ddlBody(stmt string) string { return tablespaceSet.ReplaceAllString(stmt, "") }

// alreadyApplied erkennt, dass eine andere Instanz dieselbe Anweisung schon
// ausgeführt hat.
func alreadyApplied(stmt string, err error) bool {
	stmt = ddlBody(stmt)
	msg := err.Error()
	if strings.HasPrefix(strings.TrimSpace(stmt), "CREATE") {
		return strings.Contains(msg, "already exists")
	}
	return strings.Contains(stmt, " ADD COLUMN ") &&
		(strings.Contains(msg, "already exists") || strings.Contains(msg, "duplicate column"))
}

// isTransientConflict erkennt DDL-Fehler, nach denen eine Wiederholung hilft.
// Zwei gleichzeitige CREATE derselben Tabelle melden auf PostgreSQL keinen
// Konflikt, sondern verletzen einen Unique-Index des Katalogs.
func isTransientConflict(err error) bool {
	if err == nil {
		return false
	}
	if isRetryable(err) {
		return true
	}
	msg := err.Error()
	for _, sign := range []string{
		"40001", "Restart read required", "could not serialize access", "tuple concurrently updated",
		"pg_type_typname_nsp_index", "pg_class_relname_nsp_index",
		"deleted while still in use", // YugabyteDB: gleichzeitiges CREATE derselben Tabelle
		"(SQLITE_BUSY)",              // Wechsel in den WAL-Modus beachtet busy_timeout nicht
	} {
		if strings.Contains(msg, sign) {
			return true
		}
	}
	return false
}

func (d *DB) bootstrapSystemTables(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS ormpp_schema_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			schema_version INTEGER NOT NULL,
			target_version INTEGER NOT NULL DEFAULT 0,
			phase TEXT NOT NULL DEFAULT 'idle',
			models_checksum TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ormpp_schema_history (
			id %s,
			version INTEGER NOT NULL,
			phase_from TEXT NOT NULL,
			phase_to TEXT NOT NULL,
			applied_at TEXT NOT NULL,
			applied_by TEXT NOT NULL
		)`, d.dial.autoPK()),
		`CREATE TABLE IF NOT EXISTS ormpp_instances (
			instance_id TEXT PRIMARY KEY,
			hostname TEXT NOT NULL,
			geo TEXT NOT NULL,
			migration_role INTEGER NOT NULL,
			app_version TEXT NOT NULL,
			schema_version INTEGER NOT NULL,
			started_at TEXT NOT NULL,
			last_heartbeat TEXT NOT NULL,
			format INTEGER NOT NULL DEFAULT 0,
			origins INTEGER NOT NULL DEFAULT 0
		)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ormpp_leases (
			name TEXT PRIMARY KEY,
			holder TEXT NOT NULL,
			fencing_token %s NOT NULL,
			expires_at TEXT NOT NULL
		)`, d.dial.columnType(kInt)),
		`CREATE TABLE IF NOT EXISTS ormpp_deprecated (
			model TEXT NOT NULL,
			column_name TEXT NOT NULL,
			deprecated_in INTEGER NOT NULL,
			PRIMARY KEY (model, column_name)
		)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ormpp_migration_progress (
			version INTEGER NOT NULL,
			step TEXT NOT NULL,
			geo TEXT NOT NULL,
			last_key TEXT NOT NULL DEFAULT '',
			rows_done %s NOT NULL DEFAULT 0,
			state TEXT NOT NULL DEFAULT '',
			updated_at TEXT NOT NULL,
			PRIMARY KEY (version, step, geo)
		)`, d.dial.columnType(kInt)),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ormpp_dualwrite_queue (
			id %s,
			tbl TEXT NOT NULL,
			pk TEXT NOT NULL,
			op TEXT NOT NULL,
			changed_at TEXT NOT NULL,
			tenant_id TEXT NOT NULL DEFAULT '',
			geo TEXT NOT NULL DEFAULT '',
			attempts %s NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			retry_at TEXT NOT NULL DEFAULT ''
		)`, d.dial.autoPK(), d.dial.columnType(kInt)),
		`CREATE TABLE IF NOT EXISTS ormpp_dualwrite_ids (
			tbl TEXT NOT NULL,
			tenant_id TEXT NOT NULL,
			old_id TEXT NOT NULL,
			new_id TEXT NOT NULL,
			old_state TEXT NOT NULL DEFAULT '',
			mac TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (tbl, tenant_id, old_id)
		)`,
		`CREATE TABLE IF NOT EXISTS ormpp_tenants (
			tenant_id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			status TEXT NOT NULL CHECK (status IN ('active','archived')),
			created_at TEXT NOT NULL
		)`,
		// Laufender/abgebrochener Import. Eigene Tabelle statt eines
		// weiteren Status in ormpp_tenants: der CHECK dort ließe sich auf
		// Bestandsanlagen nur durch einen Tabellenumbau erweitern.
		`CREATE TABLE IF NOT EXISTS ormpp_tenant_imports (
				tenant_id TEXT PRIMARY KEY,
				started_at TEXT NOT NULL,
				started_by TEXT NOT NULL
			)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ormpp_event_types (
			type_id %s PRIMARY KEY,
			type TEXT NOT NULL UNIQUE
		)`, d.dial.columnType(kInt)),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ormpp_checkpoints (
			consumer TEXT NOT NULL,
			geo TEXT NOT NULL,
			seq %[1]s NOT NULL,
			epoch %[1]s NOT NULL DEFAULT 0,
			model TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (consumer, geo)
		)`, d.dial.columnType(kInt)),
		`CREATE TABLE IF NOT EXISTS ormpp_geo_regions (
			name TEXT PRIMARY KEY,
			status TEXT NOT NULL CHECK (status IN ('bootstrapping','active','draining','removed')),
			placement TEXT NOT NULL DEFAULT '',
			topology_version INTEGER NOT NULL DEFAULT 1,
			created_at TEXT NOT NULL
		)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ormpp_lookup_key (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			wrapped %s NOT NULL,
			created_at TEXT NOT NULL
		)`, d.dial.columnType(kBlob)),
	}
	for _, s := range stmts {
		if err := d.execDDL(ctx, d.q(), s); err != nil {
			return fmt.Errorf("orm: Systemtabellen anlegen: %w", err)
		}
	}
	// Bestands-DBs: später dazugekommene Spalten additiv ergänzen.
	for _, c := range []struct{ table, column, ddl string }{
		{"ormpp_schema_state", "target_version", "INTEGER NOT NULL DEFAULT 0"},
		{"ormpp_schema_state", "phase", "TEXT NOT NULL DEFAULT 'idle'"},
		{"ormpp_schema_state", "unique_rules", "TEXT NOT NULL DEFAULT ''"},
		{"ormpp_instances", "format", "INTEGER NOT NULL DEFAULT 0"},
		{"ormpp_instances", "origins", "INTEGER NOT NULL DEFAULT 0"},
		{"ormpp_dualwrite_ids", "old_state", "TEXT NOT NULL DEFAULT ''"},
		{"ormpp_dualwrite_ids", "mac", "TEXT NOT NULL DEFAULT ''"},
		{"ormpp_checkpoints", "epoch", d.dial.columnType(kInt) + " NOT NULL DEFAULT 0"},
		{"ormpp_checkpoints", "model", "TEXT NOT NULL DEFAULT ''"},
		{"ormpp_dualwrite_queue", "tenant_id", "TEXT NOT NULL DEFAULT ''"},
		{"ormpp_dualwrite_queue", "geo", "TEXT NOT NULL DEFAULT ''"},
		{"ormpp_dualwrite_queue", "attempts", d.dial.columnType(kInt) + " NOT NULL DEFAULT 0"},
		{"ormpp_dualwrite_queue", "last_error", "TEXT NOT NULL DEFAULT ''"},
		{"ormpp_dualwrite_queue", "retry_at", "TEXT NOT NULL DEFAULT ''"},
	} {
		cols, err := d.dial.tableColumns(d.q(), c.table)
		if err != nil {
			return err
		}
		if slices.Contains(cols, c.column) {
			continue
		}
		if err := d.execDDL(ctx, d.q(), fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", c.table, c.column, c.ddl)); err != nil {
			return fmt.Errorf("orm: %s erweitern: %w", c.table, err)
		}
	}
	return nil
}
