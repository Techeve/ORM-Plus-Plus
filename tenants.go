package orm

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Frische des Verifikations-Caches. Mehrere Instanzen teilen sich eine
// Datenbank: ein Tenant, den eine andere Instanz anlegt oder archiviert,
// muss hier binnen Sekunden ankommen.
const (
	tenantRefreshAfter = 10 * time.Second // älter: im Hintergrund neu laden
	tenantMaxAge       = 15 * time.Second // noch älter: vor der Antwort neu laden
	tenantLookupBurst  = 10               // Nachschlagen unbekannter IDs: Schub …
	tenantLookupRate   = 5                // … und Dauerrate je Sekunde (Flutschutz)
	// So lange gilt eine unbekannte ID ohne neue Abfrage als unbekannt, und so alt
	// darf der Cache bei leerem Budget höchstens sein.
	tenantRecheck = time.Second
	tenantAbsent  = 1024 // höchstens so viele unbekannte IDs werden gemerkt
)

// TenantInfo beschreibt einen Tenant im eingebauten Register.
type TenantInfo struct {
	ID        ID
	Name      string
	Status    string // "active" | "archived" | "importing" (Import läuft oder brach ab)
	CreatedAt time.Time
}

// TenantRegistry ist das eingebaute Tenant-Register (ormpp_tenants).
// Jeder Insert wird gegen dieses Register verifiziert (ErrUnknownTenant).
//
// Der Cache wird bei jeder Änderung dieser Instanz nachgezogen, kennt
// unbekannte IDs per Einzelabfrage (einmal nachschlagen, gedrosselt) und
// altert: Statusänderungen anderer Instanzen — etwa ein archivierter Tenant —
// greifen nach spätestens tenantMaxAge.
type TenantRegistry struct {
	d *DB

	mu       sync.RWMutex
	cache    map[ID]string    // tenant_id → status
	absent   map[ID]time.Time // eben vergeblich nachgeschlagene IDs
	loadedAt time.Time        // Beginn der letzten vollständigen Ladung
	gen      uint64           // zählt lokale Änderungen
	changed  map[ID]uint64    // gen der letzten lokalen Änderung je Tenant
	loading  *registryLoad    // laufende Ladung, höchstens eine

	lookupSem chan struct{} // ein Nachschlagen zugleich, Nachzügler lesen den Cache
	claims    sync.Map      // Tenants mit laufendem Import oder Purge

	tokenMu           sync.Mutex
	unknown, inactive tokenBucket // Budget fürs Nachschlagen unbekannter und inaktiver Tenants

	refreshAfter, maxAge time.Duration // Vorgaben, in Tests verkürzt
	recheck              time.Duration // Vorgabe tenantRecheck, in Tests verkürzt
	lookups              atomic.Int64  // Einzelabfragen (Tests, Betriebssicht)
	afterRead            func()        // Testhaken: nach jedem Lesen aus dem Register
}

func newTenantRegistry(d *DB) *TenantRegistry {
	return &TenantRegistry{
		d: d, cache: map[ID]string{}, changed: map[ID]uint64{},
		lookupSem: make(chan struct{}, 1),
		unknown:   newTokenBucket(), inactive: newTokenBucket(),
		refreshAfter: tenantRefreshAfter, maxAge: tenantMaxAge, recheck: tenantRecheck,
	}
}

// set trägt eine lokale Statusänderung im Cache nach (status "" = entfernen).
func (t *TenantRegistry) set(id ID, status string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.gen++
	t.changed[id] = t.gen
	delete(t.absent, id)
	if status == "" {
		delete(t.cache, id)
		return
	}
	t.cache[id] = status
}

// bootstrap legt den SingleTenant an und lädt den Verifikations-Cache.
func (t *TenantRegistry) bootstrap(ctx context.Context) error {
	_, err := t.d.q().ExecContext(ctx, `
		INSERT INTO ormpp_tenants (tenant_id, name, status, created_at)
		VALUES (?, 'single', 'active', ?) ON CONFLICT (tenant_id) DO NOTHING`,
		SingleTenant.String(), time.Now().UTC().Format(timeFormat))
	if err != nil {
		return fmt.Errorf("orm: SingleTenant anlegen: %w", err)
	}
	return t.reload(ctx)
}

// tenantSelect liefert Tenant-Zeilen samt abgeleitetem Status: ein
// laufender oder abgebrochener Import überschreibt ihn mit "importing".
const tenantSelect = `SELECT t.tenant_id, t.name,
		CASE WHEN i.tenant_id IS NULL THEN t.status ELSE 'importing' END, t.created_at
	FROM ormpp_tenants t LEFT JOIN ormpp_tenant_imports i ON i.tenant_id = t.tenant_id`

func (t *TenantRegistry) generation() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.gen
}

func (t *TenantRegistry) reload(ctx context.Context) error {
	since, start := t.generation(), time.Now()
	fresh, err := t.readStatuses(ctx)
	if err != nil {
		return err
	}
	if t.afterRead != nil {
		t.afterRead()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.keepNewer(fresh, since)
	t.cache, t.loadedAt = fresh, start
	return nil
}

// q liest das Register, auch mitten in einer Transaktion: nie über deren Pool.
// Es gilt im festgeschriebenen Stand.
func (t *TenantRegistry) q() queryer {
	if t.d.sqlReg != nil {
		return dialq{q: failover{autocommit{t.d.sqlReg}}, dial: t.d.dial}
	}
	return t.d.qr()
}

func (t *TenantRegistry) readStatuses(ctx context.Context) (map[ID]string, error) {
	rows, err := t.q().QueryContext(ctx, `SELECT t.tenant_id,
			CASE WHEN i.tenant_id IS NULL THEN t.status ELSE 'importing' END
		FROM ormpp_tenants t LEFT JOIN ormpp_tenant_imports i ON i.tenant_id = t.tenant_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	statuses := map[ID]string{}
	for rows.Next() {
		var id ID
		var status string
		if err := rows.Scan(&id, &status); err != nil {
			return nil, err
		}
		statuses[id] = status
	}
	return statuses, rows.Err()
}

// keepNewer übernimmt in fresh, was sich seit dem Stand since lokal geändert hat.
func (t *TenantRegistry) keepNewer(fresh map[ID]string, since uint64) {
	for id, at := range t.changed {
		if at <= since {
			continue
		}
		if status, ok := t.cache[id]; ok {
			fresh[id] = status
		} else {
			delete(fresh, id)
		}
	}
}

// registryLoad ist eine laufende Ladung, auf die mehrere Aufrufer warten.
type registryLoad struct {
	started time.Time
	done    chan struct{}
	err     error
}

// startLoad stößt eine Ladung an oder liefert die laufende. Scheitert eine
// Ladung im Hintergrund, setzt tenantMaxAge die Grenze.
func (t *TenantRegistry) startLoad() *registryLoad {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.loading == nil {
		t.loading = &registryLoad{started: time.Now(), done: make(chan struct{})}
		go t.runLoad(t.loading)
	}
	return t.loading
}

func (t *TenantRegistry) runLoad(load *registryLoad) {
	// Eigener Context: der Abbruch eines Wartenden träfe sonst alle.
	ctx, cancel := context.WithTimeout(context.Background(), tenantMaxAge)
	defer cancel()
	load.err = t.reload(ctx)
	t.mu.Lock()
	t.loading = nil
	t.mu.Unlock()
	close(load.done)
}

// loadSince wartet auf eine Ladung, die frühestens bei earliest begonnen hat.
func (t *TenantRegistry) loadSince(ctx context.Context, earliest time.Time) error {
	for {
		load := t.startLoad()
		select {
		case <-load.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if load.err != nil || !load.started.Before(earliest) {
			return load.err
		}
	}
}

func (t *TenantRegistry) cached(tenant ID) (status string, age time.Duration) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.cache[tenant], time.Since(t.loadedAt)
}

// verify prüft eine Tenant-ID gegen den Cache (Insert-Verifikation).
// Fail-closed: was weder der Cache noch ein Nachschlagen als aktiv
// ausweist, ist unbekannt.
func (t *TenantRegistry) verify(ctx context.Context, tenant ID) error {
	status, age := t.cached(tenant)
	switch {
	case age > t.maxAge:
		// Veraltet (Hintergrundladung blieb aus): nicht auf Altem entscheiden.
		if err := t.loadSince(ctx, time.Now().Add(-t.maxAge)); err != nil {
			return fmt.Errorf("orm: Tenant-Register veraltet und nicht ladbar: %w", err)
		}
		status, _ = t.cached(tenant)
	case age > t.refreshAfter:
		t.startLoad()
	}
	if status != "active" {
		var err error
		if status, err = t.lookup(ctx, tenant, status); err != nil {
			return err
		}
	}
	switch {
	case status == "active", status == "archived" && isFinishing(ctx):
		return nil
	case status == "importing":
		// Ein abgebrochener Import lässt den Status stehen: der Tenant ist
		// erkennbar unvollständig statt still halb gefüllt.
		return fmt.Errorf("%w: %s", ErrImportIncomplete, tenant)
	default:
		return fmt.Errorf("%w: %s", ErrUnknownTenant, tenant)
	}
}

// lookup fragt den Status eines nicht aktiven (oder unbekannten) Tenants
// einmal in der Datenbank nach: ein auf einer anderen Instanz angelegter
// oder fertig importierter Tenant ist sofort nutzbar. Die Drosselung hält
// Fluten erfundener IDs von der Datenbank fern; gedrosselt gilt ein höchstens
// tenantRecheck alter Cache. Gelesen wird wie in reload über q.
func (t *TenantRegistry) lookup(ctx context.Context, tenant ID, cached string) (string, error) {
	if cached == "" && t.knownAbsent(tenant) {
		return "", nil
	}
	if !t.takeLookupToken(cached) {
		return t.recentStatus(ctx, tenant)
	}
	select {
	case t.lookupSem <- struct{}{}:
		defer func() { <-t.lookupSem }()
	case <-ctx.Done():
		return "", ctx.Err()
	}
	// Ein Vorgänger hat den Tenant womöglich gerade geladen.
	if status, _ := t.cached(tenant); status == "active" {
		return status, nil
	}
	t.lookups.Add(1)
	since := t.generation()
	var status string
	err := t.q().QueryRowContext(ctx, `SELECT CASE WHEN i.tenant_id IS NULL THEN t.status ELSE 'importing' END
		FROM ormpp_tenants t LEFT JOIN ormpp_tenant_imports i ON i.tenant_id = t.tenant_id
		WHERE t.tenant_id = ?`, tenant.String()).Scan(&status)
	if t.afterRead != nil {
		t.afterRead()
	}
	if err != nil && err != sql.ErrNoRows {
		return "", fmt.Errorf("orm: Tenant %s nachschlagen: %w", tenant, err)
	}
	return t.remember(tenant, status, since), nil
}

// remember trägt einen gelesenen Status ein, außer eine lokale Änderung ist neuer.
func (t *TenantRegistry) remember(tenant ID, status string, since uint64) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.changed[tenant] > since {
		return t.cache[tenant]
	}
	if status != "" {
		t.cache[tenant] = status
		return status
	}
	if t.absent == nil || len(t.absent) >= tenantAbsent {
		t.absent = map[ID]time.Time{}
	}
	t.absent[tenant] = time.Now()
	return status
}

// knownAbsent: Die ID gab es eben nicht.
func (t *TenantRegistry) knownAbsent(tenant ID) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return time.Since(t.absent[tenant]) < t.recheck
}

// recentStatus antwortet ohne Einzelabfrage, aber nie aus einem älteren Stand
// als tenantRecheck: Eine Flut fremder IDs sperrt so keinen neuen Tenant aus.
func (t *TenantRegistry) recentStatus(ctx context.Context, tenant ID) (string, error) {
	if _, age := t.cached(tenant); age > t.recheck {
		if err := t.loadSince(ctx, time.Now().Add(-t.recheck)); err != nil {
			return "", fmt.Errorf("orm: Tenant-Register nicht ladbar: %w", err)
		}
	}
	status, _ := t.cached(tenant)
	return status, nil
}

// takeLookupToken: Bekannte, aber inaktive Tenants haben ein eigenes Budget,
// sonst sperrten ihre Schreibversuche neue Tenants aus.
func (t *TenantRegistry) takeLookupToken(cached string) bool {
	t.tokenMu.Lock()
	defer t.tokenMu.Unlock()
	if cached != "" {
		return t.inactive.take()
	}
	return t.unknown.take()
}

type tokenBucket struct {
	tokens float64
	at     time.Time
}

func newTokenBucket() tokenBucket {
	return tokenBucket{tokens: tenantLookupBurst, at: time.Now()}
}

func (b *tokenBucket) take() bool {
	now := time.Now()
	b.tokens = min(tenantLookupBurst, b.tokens+now.Sub(b.at).Seconds()*tenantLookupRate)
	b.at = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// Create legt einen neuen Tenant an.
func (t *TenantRegistry) Create(ctx context.Context, info TenantInfo) (TenantInfo, error) {
	if info.ID.IsZero() {
		info.ID = NewID()
	}
	info.Status = "active"
	info.CreatedAt = time.Now().UTC()
	_, err := t.d.q().ExecContext(ctx, `
		INSERT INTO ormpp_tenants (tenant_id, name, status, created_at) VALUES (?, ?, ?, ?)`,
		info.ID.String(), info.Name, info.Status, info.CreatedAt.Format(timeFormat))
	if err != nil {
		return TenantInfo{}, fmt.Errorf("orm: Tenant anlegen: %w", err)
	}
	t.set(info.ID, "active")
	return info, nil
}

// Get liest einen Tenant.
func (t *TenantRegistry) Get(ctx context.Context, id ID) (TenantInfo, error) {
	row := t.d.q().QueryRowContext(ctx, tenantSelect+` WHERE t.tenant_id = ?`, id.String())
	return scanTenant(row)
}

// List liefert alle Tenants.
func (t *TenantRegistry) List(ctx context.Context) ([]TenantInfo, error) {
	rows, err := t.d.q().QueryContext(ctx, tenantSelect+` ORDER BY t.created_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TenantInfo
	for rows.Next() {
		info, err := scanTenant(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, info)
	}
	return out, rows.Err()
}

// Archive archiviert einen Tenant: neue Schreibvorgänge werden blockiert,
// Bestandsdaten bleiben lesbar. Kein Hard-Delete.
func (t *TenantRegistry) Archive(ctx context.Context, id ID) error {
	res, err := t.d.q().ExecContext(ctx,
		`UPDATE ormpp_tenants SET status = 'archived' WHERE tenant_id = ?`, id.String())
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	t.set(id, "archived")
	return nil
}

// Activate hebt Archive auf: der Tenant nimmt wieder Schreibvorgänge an, seine
// Daten bleiben, wie sie sind. Ein aktiver Tenant bleibt aktiv. Nach einem
// abgebrochenen Import ist der Tenant unvollständig (ErrImportIncomplete); läuft
// gerade ein Import, Purge oder MoveTenant, kommt ErrTenantBusy.
func (t *TenantRegistry) Activate(ctx context.Context, id ID) error {
	ctx, release, err := t.claimTenant(ctx, id)
	if err != nil {
		return err
	}
	defer release()
	info, err := t.Get(ctx, id)
	if err != nil {
		return err
	}
	if info.Status == "importing" {
		return fmt.Errorf("%w: %s", ErrImportIncomplete, id)
	}
	if err := setTenantStatus(ctx, t.d.q(), id, "active"); err != nil {
		return err
	}
	t.set(id, "active")
	return nil
}

// Export schreibt den vollständigen Datenauszug eines Tenants als JSON
// Lines: eine Kopfzeile, dann je Zeile ein Datensatz — alle tenant-
// gebundenen Modelle, bei ES-Modellen zusätzlich Events (als CloudEvents,
// inkl. Archiv) und Snapshots. Verschlüsselte Felder werden entschlüsselt
// (DSGVO-Auskunft). Auch archivierte Tenants sind exportierbar.
//
// Die Schlusszeile unterschreibt den Auszug mit dem Schlüssel von Integrity,
// sonst dem von Encryption; Import prüft das. Ohne Schlüssel bleibt sie leer.
func (t *TenantRegistry) Export(ctx context.Context, id ID, w io.Writer) error {
	d := t.d
	if !d.migrated {
		return fmt.Errorf("orm: Migrate muss vor Export laufen")
	}
	layout, err := d.tableIDs(ctx)
	if err != nil {
		return err
	}
	// Ein gemeinsamer Lesestand für alle Tabellen: sonst enthielte der Auszug
	// eine Zeile, deren Referenzziel erst nach dessen Tabelle entstand.
	q, done, err := d.exportSnapshot(ctx)
	if err != nil {
		return err
	}
	defer done()
	info, err := scanTenant(q.QueryRowContext(ctx, tenantSelect+` WHERE t.tenant_id = ?`, id.String()))
	if err != nil {
		return err
	}
	// Ein halber Bestand sähe im Strom aus wie eine vollständige Sicherung.
	if info.Status == "importing" {
		return fmt.Errorf("%w: %s", ErrImportIncomplete, id)
	}
	signer, err := d.exportSigner()
	if err != nil {
		return err
	}
	digest := sha256.New()
	enc := json.NewEncoder(io.MultiWriter(w, digest))
	if err := d.writeExportHeader(enc, info); err != nil {
		return err
	}
	// Referenzziele zuerst, damit der Strom in seiner eigenen Reihenfolge importierbar ist.
	ordered, err := d.reg.sortedByDeps()
	if err != nil {
		return err
	}
	events := 0 // nummeriert je Auszug: der Zähler der Region verriete die Last anderer Tenants
	for _, m := range ordered {
		if !m.tenanted() {
			continue
		}
		if err := d.exportRows(ctx, q, enc, m, id); err != nil {
			return err
		}
		if m.kind == kindEventSourced {
			if err := d.exportEvents(ctx, q, enc, m, id, &events); err != nil {
				return err
			}
			if err := d.exportSnapshots(ctx, q, enc, m, id); err != nil {
				return err
			}
		}
	}
	if err := d.sameTables(ctx, layout); err != nil {
		return err
	}
	// Schlusszeile: ohne sie ist ein abgeschnittener Strom von einem
	// vollständigen nicht zu unterscheiden — ein halb geschriebener
	// Sicherungspunkt sähe beim Zurückspielen aus wie ein ganzer.
	return enc.Encode(exportEnd{Type: "end", exportSeal: signer.seal(id, digest.Sum(nil))})
}

// exportSnapshot öffnet den Lesestand des Exports. Kennt eine Verbindung auf
// YugabyteDB eine Schemaänderung noch nicht, zeigt es der erste Zugriff auf die
// Tabelle. Er kommt deshalb hier: Noch ist nichts geschrieben, und der
// Lesestand lässt sich neu öffnen.
func (d *DB) exportSnapshot(ctx context.Context) (q queryer, done func(), err error) {
	err = retryConflicts(ctx, func() error {
		if q, done, err = d.readSnapshot(ctx); err != nil || d.dial.name() != "yugabyte" {
			return err
		}
		if err = d.touchTenantTables(ctx, q); err != nil {
			done()
		}
		return err
	})
	return q, done, err
}

// touchTenantTables sucht in jeder Tabelle einen Schlüssel, den es nicht gibt:
// Das erreicht alle Partitionen und liest keine Zeile.
func (d *DB) touchTenantTables(ctx context.Context, q queryer) error {
	for _, m := range d.reg.ordered {
		if !m.tenanted() {
			continue
		}
		keys := map[string]string{m.table: m.pkColumn()}
		if m.kind == kindEventSourced {
			for _, table := range []string{esEventsTable(m), esArchiveTable(m), esSnapsTable(m)} {
				keys[table] = "aggregate_id"
			}
		}
		for table, key := range keys {
			if _, err := q.ExecContext(ctx, fmt.Sprintf(`SELECT 1 FROM %q WHERE %q = ?`, table, key), NewID().String()); err != nil {
				return err
			}
		}
	}
	return nil
}

// writeExportHeader trägt den Schemastand in die Kopfzeile ein: ohne ihn kann
// ein Import nicht wissen, von welchem Stand der Strom kommt (Zusatzfelder,
// alte Leser ignorieren sie).
func (d *DB) writeExportHeader(enc *json.Encoder, info TenantInfo) error {
	return enc.Encode(map[string]any{
		"type": "tenant", "data": info,
		"schema_version": d.schemaVersion,
		"models":         d.reg.checksum(),
		"exported_at":    nowUTC().Format(timeFormat),
	})
}

// exportRows schreibt die Zeilen eines Models (CRUD oder ES-Read-Model).
func (d *DB) exportRows(ctx context.Context, q queryer, enc *json.Encoder, m *model, tenant ID) error {
	query := fmt.Sprintf("SELECT %s FROM %q WHERE tenant_id = ? ORDER BY %q",
		selectList(m), m.table, m.pkColumn())
	rows, err := q.QueryContext(ctx, query, tenant.String())
	if err != nil {
		return err
	}
	defer rows.Close()
	n := m.selectWidth()
	es := m.kind == kindEventSourced
	for rows.Next() {
		raws := make([]any, n)
		ptrs := make([]any, n)
		for i := range raws {
			ptrs[i] = &raws[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		if err := d.checkRead(m, tenant, raws); err != nil {
			return err
		}
		inst := reflect.New(m.goType)
		cell := m.rawCell(tenant, raws)
		for i, f := range m.fields {
			if err := decodeField(d, f, cell, inst.Elem().FieldByIndex(f.index), raws[i]); err != nil {
				return err
			}
		}
		rec := map[string]any{"type": "row", "model": m.name, "data": inst.Interface()}
		if es {
			var aggID ID
			if err := aggID.Scan(raws[len(m.fields)]); err != nil {
				return err
			}
			seq, _ := rawInt(raws[len(m.fields)+1])
			rec["id"] = aggID.String()
			rec["aggregate_seq"] = seq
		}
		if hidden := hiddenFields(m, inst.Elem()); len(hidden) > 0 {
			rec["hidden"] = hidden
		}
		if texts := brokenTexts(m, inst.Elem()); len(texts) > 0 {
			rec["bytes"] = texts
		}
		if err := enc.Encode(rec); err != nil {
			return err
		}
	}
	return rows.Err()
}

// hiddenFields sammelt die Felder, die JSON auslässt. Tags steuern die
// JSON-Ausgabe der App; eine Sicherung ohne diese Felder wäre unvollständig.
func hiddenFields(m *model, rv reflect.Value) map[string]any {
	hidden := map[string]any{}
	for _, f := range m.fields {
		if f.jsonSkip {
			hidden[f.name] = rv.FieldByIndex(f.index).Interface()
		}
	}
	return hidden
}

// brokenTexts sammelt die String-Felder ohne gültiges UTF-8: JSON ersetzte ihre Bytes still.
func brokenTexts(m *model, rv reflect.Value) map[string][]byte {
	texts := map[string][]byte{}
	for _, f := range m.fields {
		v := reflect.Indirect(rv.FieldByIndex(f.index))
		if !f.json && v.Kind() == reflect.String && !utf8.ValidString(v.String()) {
			texts[f.name] = []byte(v.String())
		}
	}
	return texts
}

// exportEvents schreibt den Event-Strom (Hot + Archiv) als CloudEvents-JSON.
func (d *DB) exportEvents(ctx context.Context, q queryer, enc *json.Encoder, m *model, tenant ID, count *int) error {
	query := fmt.Sprintf(`SELECT %s FROM %s WHERE tenant_id = ? ORDER BY aggregate_id, aggregate_seq`,
		esEventSelect(m), esEventsFrom(m, true))
	rows, err := q.QueryContext(ctx, query, tenant.String())
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		r, err := scanEventRow(m, rows)
		if err != nil {
			return err
		}
		ce, err := d.readEvent(ctx, q, m, r)
		if err != nil {
			return err
		}
		var data any = ce.Data
		if json.Valid(ce.Data) {
			data = json.RawMessage(ce.Data)
		}
		*count++
		// CloudEvents-1.0-JSON-Format (Attribute kleingeschrieben).
		if err := enc.Encode(map[string]any{"type": "event", "model": m.name, "data": map[string]any{
			"specversion": ce.SpecVersion, "id": ce.ID, "source": ce.Source, "type": ce.Type,
			"subject": ce.Subject, "time": ce.Time, "datacontenttype": ce.DataContentType,
			"data": data, "tenant": ce.Tenant.String(), "geo": ce.Geo,
			"sequence": *count, "aggregateseq": ce.AggregateSeq,
		}}); err != nil {
			return err
		}
	}
	return rows.Err()
}

// exportSnapshots schreibt die Snapshots eines ES-Models.
func (d *DB) exportSnapshots(ctx context.Context, q queryer, enc *json.Encoder, m *model, tenant ID) error {
	query := fmt.Sprintf(`SELECT aggregate_id, aggregate_seq, taken_at, state FROM %q
		WHERE tenant_id = ? ORDER BY aggregate_id, aggregate_seq`, esSnapsTable(m))
	rows, err := q.QueryContext(ctx, query, tenant.String())
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var aggID, taken string
		var seq int64
		var state []byte
		if err := rows.Scan(&aggID, &seq, &taken, &state); err != nil {
			return err
		}
		// Binäre Zustände stehen gekennzeichnet als Base64 im eigenen Feld.
		field, st := "state_base64", any(state)
		if json.Valid(state) {
			field, st = "state", json.RawMessage(state)
		}
		if err := enc.Encode(map[string]any{"type": "snapshot", "model": m.name, "data": map[string]any{
			"aggregate_id": aggID, "aggregate_seq": seq, "taken_at": taken, field: st,
		}}); err != nil {
			return err
		}
	}
	return rows.Err()
}

// Purge löscht ALLE Daten eines Tenants physisch — über alle tenant-
// gebundenen Tabellen, Event-Logs, Archive und Snapshots hinweg, inklusive
// der Alt-Tabellen einer laufenden Migration und der Tenant-Zeile selbst
// (Recht auf Vergessenwerden). Zweistufig: der Tenant muss archiviert sein
// (sonst ErrTenantNotArchived); der Vorgang läuft atomar und wird in
// ormpp_schema_history auditiert.
func (t *TenantRegistry) Purge(ctx context.Context, id ID) error {
	d := t.d
	if !d.migrated {
		return fmt.Errorf("orm: Migrate muss vor Purge laufen")
	}
	ctx, release, err := t.claimTenant(ctx, id)
	if err != nil {
		return err
	}
	defer release()
	info, err := t.Get(ctx, id)
	if err != nil {
		return err
	}
	if info.Status != "archived" {
		return ErrTenantNotArchived
	}
	tid := id.String()

	err = d.Tx(ctx, func(tx Tx) error {
		// Löschreihenfolge: Abhängige vor Zielen (FK-sicher).
		if err := d.deleteTenantData(ctx, tx, id); err != nil {
			return err
		}
		if _, err := tx.q().ExecContext(ctx,
			`DELETE FROM ormpp_tenant_imports WHERE tenant_id = ?`, tid); err != nil {
			return err
		}
		// Audit-Eintrag, dann die Tenant-Zeile selbst (Name ist personenbezogen).
		if _, err := tx.q().ExecContext(ctx, `
			INSERT INTO ormpp_schema_history (version, phase_from, phase_to, applied_at, applied_by)
			VALUES (0, 'tenant-purge', ?, ?, ?)`,
			tid, nowUTC().Format(timeFormat), d.instanceID.String()); err != nil {
			return err
		}
		_, err := tx.q().ExecContext(ctx, `DELETE FROM ormpp_tenants WHERE tenant_id = ?`, tid)
		return err
	})
	if err != nil {
		return err
	}
	t.set(id, "")
	return nil
}

type rowScanner interface{ Scan(dest ...any) error }

func scanTenant(r rowScanner) (TenantInfo, error) {
	var info TenantInfo
	var created string
	if err := r.Scan(&info.ID, &info.Name, &info.Status, &created); err != nil {
		if err == sql.ErrNoRows {
			return TenantInfo{}, ErrNotFound
		}
		return TenantInfo{}, err
	}
	ts, err := time.Parse(time.RFC3339Nano, created)
	if err != nil {
		return TenantInfo{}, err
	}
	info.CreatedAt = ts
	return info, nil
}
