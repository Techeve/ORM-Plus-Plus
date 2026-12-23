package orm

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

// Frische des Verifikations-Caches. Mehrere Instanzen teilen sich eine
// Datenbank: ein Tenant, den eine andere Instanz anlegt oder archiviert,
// muss hier binnen Sekunden ankommen.
const (
	tenantRefreshAfter = 10 * time.Second // älter: im Hintergrund neu laden
	tenantMaxAge       = 15 * time.Second // noch älter: vor der Antwort neu laden
	tenantLookupBurst  = 10               // Nachschlagen unbekannter IDs: Schub …
	tenantLookupRate   = 5                // … und Dauerrate je Sekunde (Flutschutz)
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
	cache    map[ID]string // tenant_id → status
	loadedAt time.Time     // Stand der letzten vollständigen Ladung
	gen      uint64        // zählt lokale Änderungen (verwirft überholte Ladungen)

	refreshing atomic.Bool
	lookupSem  chan struct{} // ein Nachschlagen zugleich, Nachzügler lesen den Cache

	tokenMu sync.Mutex
	tokens  float64
	tokenAt time.Time

	refreshAfter, maxAge time.Duration // Vorgaben, in Tests verkürzt
	lookups              atomic.Int64  // Einzelabfragen (Tests, Betriebssicht)
}

func newTenantRegistry(d *DB) *TenantRegistry {
	return &TenantRegistry{
		d: d, cache: map[ID]string{},
		lookupSem: make(chan struct{}, 1),
		tokens:    tenantLookupBurst, tokenAt: time.Now(),
		refreshAfter: tenantRefreshAfter, maxAge: tenantMaxAge,
	}
}

// set trägt eine lokale Statusänderung im Cache nach (status "" = entfernen).
func (t *TenantRegistry) set(id ID, status string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.gen++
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

func (t *TenantRegistry) reload(ctx context.Context) error {
	t.mu.RLock()
	gen := t.gen
	t.mu.RUnlock()
	// Lese-Pool, auch mitten in einer Transaktion: die hält unter SQLite die
	// einzige Schreibverbindung. Das Register gilt im festgeschriebenen Stand.
	rows, err := t.d.qr().QueryContext(ctx, `SELECT t.tenant_id,
			CASE WHEN i.tenant_id IS NULL THEN t.status ELSE 'importing' END
		FROM ormpp_tenants t LEFT JOIN ormpp_tenant_imports i ON i.tenant_id = t.tenant_id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	fresh := map[ID]string{}
	for rows.Next() {
		var id ID
		var status string
		if err := rows.Scan(&id, &status); err != nil {
			return err
		}
		fresh[id] = status
	}
	if err := rows.Err(); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.gen != gen {
		// Eine lokale Änderung ist dazwischengekommen; die Ladung kann sie
		// überholt haben. Der Cache bleibt, der nächste Zugriff lädt neu.
		return nil
	}
	t.cache, t.loadedAt = fresh, time.Now()
	return nil
}

// refreshAsync lädt das Register im Hintergrund neu, höchstens eine Ladung
// zugleich. Scheitert sie, setzt tenantMaxAge die Grenze.
func (t *TenantRegistry) refreshAsync() {
	if !t.refreshing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer t.refreshing.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = t.reload(ctx)
	}()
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
		if err := t.reload(ctx); err != nil {
			return fmt.Errorf("orm: Tenant-Register veraltet und nicht ladbar: %w", err)
		}
		status, _ = t.cached(tenant)
	case age > t.refreshAfter:
		t.refreshAsync()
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
// Fluten erfundener IDs von der Datenbank fern; gedrosselt gilt der Cache.
// Gelesen wird wie in reload über den Lese-Pool.
func (t *TenantRegistry) lookup(ctx context.Context, tenant ID, cached string) (string, error) {
	if !t.takeLookupToken() {
		return cached, nil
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
	var status string
	err := t.d.qr().QueryRowContext(ctx, `SELECT CASE WHEN i.tenant_id IS NULL THEN t.status ELSE 'importing' END
		FROM ormpp_tenants t LEFT JOIN ormpp_tenant_imports i ON i.tenant_id = t.tenant_id
		WHERE t.tenant_id = ?`, tenant.String()).Scan(&status)
	switch err {
	case nil:
		t.mu.Lock()
		t.cache[tenant] = status
		t.mu.Unlock()
		return status, nil
	case sql.ErrNoRows:
		return "", nil
	default:
		return "", fmt.Errorf("orm: Tenant %s nachschlagen: %w", tenant, err)
	}
}

func (t *TenantRegistry) takeLookupToken() bool {
	t.tokenMu.Lock()
	defer t.tokenMu.Unlock()
	now := time.Now()
	t.tokens = min(tenantLookupBurst, t.tokens+now.Sub(t.tokenAt).Seconds()*tenantLookupRate)
	t.tokenAt = now
	if t.tokens < 1 {
		return false
	}
	t.tokens--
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

// Export schreibt den vollständigen Datenauszug eines Tenants als JSON
// Lines: eine Kopfzeile, dann je Zeile ein Datensatz — alle tenant-
// gebundenen Modelle, bei ES-Modellen zusätzlich Events (als CloudEvents,
// inkl. Archiv) und Snapshots. Verschlüsselte Felder werden entschlüsselt
// (DSGVO-Auskunft). Auch archivierte Tenants sind exportierbar.
func (t *TenantRegistry) Export(ctx context.Context, id ID, w io.Writer) error {
	d := t.d
	if !d.migrated {
		return fmt.Errorf("orm: Migrate muss vor Export laufen")
	}
	info, err := t.Get(ctx, id)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(w)
	// Schemastand in die Kopfzeile: ohne ihn kann ein Import nicht wissen,
	// von welchem Stand der Strom kommt (Zusatzfelder, alte Leser ignorieren
	// sie). Modelle topologisch sortiert (Referenzziele zuerst), damit der
	// Strom in seiner eigenen Reihenfolge importierbar ist.
	if err := enc.Encode(map[string]any{
		"type": "tenant", "data": info,
		"schema_version": d.schemaVersion,
		"models":         d.reg.checksum(),
		"exported_at":    nowUTC().Format(timeFormat),
	}); err != nil {
		return err
	}
	ordered, err := d.reg.sortedByDeps()
	if err != nil {
		return err
	}
	// Ein gemeinsamer Lesestand für alle Tabellen: sonst enthielte der Auszug
	// eine Zeile, deren Referenzziel erst nach dessen Tabelle entstand.
	q, done, err := d.readSnapshot(ctx)
	if err != nil {
		return err
	}
	defer done()
	for _, m := range ordered {
		if !m.tenanted() {
			continue
		}
		if err := d.exportRows(ctx, q, enc, m, id); err != nil {
			return err
		}
		if m.kind == kindEventSourced {
			if err := d.exportEvents(ctx, q, enc, m, id); err != nil {
				return err
			}
			if err := d.exportSnapshots(ctx, q, enc, m, id); err != nil {
				return err
			}
		}
	}
	// Schlusszeile: ohne sie ist ein abgeschnittener Strom von einem
	// vollständigen nicht zu unterscheiden — ein halb geschriebener
	// Sicherungspunkt sähe beim Zurückspielen aus wie ein ganzer.
	return enc.Encode(map[string]any{"type": "end"})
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
		} else if hidden := hiddenFields(m, inst.Elem()); len(hidden) > 0 {
			rec["hidden"] = hidden
		}
		if err := enc.Encode(rec); err != nil {
			return err
		}
	}
	return rows.Err()
}

// hiddenFields sammelt die Felder mit json:"-". Der Tag steuert die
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

// exportEvents schreibt den Event-Strom (Hot + Archiv) als CloudEvents-JSON.
func (d *DB) exportEvents(ctx context.Context, q queryer, enc *json.Encoder, m *model, tenant ID) error {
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
		ce := d.cloudEvent(m, r)
		var data any = ce.Data
		if json.Valid(ce.Data) {
			data = json.RawMessage(ce.Data)
		}
		// CloudEvents-1.0-JSON-Format (Attribute kleingeschrieben).
		if err := enc.Encode(map[string]any{"type": "event", "model": m.name, "data": map[string]any{
			"specversion": ce.SpecVersion, "id": ce.ID, "source": ce.Source, "type": ce.Type,
			"subject": ce.Subject, "time": ce.Time, "datacontenttype": ce.DataContentType,
			"data": data, "tenant": ce.Tenant.String(), "geo": ce.Geo,
			"sequence": ce.Sequence, "aggregateseq": ce.AggregateSeq,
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
		var st any = state
		if json.Valid(state) {
			st = json.RawMessage(state)
		}
		if err := enc.Encode(map[string]any{"type": "snapshot", "model": m.name, "data": map[string]any{
			"aggregate_id": aggID, "aggregate_seq": seq, "taken_at": taken, "state": st,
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
