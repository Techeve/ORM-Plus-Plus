package orm

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// instanceTTL: Instanzen ohne Heartbeat länger als dies gelten als beendet.
const instanceTTL = 60 * time.Second

// heartbeatEvery: Abstand zwischen zwei Heartbeats der Instanz.
const heartbeatEvery = 5 * time.Second

// Aufräumen des Instanzregisters: jeder Prozessstart legt eine Zeile an,
// beendete Instanzen (kill, Absturz) melden sich nie ab. Zeilen ohne
// Herzschlag seit instanceRetention fliegen in begrenzten Stapeln raus —
// weit jenseits instanceTTL, damit keine lebende oder nur kurz verstummte
// Instanz betroffen ist. Leases hängen nicht an den Zeilen.
const (
	instanceRetention  = time.Hour
	instancePruneBatch = 500
	instancePruneEvery = 10 * time.Minute
)

// pruneInstances entfernt abgelaufene Instanzzeilen; höchstens 20 Stapel je
// Aufruf, den Rest holt der nächste.
func (d *DB) pruneInstances(ctx context.Context) error {
	for range 20 {
		n, err := d.pruneInstancesBatch(ctx)
		if err != nil || n < instancePruneBatch {
			return err
		}
	}
	return nil
}

func (d *DB) pruneInstancesBatch(ctx context.Context) (int, error) {
	cutoff := nowUTC().Add(-instanceRetention).Format(timeFormat)
	res, err := d.q().ExecContext(ctx, fmt.Sprintf(`
		DELETE FROM ormpp_instances WHERE instance_id IN (
			SELECT instance_id FROM ormpp_instances
			WHERE last_heartbeat < ? AND instance_id <> ? LIMIT %d)`, instancePruneBatch),
		cutoff, d.instanceID.String())
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	return int(n), err
}

// Was eine Instanz verträgt und mit gespeicherten Werten kann. Andere richten sich danach,
// solange sie im Register steht; ältere Bibliotheksstände melden 0.
const (
	formatFixedTime   = 1 // schreibt Zeiten mit fester Breite
	formatReadsBound  = 2 // liest gebundenen Ciphertext
	formatWritesBound = 3 // schreibt ihn auch
	formatRepeatsRead = 4 // wiederholt Abfragen, die der Index-Tausch einer anderen abbricht

	formatReadsLookupKey  = 5 // sucht in beiden Suchwert-Formaten, schreibt das alte
	formatWritesLookupKey = 6 // schreibt das mit eigenem Indexschlüssel

	currentFormat = formatWritesLookupKey
)

// registerInstance trägt diese Instanz ins Instanzregister ein bzw.
// aktualisiert ihre Schema-Version und den Heartbeat.
func (d *DB) registerInstance(ctx context.Context) error {
	now := nowUTC().Format(timeFormat)
	_, err := d.q().ExecContext(ctx, `
		INSERT INTO ormpp_instances (instance_id, hostname, geo, migration_role, app_version, schema_version, started_at, last_heartbeat, format, origins)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
		ON CONFLICT (instance_id) DO UPDATE SET
			schema_version = excluded.schema_version,
			app_version = excluded.app_version,
			format = excluded.format,
			last_heartbeat = excluded.last_heartbeat`,
		d.instanceID.String(), d.hostname, d.opts.instanceGeo, int(d.opts.migrationRole),
		d.opts.appVersion, d.schemaVersion, now, now, d.format.Load())
	if err != nil {
		return fmt.Errorf("orm: Instanz registrieren: %w", err)
	}
	// Aufräumen ist Pflege, kein Startbedingung: ein Fehler hält den Start nicht auf.
	_ = d.pruneInstances(ctx)
	return nil
}

// startHeartbeat läuft auch ohne StartWorkers: andere Instanzen richten sich
// danach, ob diese noch lebt und welche Formate sie versteht.
func (d *DB) startHeartbeat() {
	if d.beatCancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	d.beatCancel = cancel
	d.beatWG.Add(1)
	go d.heartbeatLoop(ctx)
	d.startRewrap(ctx)
}

// heartbeat aktualisiert den Lebenszeichen-Stempel dieser Instanz und passt ihr
// Format an die anderen an.
func (d *DB) heartbeat(ctx context.Context) error {
	// Scheitert das, bleibt das Lebenszeichen trotzdem.
	followUp := errors.Join(d.followFormat(ctx), d.followOrigins(ctx), d.followBinding(ctx))
	res, err := d.q().ExecContext(ctx,
		`UPDATE ormpp_instances SET last_heartbeat = ?, format = ? WHERE instance_id = ?`,
		nowUTC().Format(timeFormat), d.format.Load(), d.instanceID.String())
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return errors.Join(err, followUp)
	}
	// Nach langer Pause ist die Zeile aufgeräumt: ohne sie gälte die Instanz als beendet.
	return errors.Join(d.registerInstance(ctx), followUp)
}

// deregisterInstance entfernt die Instanz aus dem Register und gibt ihre
// Leases frei (bei Close).
func (d *DB) deregisterInstance(ctx context.Context) {
	_, _ = d.q().ExecContext(ctx, `DELETE FROM ormpp_instances WHERE instance_id = ?`, d.instanceID.String())
	_, _ = d.q().ExecContext(ctx, `DELETE FROM ormpp_leases WHERE holder = ?`, d.instanceID.String())
}

// livingInstance liefert eine lebende Instanz, deren Spalte unter min liegt
// ("" wenn keine) — die Vorbedingung von FinalizeMigration.
func (d *DB) livingInstance(ctx context.Context, column string, min int) (string, int, error) {
	rows, err := d.q().QueryContext(ctx,
		fmt.Sprintf(`SELECT instance_id, %[1]s, last_heartbeat FROM ormpp_instances WHERE %[1]s < ?`, column), min)
	if err != nil {
		return "", 0, err
	}
	defer rows.Close()
	cutoff := nowUTC().Add(-instanceTTL)
	for rows.Next() {
		var id, beat string
		var v int
		if err := rows.Scan(&id, &v, &beat); err != nil {
			return "", 0, err
		}
		t, err := time.Parse(time.RFC3339Nano, beat)
		if err != nil {
			continue
		}
		// Ein Lebenszeichen aus der Zukunft stammt von keiner laufenden Instanz.
		if t.After(cutoff) && !t.After(nowUTC().Add(instanceTTL)) {
			return id, v, nil
		}
	}
	return "", 0, rows.Err()
}

// --- Leases mit Fencing (ormpp_leases) ---
// Koordination läuft über Lease-Zeilen, nicht über Advisory-Locks —
// YugabyteDB-kompatibel; auf SQLite trivial korrekt (eine Schreib-Connection).

// acquireLease nimmt oder erneuert eine Lease. false, wenn ein anderer
// Halter sie noch gültig hält. Prüfen und Schreiben ist eine Anweisung:
// getrennt gewännen zwei Instanzen dieselbe abgelaufene Lease.
func (d *DB) acquireLease(ctx context.Context, name string, ttl time.Duration) (bool, error) {
	now := nowUTC()
	res, err := d.q().ExecContext(ctx, `
		INSERT INTO ormpp_leases (name, holder, fencing_token, expires_at) VALUES (?, ?, 1, ?)
		ON CONFLICT (name) DO UPDATE SET
			fencing_token = CASE WHEN ormpp_leases.holder = excluded.holder
				THEN ormpp_leases.fencing_token ELSE ormpp_leases.fencing_token + 1 END,
			holder = excluded.holder, expires_at = excluded.expires_at
		WHERE ormpp_leases.holder = excluded.holder OR ormpp_leases.expires_at < ?`,
		name, d.instanceID.String(), now.Add(ttl).Format(timeFormat), now.Format(timeFormat))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// errLeaseLost beendet den Context einer Aufgabe, deren Lease verloren ging.
var errLeaseLost = errors.New("orm: Lease verloren")

// holdLease erneuert eine gehaltene Lease im Hintergrund, solange die Aufgabe
// läuft. Geht sie verloren, endet der gelieferte Context: sonst arbeiteten
// zwei Instanzen zugleich. release beendet die Erneuerung und gibt sie frei.
func (d *DB) holdLease(ctx context.Context, name string, ttl time.Duration) (held context.Context, release func()) {
	held, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(ttl / 3)
		defer tick.Stop()
		renewed := time.Now()
		for {
			select {
			case <-held.Done():
				return
			case <-tick.C:
			}
			ok, err := d.acquireLease(held, name, ttl)
			if err == nil && ok {
				renewed = time.Now()
			} else if err == nil || time.Since(renewed) >= ttl {
				cancel(fmt.Errorf("%w: %s", errLeaseLost, name))
				return
			}
		}
	}()
	return held, func() {
		cancel(nil)
		<-done
		d.releaseLease(bgCtx(), name)
	}
}

// awaitLease wartet auf eine Lease; ready beendet das Warten vorzeitig, wenn
// der andere Halter die Arbeit schon erledigt hat (acquired=false).
func (d *DB) awaitLease(ctx context.Context, name string, ttl time.Duration, ready func() (bool, error)) (acquired bool, err error) {
	for {
		if ok, err := d.acquireLease(ctx, name, ttl); err != nil || ok {
			return ok, err
		}
		if ok, err := ready(); err != nil || ok {
			return false, err
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (d *DB) releaseLease(ctx context.Context, name string) {
	_, _ = d.q().ExecContext(ctx,
		`DELETE FROM ormpp_leases WHERE name = ? AND holder = ?`, name, d.instanceID.String())
}
