package orm

import (
	"context"
	"fmt"
	"time"
)

// Je Tenant läuft ein Import, Purge, MoveTenant oder Activate: belegt im Prozess
// und, für die anderen Instanzen, über eine Lease. Sie läuft ab, wenn die Instanz
// verschwindet.
const importLeaseTTL = 30 * time.Second

const importLeasePrefix = "tenant-import:"

func importLeaseName(id ID) string { return importLeasePrefix + id.String() }

func (t *TenantRegistry) claimTenant(ctx context.Context, id ID) (held context.Context, release func(), err error) {
	busy := fmt.Errorf("%w: %s", ErrTenantBusy, id)
	if _, taken := t.claims.LoadOrStore(id, true); taken {
		return nil, nil, busy
	}
	name := importLeaseName(id)
	ok, err := t.d.acquireLease(ctx, name, importLeaseTTL)
	if err != nil || !ok {
		t.claims.Delete(id)
		if err == nil {
			err = busy
		}
		return nil, nil, err
	}
	held, releaseLease := t.d.holdLease(ctx, name, importLeaseTTL)
	return held, func() { releaseLease(); t.claims.Delete(id) }, nil
}

// importMark ist die Marke eines begonnenen Imports. running: Seine Belegung ist
// gehalten; sonst ist er abgebrochen, und der nächste Versuch leert den Tenant.
type importMark struct {
	token   string
	running bool
}

// importMarks liest alle Marken. Marke und Belegung kommen aus EINEM Lesestand,
// sonst sähe ein gerade fertiger Import wie ein abgebrochener aus. Instanzen bis
// v1.5 belegen nichts und tragen sich selbst ein: dort zählt, ob sie noch leben.
func (d *DB) importMarks(ctx context.Context) (map[string]importMark, error) {
	now := nowUTC()
	rows, err := d.q().QueryContext(ctx, `SELECT m.tenant_id, m.started_by,
			(SELECT COUNT(*) FROM ormpp_leases l WHERE l.name = ? || m.tenant_id AND l.expires_at > ?) +
			(SELECT COUNT(*) FROM ormpp_instances i WHERE i.instance_id = m.started_by AND i.last_heartbeat > ?)
		FROM ormpp_tenant_imports m`,
		importLeasePrefix, now.Format(timeFormat), now.Add(-instanceTTL).Format(timeFormat))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	marks := map[string]importMark{}
	for rows.Next() {
		var tenant string
		var mark importMark
		var alive int
		if err := rows.Scan(&tenant, &mark.token, &alive); err != nil {
			return nil, err
		}
		mark.running = alive > 0
		marks[tenant] = mark
	}
	return marks, rows.Err()
}

// closeImport macht einen abgebrochenen Import endgültig: Kommt sein Prozess doch
// zurück, ist die Marke nicht mehr seine. false heißt, die Marke ist eine andere.
func closeImport(ctx context.Context, q queryer, tenant ID, mark importMark) (bool, error) {
	res, err := q.ExecContext(ctx, `UPDATE ormpp_tenant_imports SET started_by = ''
		WHERE tenant_id = ? AND started_by = ?`, tenant.String(), mark.token)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// mark stellt den Tenant auf „importing". ormpp_tenants.status hält, was nach dem
// Import gilt; ein Archive während des Imports bleibt so erkennbar.
func (j *importJob) mark(ctx context.Context) error {
	err := j.t.d.Tx(ctx, func(tx Tx) error {
		if err := j.checkStatus(ctx, tx.q()); err != nil {
			return err
		}
		if j.previous != "active" {
			if err := setTenantStatus(ctx, tx.q(), j.id, "active"); err != nil {
				return err
			}
		}
		_, err := tx.q().ExecContext(ctx, `
			INSERT INTO ormpp_tenant_imports (tenant_id, started_at, started_by) VALUES (?, ?, ?)
			ON CONFLICT (tenant_id) DO UPDATE SET started_at = excluded.started_at, started_by = excluded.started_by`,
			j.id.String(), nowUTC().Format(timeFormat), j.token)
		return err
	})
	if err == nil {
		j.t.set(j.id, "importing")
	}
	return err
}

// checkStatus sperrt die Zeile des Tenants: Seit dem ersten Lesen darf sich sein
// Status nicht geändert haben, die Prüfung dazwischen kann lange dauern.
func (j *importJob) checkStatus(ctx context.Context, q queryer) error {
	if _, err := q.ExecContext(ctx,
		`UPDATE ormpp_tenants SET status = status WHERE tenant_id = ?`, j.id.String()); err != nil {
		return err
	}
	info, err := scanTenant(q.QueryRowContext(ctx, tenantSelect+` WHERE t.tenant_id = ?`, j.id.String()))
	if err == nil && info.Status != j.previous {
		err = fmt.Errorf("%w: %s — der Status ist jetzt %q", ErrTenantBusy, j.id, info.Status)
	}
	return err
}

// fence bricht ab, wenn die Marke nicht mehr die eigene ist. Die Zeilensperre
// hält einen Nachfolger bis zum Ende der Transaktion auf.
func (j *importJob) fence(ctx context.Context, q queryer) error {
	return j.ownMark(ctx, q, `UPDATE ormpp_tenant_imports SET started_by = started_by
		WHERE tenant_id = ? AND started_by = ?`)
}

func (j *importJob) ownMark(ctx context.Context, q queryer, statement string) error {
	res, err := q.ExecContext(ctx, statement, j.id.String(), j.token)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 1 {
		return err
	}
	return fmt.Errorf("%w: %s — die Belegung ging verloren", ErrTenantBusy, j.id)
}

// unmark nimmt die eigene Marke weg; restore setzt den Status zurück, "" lässt ihn.
// check läuft in derselben Transaktion, sein Fehler lässt die Marke stehen.
func (j *importJob) unmark(ctx context.Context, restore string, check func(context.Context, queryer) error) error {
	var status string
	err := j.t.d.Tx(ctx, func(tx Tx) error {
		q := tx.q()
		if err := j.ownMark(ctx, q, `DELETE FROM ormpp_tenant_imports
			WHERE tenant_id = ? AND started_by = ?`); err != nil {
			return err
		}
		if check != nil {
			if err := check(ctx, q); err != nil {
				return err
			}
		}
		if restore != "" {
			if err := setTenantStatus(ctx, q, j.id, restore); err != nil {
				return err
			}
		}
		return q.QueryRowContext(ctx,
			`SELECT status FROM ormpp_tenants WHERE tenant_id = ?`, j.id.String()).Scan(&status)
	})
	if err == nil {
		j.t.set(j.id, status)
	}
	return err
}

// abandon nimmt die Marke zurück, solange der Import nichts verändert hat.
func (j *importJob) abandon(ctx context.Context) {
	if j.changed || j.previous == "importing" {
		return
	}
	restore := ""
	if j.previous == "archived" {
		restore = "archived"
	}
	// Auch nach abgebrochenem Context; misslingt es, bleibt „importing“ und der Import wiederholbar.
	_ = j.unmark(context.WithoutCancel(ctx), restore, j.checkUntouched)
}

// checkUntouched: Nach einer verlorenen Antwort auf COMMIT ist offen, ob gelöscht oder
// geschrieben wurde. Das Löschen der Marke hat auf die Transaktion davor gewartet.
func (j *importJob) checkUntouched(ctx context.Context, q queryer) error {
	if !j.touched {
		return nil // Zeilen darin stammen von anderen und gehören in den aktiven Tenant
	}
	table, err := j.t.d.tenantHasData(ctx, q, j.id)
	if err == nil && (table != "") != j.hadData {
		err = fmt.Errorf("%w: %s", ErrImportIncomplete, j.id)
	}
	return err
}

func setTenantStatus(ctx context.Context, q queryer, id ID, status string) error {
	_, err := q.ExecContext(ctx,
		`UPDATE ormpp_tenants SET status = ? WHERE tenant_id = ?`, status, id.String())
	return err
}

// awaitStaleCaches wartet, bis keine andere Instanz den Tenant aus einem alten
// Cache mehr für schreibbar hält. Ohne lebende andere Instanz entfällt das.
func (t *TenantRegistry) awaitStaleCaches(ctx context.Context) error {
	d := t.d
	var others int
	if err := d.q().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM ormpp_instances WHERE instance_id <> ? AND last_heartbeat > ?`,
		d.instanceID.String(), nowUTC().Add(-instanceTTL).Format(timeFormat)).Scan(&others); err != nil {
		return err
	}
	if others == 0 {
		return nil
	}
	select {
	case <-time.After(t.maxAge + t.maxAge/10):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
