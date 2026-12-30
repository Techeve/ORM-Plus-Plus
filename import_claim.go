package orm

import (
	"context"
	"fmt"
	"time"
)

// Je Tenant läuft ein Import oder Purge: belegt im Prozess und, für die anderen
// Instanzen, über eine Lease. Sie läuft ab, wenn die Instanz verschwindet.
const importLeaseTTL = 30 * time.Second

func importLeaseName(id ID) string { return "tenant-import:" + id.String() }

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

// importState sagt, wie es um einen Import steht: importing = die Marke steht,
// running = die Belegung ist gehalten. Beides kommt aus EINEM Lesestand, sonst
// sähe ein gerade fertiger Import wie ein abgebrochener aus.
func (t *TenantRegistry) importState(ctx context.Context, q queryer, id ID) (importing, running bool, err error) {
	var marks, leases int
	err = q.QueryRowContext(ctx, `SELECT
			(SELECT COUNT(*) FROM ormpp_tenant_imports WHERE tenant_id = ?),
			(SELECT COUNT(*) FROM ormpp_leases WHERE name = ? AND expires_at > ?)`,
		id.String(), importLeaseName(id), nowUTC().Format(timeFormat)).Scan(&marks, &leases)
	return marks > 0, leases > 0, err
}

// mark stellt den Tenant auf „importing". ormpp_tenants.status hält, was nach dem
// Import gilt; ein Archive während des Imports bleibt so erkennbar.
func (j *importJob) mark(ctx context.Context) error {
	err := j.t.d.Tx(ctx, func(tx Tx) error {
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
func (j *importJob) unmark(ctx context.Context, restore string) error {
	var status string
	err := j.t.d.Tx(ctx, func(tx Tx) error {
		q := tx.q()
		if err := j.ownMark(ctx, q, `DELETE FROM ormpp_tenant_imports
			WHERE tenant_id = ? AND started_by = ?`); err != nil {
			return err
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
	_ = j.unmark(context.WithoutCancel(ctx), restore)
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
