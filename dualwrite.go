package orm

import (
	"context"
	"fmt"
)

// dualWriteLease ist der Lease-Name älterer Bibliotheksstände. Sie halten ihn auch
// ohne eigene Replace-Schritte, deshalb gilt je Zielversion ein eigener.
const dualWriteLease = "worker:dualwrite"

func (d *DB) replaces() map[string]*compiledReplace {
	d.dwMu.Lock()
	defer d.dwMu.Unlock()
	return d.activeReplace
}

// mayDrain: den Nachlauf führt je Zielversion genau eine Instanz.
func (d *DB) mayDrain(ctx context.Context) bool {
	if !d.tryLease(ctx, fmt.Sprintf("%s:v%d", dualWriteLease, d.schemaVersion)) {
		return false
	}
	// Ein älterer Bibliotheksstand derselben Zielversion kennt nur diesen Namen.
	return d.tryLease(ctx, dualWriteLease) || d.heldByOldGeneration(ctx)
}

// heldByOldGeneration: ist der Halter älter als die Zielversion, arbeitet er nichts ab.
func (d *DB) heldByOldGeneration(ctx context.Context) bool {
	var n int
	err := d.q().QueryRowContext(ctx, `
		SELECT COUNT(*) FROM ormpp_leases l JOIN ormpp_instances i ON i.instance_id = l.holder
		WHERE l.name = ? AND i.schema_version >= ?`, dualWriteLease, d.schemaVersion).Scan(&n)
	return err == nil && n == 0
}
