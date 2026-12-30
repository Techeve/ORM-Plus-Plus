package orm

import (
	"context"
	"fmt"
)

type ctxKey int

const (
	ctxTenant ctxKey = iota
	ctxGeo
	ctxFinishing
)

type geoScope struct {
	home         string
	replicateTo  []string
	replicateAll bool
}

// WithTenant legt den Tenant-Scope für alle nachfolgenden Operationen fest.
// Ohne Tenant im Context schlagen Operationen auf tenant-gebundenen Modellen
// mit ErrNoTenant fehl (fail-closed).
func WithTenant(ctx context.Context, tenant ID) context.Context {
	return context.WithValue(ctx, ctxTenant, tenant)
}

// GeoOption vermerkt am Datensatz weitere Regionen (nur GeoFlexible).
type GeoOption func(*geoScope)

// ReplicateTo vermerkt weitere Regionen am Datensatz. Das ist bisher nur eine
// Angabe: ORM++ legt keine lesenden Kopien an.
func ReplicateTo(regions ...string) GeoOption {
	return func(g *geoScope) { g.replicateTo = append(g.replicateTo, regions...) }
}

// ReplicateAll vermerkt alle Regionen, auch künftige, am Datensatz. Wie bei
// ReplicateTo entstehen keine lesenden Kopien.
func ReplicateAll() GeoOption {
	return func(g *geoScope) { g.replicateAll = true }
}

// WithGeo legt das Daten-Geo fest: die Heimatregion, in die nachfolgend
// geschriebene Datensätze gehören. Unabhängig vom Instanz-Geo.
func WithGeo(ctx context.Context, home string, opts ...GeoOption) context.Context {
	g := geoScope{home: home}
	for _, o := range opts {
		o(&g)
	}
	return context.WithValue(ctx, ctxGeo, g)
}

// finishing kennzeichnet Arbeit der Engine, die einen inzwischen archivierten
// Tenant noch betrifft: Reaktoren auf seine letzten Events und
// Migrations-Skripte. Eine Ablehnung hielte sie für alle Tenants an.
func finishing(ctx context.Context) context.Context {
	return context.WithValue(ctx, ctxFinishing, true)
}

func isFinishing(ctx context.Context) bool {
	on, _ := ctx.Value(ctxFinishing).(bool)
	return on
}

func tenantFrom(ctx context.Context) (ID, bool) {
	t, ok := ctx.Value(ctxTenant).(ID)
	return t, ok && !t.IsZero()
}

func geoFrom(ctx context.Context) (geoScope, bool) {
	g, ok := ctx.Value(ctxGeo).(geoScope)
	return g, ok
}

// checkHome lehnt eine Heimatregion ab, die die Topologie nicht kennt: Die
// Beschneidung fiele sonst still weg.
func (d *DB) checkHome(ctx context.Context) error {
	g, ok := geoFrom(ctx)
	if !ok || len(d.regions) == 0 || d.regions[g.home] {
		return nil
	}
	return fmt.Errorf("%w: %q", ErrRegionNotActive, g.home)
}
