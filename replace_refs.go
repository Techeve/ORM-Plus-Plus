package orm

import (
	"context"
	"errors"
)

// Verweise umgerechneter Zeilen werden wie beim Insert gegen ihren Tenant
// geprüft: Ein Fremdschlüssel allein kennt keine Tenants.

type refScope struct {
	tenant ID
	geo    string
}

// rowScope ist der Kontext für Zugriffe im Namen einer Zeile. Flexible Zeilen
// liegen nicht zwingend in der Heimat ihrer Verweise, dort gelten alle Regionen.
func rowScope(ctx context.Context, m *model, tenant ID, geo string) context.Context {
	ctx = WithTenant(ctx, tenant)
	if m.opts.geoMode == geoFlexible {
		return ctx
	}
	return WithGeo(ctx, geo)
}

// checkRefs prüft gesammelt je Tenant und Region und nennt die erste Zeile mit
// einem ungültigen Verweis.
func (d *DB) checkRefs(ctx context.Context, h Handle, m *model, rows []*newRow) (*newRow, error) {
	groups := map[refScope][]*newRow{}
	pending := map[string]bool{} // Selbstverweise innerhalb des Stapels
	for _, n := range rows {
		key := refScope{n.tenant, n.geo}
		groups[key] = append(groups[key], n)
		pending[n.id(m)] = true
	}
	for key, group := range groups {
		check := func(part []*newRow) error {
			return d.checkGroupRefs(rowScope(ctx, m, key.tenant, key.geo), h, m, key.tenant, part, pending)
		}
		err := check(group)
		if err == nil {
			continue
		}
		if !errors.Is(err, ErrInvalidReference) && !errors.Is(err, ErrRequiredField) {
			return nil, err
		}
		// Erst im Fehlerfall einzeln, um die Zeile zu nennen.
		for _, n := range group {
			if err := check([]*newRow{n}); err != nil {
				return n, err
			}
		}
		return nil, err
	}
	return nil, nil
}

func (d *DB) checkGroupRefs(ctx context.Context, h Handle, m *model, tenant ID, rows []*newRow, pending map[string]bool) error {
	r := &repo[struct{}]{h: h, m: m, refs: newRefBatch()}
	r.refs.pending = pending
	for _, n := range rows {
		for _, f := range m.fields {
			if err := r.checkRef(ctx, f, n.value.FieldByIndex(f.index), tenant); err != nil {
				return err
			}
		}
	}
	return r.refs.check(ctx, h, m, tenant)
}
