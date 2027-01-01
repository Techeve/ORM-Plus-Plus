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
	// Selbstverweise innerhalb des Stapels, je erreichbarem Bereich.
	pending := map[refScope]map[string]bool{}
	for _, n := range rows {
		key := refScope{n.tenant, n.geo}
		groups[key] = append(groups[key], n)
		if pending[reach(m, key)] == nil {
			pending[reach(m, key)] = map[string]bool{}
		}
		pending[reach(m, key)][n.id(m)] = true
	}
	for key, group := range groups {
		check := func(part []*newRow) error {
			return d.checkGroupRefs(rowScope(ctx, m, key.tenant, key.geo), h, m, key.tenant, part, pending[reach(m, key)])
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

// reach: Flexible Zeilen verweisen über Regionen hinweg, rowScope prüft sie ebenso.
func reach(m *model, key refScope) refScope {
	if m.opts.geoMode == geoFlexible {
		key.geo = ""
	}
	return key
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

// openSelfRefs sind die Verweise eines Models auf sich selbst, die leer bleiben dürfen.
func (m *model) openSelfRefs() []*field {
	var out []*field
	for _, f := range m.fields {
		if f.ref == m && f.nullable && !f.required {
			out = append(out, f)
		}
	}
	return out
}

// emptySelfRefs leert Verweise neu entstehender Zeilen auf Zeilen derselben Tabelle, die es
// noch nicht gibt, und liefert die betroffenen. Ihr Stand gilt als unvollständig.
func (d *DB) emptySelfRefs(ctx context.Context, q queryer, m *model, rows []*newRow) ([]*newRow, error) {
	fields := m.openSelfRefs()
	if len(fields) == 0 {
		return nil, nil
	}
	exists, err := takenIDs(ctx, q, m, selfIDs(m, fields, rows))
	if err != nil {
		return nil, err
	}
	var emptied []*newRow
	for _, n := range rows {
		own := n.target(m)
		if !exists[own] && emptyMissing(m, fields, n, exists) {
			n.source.digest = nil
			emptied = append(emptied, n)
		}
		exists[own] = true // ab hier geschrieben
	}
	return emptied, nil
}

// selfIDs sind die IDs der Zeilen und die ihrer Ziele.
func selfIDs(m *model, fields []*field, rows []*newRow) []string {
	var ids []string
	for _, n := range rows {
		ids = append(ids, n.id(m))
		for _, f := range fields {
			if v := n.value.FieldByIndex(f.index); !v.IsNil() {
				ids = append(ids, v.Elem().Interface().(ID).String())
			}
		}
	}
	return ids
}

func emptyMissing(m *model, fields []*field, n *newRow, exists map[oldKey]bool) bool {
	own, emptied := n.target(m), false
	for _, f := range fields {
		v := n.value.FieldByIndex(f.index)
		if v.IsNil() {
			continue
		}
		id := v.Elem().Interface().(ID).String()
		if id != own.id && !exists[oldKey{own.tenant, id}] {
			v.SetZero()
			emptied = true
		}
	}
	return emptied
}

// target ist die Stelle der Zeile in der neuen Tabelle, wie takenIDs sie liefert.
func (n *newRow) target(m *model) oldKey {
	k := oldKey{id: n.id(m)}
	if m.tenanted() {
		k.tenant = n.tenant.String()
	}
	return k
}

// requeue legt Zeilen erneut vor: Bis dahin gibt es ihre Ziele.
func requeue(ctx context.Context, q queryer, table string, rows []*newRow) error {
	for _, n := range rows {
		if _, err := q.ExecContext(ctx, `INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, changed_at, tenant_id, geo)
			VALUES (?, ?, 'insert', ?, ?, ?)`,
			table, n.source.pk, nowUTC().Format(timeFormat), n.source.tenant, n.source.geo); err != nil {
			return err
		}
	}
	return nil
}
