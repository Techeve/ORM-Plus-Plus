package orm

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// Gemeinsam geschriebene Appends prüfen ihre Verweise vor der Transaktion. Darin
// halten sie die Ziele deshalb noch einmal fest, bis Events und Read-Model stehen.

// refGroup sind die Ziele, die eine Teilabfrage sperrt.
type refGroup struct {
	target *model
	tenant ID
	home   string // Heimatregion, "" = alle
}

type heldRef struct {
	group refGroup
	id    string
}

// refLock ist ein neues Verweisziel eines Appends.
type refLock struct {
	heldRef
	field *field
}

func (d *DB) refLockOf(ctx context.Context, f *field, target, tenant ID) refLock {
	group := refGroup{target: f.ref, home: d.homeGeoOr(ctx, f.ref)}
	if f.ref.tenanted() {
		group.tenant = tenant
	}
	return refLock{heldRef{group, target.String()}, f}
}

// holdRefs sperrt in einer Anweisung die neuen Ziele aller Appends. Zurück kommen
// die Appends, deren Ziele es noch gibt; die übrigen tragen ihren Fehler.
func (d *DB) holdRefs(ctx context.Context, q queryer, m *model, jobs []*appendJob) ([]*appendJob, error) {
	wanted := map[refGroup][]string{}
	for _, j := range jobs {
		for _, r := range j.refs {
			wanted[r.group] = append(wanted[r.group], r.id)
		}
	}
	if len(wanted) == 0 {
		return jobs, nil
	}
	held, err := d.lockRefs(ctx, q, wanted)
	if err != nil {
		return nil, err
	}
	var live []*appendJob
	for _, j := range jobs {
		if j.err = missingRef(m, j.refs, held); j.err == nil {
			live = append(live, j)
		}
	}
	return live, nil
}

// lockRefs sperrt in fester Reihenfolge, damit sich Stapel nicht verklemmen.
func (d *DB) lockRefs(ctx context.Context, q queryer, wanted map[refGroup][]string) (map[heldRef]bool, error) {
	groups := slices.SortedFunc(maps.Keys(wanted), func(a, b refGroup) int {
		return cmp.Or(cmp.Compare(a.target.table, b.target.table),
			bytes.Compare(a.tenant[:], b.tenant[:]), cmp.Compare(a.home, b.home))
	})
	parts := make([]string, len(groups))
	var args []any
	for i, g := range groups {
		parts[i], args = d.lockGroupSQL(i, g, wanted[g], args)
	}
	found, err := queryPairs(ctx, q, strings.Join(parts, " UNION ALL "), args)
	if err != nil {
		return nil, err
	}
	held := map[heldRef]bool{}
	for _, row := range found {
		i, err := strconv.Atoi(row[0])
		if err != nil {
			return nil, err
		}
		held[heldRef{groups[i], row[1]}] = true
	}
	return held, nil
}

// lockGroupSQL ist die Teilabfrage i, sie meldet i mit jedem gefundenen Ziel.
func (d *DB) lockGroupSQL(i int, g refGroup, ids []string, args []any) (string, []any) {
	pk := g.target.pkColumn()
	where := fmt.Sprintf("%q = ANY(?::text[])", pk)
	slices.Sort(ids)
	args = append(args, slices.Compact(ids))
	if g.target.tenanted() {
		where += " AND tenant_id = ?"
		args = append(args, g.tenant.String())
	}
	if g.home != "" {
		var cond string
		cond, args = d.geoIs(g.home, args)
		where += " AND " + cond
	}
	return fmt.Sprintf("SELECT * FROM (SELECT '%d', %q FROM %q WHERE %s ORDER BY %q%s) AS r%[1]d",
		i, pk, g.target.table, where, pk, d.dial.forKeyShare()), args
}

func missingRef(m *model, refs []refLock, held map[heldRef]bool) error {
	for _, r := range refs {
		if !held[r.heldRef] {
			return refError(m, r.field, r.id)
		}
	}
	return nil
}
