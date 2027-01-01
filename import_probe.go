package orm

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"reflect"
	"runtime/debug"
	"slices"
)

// importCheck ist der Probelauf eines Imports: Er prüft alles, woran das
// Einspielen scheitern kann, ohne zu schreiben.
type importCheck struct {
	j     *importJob
	seen  map[importKey]bool // Zeilen und Aggregate des Stroms, soweit gelesen
	taken map[[16]byte]bool  // vergebene Werte der unique-Regeln
	selfs []selfLink
	refs  map[*model]map[rowRef]int // Verweise der Aggregate mit ihrer Häufigkeit
	fold  *aggregateFold            // das Aggregat, dessen Ereignisse gerade kommen
}

// checkStream prüft den ganzen Strom und was der Bestand anderer Tenants dagegen
// hat: erst danach darf gelöscht werden.
func (j *importJob) checkStream(ctx context.Context, r io.Reader) (err error) {
	// Apply, Upcaster und eigene Unmarshaler laufen hier über Daten aus der Datei.
	defer func() {
		if p := recover(); p != nil {
			err = invalidExport("Panik beim Prüfen: %v\n%s", p, debug.Stack())
		}
	}()
	c := &importCheck{j: j, seen: map[importKey]bool{}, taken: map[[16]byte]bool{},
		refs: map[*model]map[rowRef]int{}}
	s := j.stream(r)
	if err := s.batches(func(p *pending) error { return c.batch(ctx, p) }); err != nil {
		return err
	}
	j.digest = s.digest.Sum(nil)
	if err := j.t.d.checkSeal(s.seal, s.tenant, j.digest, j.cfg.allowUnsigned); err != nil {
		return err
	}
	return c.finish(ctx, s)
}

// finish prüft, was erst mit dem ganzen Strom feststeht.
func (c *importCheck) finish(ctx context.Context, s *exportStream) error {
	if err := c.closeFold(); err != nil {
		return err
	}
	if err := c.checkAggregateRefs(ctx); err != nil {
		return err
	}
	if err := c.checkSelfLinks(ctx); err != nil {
		return err
	}
	return c.j.checkEventIDs(ctx, c.j.t.d.qr(), s.eventIDs, "")
}

func (c *importCheck) batch(ctx context.Context, p *pending) error {
	d := c.j.t.d
	if err := c.j.checkAggregateOwners(ctx, d.qr(), p); err != nil {
		return err
	}
	if err := c.j.checkRowOwners(ctx, d.qr(), p.rows); err != nil {
		return err
	}
	for _, e := range p.events {
		c.seen[importKey{e.m, e.agg}] = true
		if err := c.apply(e); err != nil {
			return err
		}
	}
	return c.rows(ctx, p.rows)
}

// rows prüft die Zeilen eines Stapels samt ihren Verweisen.
func (c *importCheck) rows(ctx context.Context, rows []pendingRow) error {
	free := map[*model]*refBatch{} // TenantFree-Ziele stehen nur in der Datenbank
	unseen := map[*model][]rowRef{}
	for _, row := range rows {
		if err := c.claimUnique(row.m, row.vals); err != nil {
			return err
		}
		for _, ref := range row.refs() {
			switch {
			case ref.f.ref == row.m:
			case !ref.f.ref.tenanted():
				c.j.refBatch(free, row.m).add(row.m, ref.f, ref.target)
			case !c.seen[streamKey(ref.f.ref, ref.target)]:
				unseen[row.m] = append(unseen[row.m], ref)
			}
		}
		c.noteSelfLinks(row)
		c.seen[streamKey(row.m, row.pk())] = true
	}
	if err := c.j.judgeUnseen(ctx, unseen); err != nil {
		return err
	}
	_, err := c.j.lookupRefs(ctx, c.j.t.d, free)
	return err
}

func (c *importCheck) noteSelfLinks(row pendingRow) {
	for _, l := range row.takeSelfLinks() {
		l.early = l.target != l.pk && !c.seen[importKey{l.m, l.target}]
		c.selfs = append(c.selfs, l)
	}
}

// checkSelfLinks: Selbstverweise sind erst mit allen Zeilen prüfbar. Ein Pflichtverweis,
// der in der Zeile bleiben muss, braucht sein Ziel schon beim Einfügen.
func (c *importCheck) checkSelfLinks(ctx context.Context) error {
	unseen := map[*model][]rowRef{}
	for _, l := range c.selfs {
		switch {
		case !c.seen[importKey{l.m, l.target}]:
			unseen[l.m] = append(unseen[l.m], rowRef{f: l.f, target: l.target.String()})
		case l.early && !l.detached:
			return invalidExport("%s.%s: das Ziel %s steht erst hinter der Zeile", l.m.name, l.f.name, l.target)
		}
	}
	return c.j.judgeUnseen(ctx, unseen)
}

// claimUnique prüft die Indexeinträge der Zeile und merkt sich je unique-Regel ihre Werte; vals beginnt mit den
// Feldern, dahinter die Suchwerte.
func (c *importCheck) claimUnique(m *model, vals []any) error {
	if err := c.j.t.d.checkIndexEntries(m, vals); err != nil {
		return err
	}
	for n, rule := range m.uniqueRules() {
		key, null := uniqueKey(m, n, rule, vals)
		if null {
			continue // NULL kollidiert per SQL-Semantik nie
		}
		if c.taken[key] {
			return ruleError(m, rule)
		}
		c.taken[key] = true
	}
	return nil
}

func uniqueKey(m *model, n int, rule []*field, vals []any) (key [16]byte, null bool) {
	h := sha256.New()
	h.Write(fmt.Appendf(nil, "%s/%d", m.table, n))
	for _, f := range rule {
		i := slices.Index(m.fields, f)
		if f.lookup {
			i = len(m.fields) + slices.Index(m.lookups, f)
		}
		v := vals[i]
		switch x := v.(type) {
		case nil:
			return key, true
		case float64:
			if x == 0 {
				v = 0.0 // -0 und 0 sind in der Datenbank gleich
			}
		}
		h.Write(fmt.Appendf(nil, "|%q", fmt.Sprint(v)))
	}
	return [16]byte(h.Sum(nil)), false
}

// aggregateFold ist ein Aggregat im Probelauf, gefaltet wie beim Aufbau des Read-Models.
type aggregateFold struct {
	key   importKey
	state reflect.Value
	agg   *Aggregate
}

// apply faltet ein Ereignis; die eines Aggregats stehen im Strom beieinander.
func (c *importCheck) apply(e pendingEvent) error {
	key := importKey{e.m, e.agg}
	if c.fold == nil || c.fold.key != key {
		if err := c.closeFold(); err != nil {
			return err
		}
		state := reflect.New(e.m.goType)
		c.fold = &aggregateFold{key: key, state: state,
			agg: wireAggregate(e.m, state.Interface(), c.j.t.d, e.agg)}
	}
	agg := c.fold.agg
	if e.aggSeq != agg.version+1 {
		return invalidExport("%s %s: die Ereignisse stehen nicht beieinander", e.m.name, e.agg)
	}
	if err := agg.self.(applier).Apply(e.event); err != nil {
		return invalidExport("%s %s: Apply: %w", e.m.name, e.agg, err)
	}
	agg.version, agg.updatedAt = e.aggSeq, e.event.Time
	return nil
}

// closeFold prüft das fertige Aggregat wie eine Zeile: speicherbar, eindeutig, Verweise.
func (c *importCheck) closeFold() error {
	f := c.fold
	if f == nil {
		return nil
	}
	c.fold = nil
	m := f.key.m
	row, err := c.j.t.d.readModelRow(m, f.key.id.String(), c.j.id, c.j.geo, f.state.Elem(), f.agg.version)
	if err != nil {
		return invalidExport("%s %s: %w", m.name, f.key.id, err)
	}
	if err := c.claimUnique(m, row[1:]); err != nil {
		return err
	}
	for field, target := range f.agg.refTargets() {
		if target.IsZero() {
			continue
		}
		if c.refs[m] == nil {
			c.refs[m] = map[rowRef]int{}
		}
		c.refs[m][rowRef{f: field, target: target.String()}]++
	}
	return nil
}

// checkAggregateRefs prüft die Verweise der gefalteten Aggregate im Tenant, wie die
// der Zeilen; Ziele ohne Bestand werden gezählt.
func (c *importCheck) checkAggregateRefs(ctx context.Context) error {
	for m, refs := range c.refs {
		free := map[*model]*refBatch{}
		var missing []rowRef
		for ref := range refs {
			switch {
			case !ref.f.ref.tenanted():
				c.j.refBatch(free, m).add(m, ref.f, ref.target)
			case !c.seen[streamKey(ref.f.ref, ref.target)]:
				missing = append(missing, ref)
			}
		}
		orphans, err := c.j.lookupRefs(ctx, c.j.t.d, free)
		if err != nil {
			return err
		}
		if err := c.j.judgeMissing(ctx, c.j.t.d.qr(), m, missing); err != nil {
			return err
		}
		for _, ref := range missing {
			orphans[ref] = true
		}
		for ref := range orphans {
			c.j.orphans[m.name+"."+ref.f.name] += refs[ref]
		}
	}
	return nil
}
