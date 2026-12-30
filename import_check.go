package orm

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
)

// checkStream prüft den ganzen Strom und was der Bestand anderer Tenants dagegen
// hat, ohne zu schreiben: erst danach darf gelöscht werden.
func (j *importJob) checkStream(ctx context.Context, r io.Reader) error {
	seen := map[string]bool{} // Model/ID aller Zeilen und Aggregate des Stroms
	var selfs []selfLink
	err := j.stream(r).batches(func(p *pending) error {
		links, err := j.checkBatch(ctx, p, seen)
		selfs = append(selfs, links...)
		return err
	})
	if err != nil {
		return err
	}
	unseen := map[*model][]rowRef{}
	for _, l := range selfs {
		if !seen[l.m.name+"/"+l.target] {
			unseen[l.m] = append(unseen[l.m], rowRef{f: l.f, target: l.target})
		}
	}
	return j.judgeUnseen(ctx, unseen)
}

// judgeUnseen beurteilt Ziele, die der Strom nicht enthält.
func (j *importJob) judgeUnseen(ctx context.Context, unseen map[*model][]rowRef) error {
	for m, refs := range unseen {
		if err := j.judgeMissing(ctx, j.t.d.qr(), m, refs); err != nil {
			return err
		}
	}
	return nil
}

// checkBatch liefert die Selbstverweise des Stapels; sie sind erst am Ende prüfbar.
func (j *importJob) checkBatch(ctx context.Context, p *pending, seen map[string]bool) ([]selfLink, error) {
	d := j.t.d
	if err := j.checkAggregateOwners(ctx, d.qr(), p); err != nil {
		return nil, err
	}
	if err := j.checkRowOwners(ctx, d.qr(), p.rows); err != nil {
		return nil, err
	}
	for _, e := range p.events {
		seen[e.m.name+"/"+e.aggID] = true
	}
	var selfs []selfLink
	free := map[*model]*refBatch{} // TenantFree-Ziele stehen nur in der Datenbank
	unseen := map[*model][]rowRef{}
	for _, row := range p.rows {
		for _, ref := range row.refs() {
			switch {
			case ref.f.ref == row.m:
			case !ref.f.ref.tenanted():
				j.refBatch(free, row.m).add(row.m, ref.f, ref.target)
			case !seen[ref.f.ref.name+"/"+ref.target]:
				unseen[row.m] = append(unseen[row.m], ref)
			}
		}
		selfs = append(selfs, row.takeSelfLinks()...)
		seen[row.m.name+"/"+row.pk()] = true
	}
	if err := j.judgeUnseen(ctx, unseen); err != nil {
		return nil, err
	}
	_, err := j.lookupRefs(ctx, d, free)
	return selfs, err
}

// checkRowOwners: ohne Partitionen gilt der Schlüssel über alle Tenants, das
// Einfügen scheiterte erst nach dem Leeren.
func (j *importJob) checkRowOwners(ctx context.Context, q queryer, rows []pendingRow) error {
	ids := map[*model][]string{}
	for _, row := range rows {
		if !j.t.d.partModel(row.m) {
			ids[row.m] = append(ids[row.m], row.pk())
		}
	}
	for m, list := range ids {
		found, err := foreignID(ctx, q, m.table, m.pkColumn(), j.id, list)
		if err != nil {
			return err
		}
		if found != "" {
			return fmt.Errorf("orm: Import: %s %s gehört einem anderen Tenant: %w", m.name, found, ErrUniqueConflict)
		}
	}
	return nil
}

// foreignID liefert eine der ids, die in der Tabelle schon einem anderen Tenant
// gehört ("" = keine). Gesucht wird über alle Regionen.
func foreignID(ctx context.Context, q queryer, table, column string, tenant ID, ids []string) (string, error) {
	for in, args := range inIDs(ids) {
		found, err := queryStrings(ctx, q, fmt.Sprintf(`SELECT %q FROM %q WHERE %q%s AND tenant_id <> ? LIMIT 1`,
			column, table, column, in), append(args, tenant.String()))
		if err != nil {
			return "", err
		}
		if len(found) > 0 {
			return found[0], nil
		}
	}
	return "", nil
}

// claimAggregates sperrt und prüft die Aggregate eines Stapels in dessen Transaktion.
func (j *importJob) claimAggregates(ctx context.Context, q queryer, p *pending) error {
	if len(p.events)+len(p.snaps) == 0 {
		return nil
	}
	if err := lockAggregateIDs(ctx, q); err != nil {
		return err
	}
	return j.checkAggregateOwners(ctx, q, p)
}

// keyColumns nennt, wo die Schlüssel eines Models stehen.
func keyColumns(m *model) [][2]string {
	own := [2]string{m.table, m.pkColumn()}
	if m.kind != kindEventSourced {
		return [][2]string{own}
	}
	// Hot-Log vor Archiv: in dieser Richtung verschiebt die Archivierung.
	return [][2]string{{esEventsTable(m), "aggregate_id"}, {esArchiveTable(m), "aggregate_id"},
		{esSnapsTable(m), "aggregate_id"}, own}
}

// foreignKey liefert eine der ids, die als Schlüssel von m schon einem anderen
// Tenant gehört ("" = keine).
func foreignKey(ctx context.Context, q queryer, m *model, tenant ID, ids []string) (string, error) {
	for _, column := range keyColumns(m) {
		found, err := foreignID(ctx, q, column[0], column[1], tenant, ids)
		if err != nil || found != "" {
			return found, err
		}
	}
	return "", nil
}

// checkAggregateOwners lehnt Aggregate ab, die schon einem anderen Tenant gehören.
func (j *importJob) checkAggregateOwners(ctx context.Context, q queryer, p *pending) error {
	for m, ids := range p.aggregates() {
		found, err := foreignKey(ctx, q, m, j.id, ids)
		if err != nil {
			return err
		}
		if found != "" {
			return fmt.Errorf("orm: Import: Aggregat %s %s gehört einem anderen Tenant: %w",
				m.name, found, ErrUniqueConflict)
		}
	}
	return nil
}

// aggregates nennt die Aggregate eines Stapels je Model.
func (p *pending) aggregates() map[*model][]string {
	out := map[*model][]string{}
	for _, e := range p.events {
		out[e.m] = append(out[e.m], e.aggID)
	}
	for _, s := range p.snaps {
		out[s.m] = append(out[s.m], s.aggID)
	}
	for m, ids := range out {
		slices.Sort(ids)
		out[m] = slices.Compact(ids)
	}
	return out
}

// lockAggregateIDs reiht die Importe auf: die Prüfung gilt über alle Regionen,
// die Schlüssel der Tabellen nur je Region. Die Zeilensperre hält bis zum Commit.
func lockAggregateIDs(ctx context.Context, q queryer) error {
	_, err := q.ExecContext(ctx, `
		INSERT INTO ormpp_leases (name, holder, fencing_token, expires_at) VALUES ('import-aggregate-ids', '', 1, '')
		ON CONFLICT (name) DO UPDATE SET fencing_token = ormpp_leases.fencing_token + 1`)
	return err
}

type rowRef struct {
	f      *field
	target string
}

func (p pendingRow) pk() string { return p.vals[p.m.pkPos].(string) }

// refs nennt die gesetzten Verweise der Zeile.
func (p pendingRow) refs() []rowRef {
	var out []rowRef
	for i, f := range p.m.fields { // damit beginnen auch die Spalten
		if f.ref == nil {
			continue
		}
		if target, set := p.vals[i].(string); set && target != (ID{}).String() {
			out = append(out, rowRef{f: f, target: target})
		}
	}
	return out
}

// refContext gilt für die Nachschlage-Abfragen: Tenant und Region des Imports.
func (j *importJob) refContext(ctx context.Context) context.Context {
	return WithGeo(WithTenant(ctx, j.id), j.geo)
}

func (j *importJob) refBatch(batches map[*model]*refBatch, m *model) *refBatch {
	if batches[m] == nil {
		batches[m] = newRefBatch()
		batches[m].fromLog = true
	}
	return batches[m]
}

// nativeFK: Auf dieses Ziel legt createTableSQL einen Fremdschlüssel. Ohne ihn
// kann der Bestand verwaiste Verweise enthalten.
func (d *DB) nativeFK(target *model) bool {
	return target.kind != kindEventSourced && !d.partModel(target)
}

// judgeMissing entscheidet über Ziele, die weder der Import noch der Tenant hat.
// Ein verwaister Verweis aus dem Bestand geht durch; abgelehnt wird, was einem
// anderen Tenant gehört oder was der Fremdschlüssel ohnehin ablehnt.
func (j *importJob) judgeMissing(ctx context.Context, q queryer, m *model, missing []rowRef) error {
	targets := map[*field][]string{}
	for _, ref := range missing {
		if j.t.d.nativeFK(ref.f.ref) {
			return refError(m, ref.f, ref.target)
		}
		if ref.f.ref.tenanted() {
			targets[ref.f] = append(targets[ref.f], ref.target)
		}
	}
	for f, ids := range targets {
		found, err := foreignKey(ctx, q, f.ref, j.id, ids)
		if err != nil {
			return err
		}
		if found != "" {
			return refError(m, f, found)
		}
	}
	return nil
}

// lookupRefs schlägt die Ziele nach und liefert die hingenommenen ohne Ziel.
func (j *importJob) lookupRefs(ctx context.Context, h Handle, batches map[*model]*refBatch) (map[rowRef]bool, error) {
	orphans := map[rowRef]bool{}
	for m, b := range batches {
		missing, err := b.missing(j.refContext(ctx), h, m, j.id)
		if err != nil {
			return nil, err
		}
		if err := j.judgeMissing(ctx, readQ(h), m, missing); err != nil {
			return nil, err
		}
		for _, ref := range missing {
			orphans[ref] = true
		}
	}
	return orphans, nil
}

// checkRefs prüft vor dem Einfügen die Verweise eines Stapels auf andere
// Models. Ziele stehen im Strom vor den Zeilen, die auf sie zeigen. Geliefert
// wird je Model.Feld die Zahl der übernommenen Verweise ohne Ziel.
func (j *importJob) checkRefs(ctx context.Context, tx Tx, rows []pendingRow) (map[string]int, error) {
	batches := map[*model]*refBatch{}
	inBatch := map[string]bool{}
	for _, row := range rows {
		for _, ref := range row.refs() {
			if ref.f.ref != row.m && !inBatch[ref.f.ref.name+"/"+ref.target] {
				j.refBatch(batches, row.m).add(row.m, ref.f, ref.target)
			}
		}
		inBatch[row.m.name+"/"+row.pk()] = true
	}
	orphans, err := j.lookupRefs(ctx, tx, batches)
	count := map[string]int{}
	for _, row := range rows {
		for _, ref := range row.refs() {
			if ref.f.ref != row.m && orphans[ref] {
				count[row.m.name+"."+ref.f.name]++
			}
		}
	}
	return count, err
}

func (j *importJob) countOrphans(count map[string]int) {
	for field, n := range count {
		j.orphans[field] += n
	}
}

// reportOrphans meldet je Model und Feld die übernommenen Verweise ohne Ziel.
func (j *importJob) reportOrphans() {
	if len(j.orphans) > 0 {
		slog.Warn("orm: Import übernahm Verweise ohne Ziel", "tenant", j.id, "verweise", j.orphans)
	}
}

// selfLink ist ein Verweis auf das eigene Model. Sein Ziel kann später im Strom
// stehen, darum wird er erst nach allen Zeilen geprüft und gesetzt.
type selfLink struct {
	m          *model
	f          *field
	pk, target string
	detached   bool // die Zeile steht noch ohne den Verweis in der Datenbank
}

// takeSelfLinks merkt sich die Selbstverweise der Zeile und nimmt die
// wahlfreien bis zum Ende aus ihr heraus.
func (p pendingRow) takeSelfLinks() []selfLink {
	var links []selfLink
	for _, ref := range p.refs() {
		if ref.f.ref == p.m {
			links = append(links, selfLink{m: p.m, f: ref.f, pk: p.pk(), target: ref.target, detached: ref.f.nullable})
		}
	}
	for i, f := range p.m.fields {
		if f.ref == p.m && f.nullable {
			p.vals[i] = nil
		}
	}
	return links
}

// checkKeptSelfLinks: ein Pflichtverweis steht schon beim Einfügen in der
// Zeile. Er darf auf keine Zeile eines anderen Tenants zeigen.
func (j *importJob) checkKeptSelfLinks(ctx context.Context, q queryer, links []selfLink) error {
	for _, l := range links {
		if l.detached {
			continue
		}
		found, err := foreignID(ctx, q, l.m.table, l.m.pk.column, j.id, []string{l.target})
		if err != nil {
			return err
		}
		if found != "" {
			return refError(l.m, l.f, found)
		}
	}
	return nil
}

// restoreSelfLinks prüft die Selbstverweise und setzt die herausgenommenen;
// geliefert wird die Zahl der Verweise ohne Ziel wie bei checkRefs.
func (j *importJob) restoreSelfLinks(ctx context.Context, tx Tx, links []selfLink) (map[string]int, error) {
	batches := map[*model]*refBatch{}
	for _, l := range links {
		j.refBatch(batches, l.m).add(l.m, l.f, l.target)
	}
	orphans, err := j.lookupRefs(ctx, tx, batches)
	if err != nil {
		return nil, err
	}
	count := map[string]int{}
	for _, l := range links {
		if orphans[rowRef{f: l.f, target: l.target}] {
			count[l.m.name+"."+l.f.name]++
		}
		if err := j.setSelfLink(ctx, tx.q(), l); err != nil {
			return nil, err
		}
	}
	return count, nil
}

func (j *importJob) setSelfLink(ctx context.Context, q queryer, l selfLink) error {
	if !l.detached {
		return nil
	}
	region, args := j.t.d.geoIs(j.geo, []any{l.target, l.pk, j.id.String()})
	if _, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE %q SET %q = ? WHERE %q = ? AND tenant_id = ? AND %s`,
		l.m.table, l.f.column, l.m.pk.column, region), args...); err != nil {
		return fmt.Errorf("orm: Import: %s.%s setzen: %w", l.m.name, l.f.column, err)
	}
	return nil
}
