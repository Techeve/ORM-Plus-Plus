package orm

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
)

// judgeUnseen beurteilt Ziele, die der Strom nicht enthält.
func (j *importJob) judgeUnseen(ctx context.Context, unseen map[*model][]rowRef) error {
	for m, refs := range unseen {
		if err := j.judgeMissing(ctx, j.t.d.qr(), m, refs); err != nil {
			return err
		}
	}
	return nil
}

// checkRowOwners lehnt Zeilen ab, deren ID schon einem anderen Tenant gehört, gleich
// in welcher Region.
func (j *importJob) checkRowOwners(ctx context.Context, q queryer, rows []pendingRow) error {
	ids := map[*model][]string{}
	for _, row := range rows {
		ids[row.m] = append(ids[row.m], row.pk())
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

// claimIDs sperrt und prüft in der Transaktion eines Stapels die Schlüssel, die die
// Datenbank nicht selbst über alle Tenants eindeutig hält.
func (j *importJob) claimIDs(ctx context.Context, q queryer, p *pending) error {
	var regional []pendingRow
	for _, row := range p.rows {
		if j.t.d.partModel(row.m) {
			regional = append(regional, row)
		}
	}
	if len(p.events)+len(regional) == 0 {
		return nil
	}
	if err := lockAggregateIDs(ctx, q); err != nil {
		return err
	}
	if err := j.checkRowOwners(ctx, q, regional); err != nil {
		return err
	}
	return j.checkAggregateOwners(ctx, q, p)
}

// checkEventIDs: Kein anderer Tenant darf eine Ereignis-ID des Stroms tragen. Ein
// Durchgang durch Log und Archiv, einen Index darauf gibt es nicht. where
// beschränkt, welche anderen Tenants zählen.
func (j *importJob) checkEventIDs(ctx context.Context, q queryer, ids map[ID]bool, where string) error {
	if len(ids) == 0 {
		return nil
	}
	for _, m := range j.t.d.reg.ordered {
		if m.kind != kindEventSourced || !m.tenanted() {
			continue
		}
		if err := j.checkLogIDs(ctx, q, m, ids, where); err != nil {
			return err
		}
	}
	return nil
}

func (j *importJob) checkLogIDs(ctx context.Context, q queryer, m *model, ids map[ID]bool, where string) error {
	rows, err := q.QueryContext(ctx,
		fmt.Sprintf(`SELECT event_id FROM %s WHERE tenant_id <> ?%s`, esEventsFrom(m, true), where), j.id.String())
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id ID
		if err := rows.Scan(&id); err != nil {
			return err
		}
		if ids[id] {
			return fmt.Errorf("orm: Import: Ereignis %s gehört einem anderen Tenant: %w", id, ErrUniqueConflict)
		}
	}
	return rows.Err()
}

// recheckEventIDs prüft vor dem Freigeben noch einmal: Ein gleichzeitiger Import
// kann dieselben IDs geschrieben haben. Wer noch importiert, zählt nicht, er
// prüft selbst, sobald er fertig ist.
func (j *importJob) recheckEventIDs(ctx context.Context, q queryer) error {
	if len(j.eventIDs) == 0 {
		return nil
	}
	if err := lockAggregateIDs(ctx, q); err != nil {
		return err
	}
	return j.checkEventIDs(ctx, q, j.eventIDs,
		` AND tenant_id NOT IN (SELECT tenant_id FROM ormpp_tenant_imports)`)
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

// streamKey ist der Schlüssel einer Zeile oder eines Aggregats; id ist eine geprüfte ID.
func streamKey(m *model, id string) importKey {
	parsed, _ := ParseID(id)
	return importKey{m, parsed}
}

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

// judgeMissing entscheidet über Ziele, die weder der Import noch der Tenant hat.
// Ein verwaister Verweis aus dem Bestand geht durch; abgelehnt wird, was einem
// anderen Tenant gehört oder was der Fremdschlüssel ohnehin ablehnt.
func (j *importJob) judgeMissing(ctx context.Context, q queryer, m *model, missing []rowRef) error {
	targets := map[*field][]string{}
	for _, ref := range missing {
		// Ohne Fremdschlüssel kann der Bestand verwaiste Verweise enthalten.
		if ref.f.hasFK {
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
func (j *importJob) checkRefs(ctx context.Context, tx Tx, p *pending) (map[string]int, error) {
	batches := map[*model]*refBatch{}
	inBatch := map[importKey]bool{}
	for _, e := range p.events {
		inBatch[importKey{e.m, e.agg}] = true
	}
	rows := p.rows
	for _, row := range rows {
		for _, ref := range row.refs() {
			if ref.f.ref != row.m && !inBatch[streamKey(ref.f.ref, ref.target)] {
				j.refBatch(batches, row.m).add(row.m, ref.f, ref.target)
			}
		}
		inBatch[streamKey(row.m, row.pk())] = true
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
	pk, target ID
	detached   bool // die Zeile steht noch ohne den Verweis in der Datenbank
	early      bool // Probelauf: das Ziel stand noch nicht im Strom
}

// takeSelfLinks merkt sich die Selbstverweise der Zeile und nimmt sie bis zum Ende
// aus ihr heraus. Ein Pflichtverweis zeigt solange auf die Zeile selbst, außer er
// zählt für eine unique-Regel.
func (p pendingRow) takeSelfLinks() []selfLink {
	var links []selfLink
	pk := streamKey(p.m, p.pk()).id
	for _, ref := range p.refs() {
		if ref.f.ref != p.m {
			continue
		}
		unique := slices.ContainsFunc(p.m.uniqueRules(), func(rule []*field) bool { return slices.Contains(rule, ref.f) })
		l := selfLink{m: p.m, f: ref.f, pk: pk, target: streamKey(p.m, ref.target).id, detached: ref.f.nullable || !unique}
		if l.detached {
			var placeholder any
			if !ref.f.nullable {
				placeholder = p.pk()
			}
			p.vals[slices.Index(p.m.fields, ref.f)] = placeholder
		}
		links = append(links, l)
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
		found, err := foreignID(ctx, q, l.m.table, l.m.pk.column, j.id, []string{l.target.String()})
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
		j.refBatch(batches, l.m).add(l.m, l.f, l.target.String())
	}
	orphans, err := j.lookupRefs(ctx, tx, batches)
	if err != nil {
		return nil, err
	}
	count := map[string]int{}
	for _, l := range links {
		if orphans[rowRef{f: l.f, target: l.target.String()}] {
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
	region, args := j.t.d.geoIs(j.geo, []any{l.target.String(), l.pk.String(), j.id.String()})
	if _, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE %q SET %q = ? WHERE %q = ? AND tenant_id = ? AND %s`,
		l.m.table, l.f.column, l.m.pk.column, region), args...); err != nil {
		return fmt.Errorf("orm: Import: %s.%s setzen: %w", l.m.name, l.f.column, err)
	}
	return nil
}
