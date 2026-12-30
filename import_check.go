package orm

import (
	"context"
	"fmt"
	"slices"
)

// foreignID liefert eine der ids, die in der Tabelle schon einem anderen Tenant
// gehört ("" = keine). Gesucht wird über alle Regionen.
func foreignID(ctx context.Context, q queryer, table, column string, tenant ID, ids []string) (string, error) {
	for in, args := range inIDs(ids) {
		found, err := queryStrings(ctx, q, fmt.Sprintf(`SELECT %q FROM %q WHERE %q%s AND tenant_id <> ? LIMIT 1`,
			column, table, column, in), append(args, tenant.String()))
		if err != nil || len(found) > 0 {
			return append(found, "")[0], err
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

// checkAggregateOwners lehnt Aggregate ab, die schon einem anderen Tenant gehören.
func (j *importJob) checkAggregateOwners(ctx context.Context, q queryer, p *pending) error {
	for m, ids := range p.aggregates() {
		// Hot-Log vor Archiv: in dieser Richtung verschiebt die Archivierung.
		for _, source := range [][2]string{
			{esEventsTable(m), "aggregate_id"}, {esArchiveTable(m), "aggregate_id"},
			{esSnapsTable(m), "aggregate_id"}, {m.table, m.pkColumn()},
		} {
			found, err := foreignID(ctx, q, source[0], source[1], j.id, ids)
			if err != nil {
				return err
			}
			if found != "" {
				return fmt.Errorf("orm: Import: Aggregat %s %s gehört einem anderen Tenant: %w",
					m.name, found, ErrUniqueConflict)
			}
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
