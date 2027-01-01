package orm

import (
	"context"
	"testing"
)

// Gleiche Aggregat-IDs verschiedener Mandanten dürfen in verschiedenen Regionen
// liegen: Die Heimat eines Aggregats gilt je Mandant.
func TestHeimatEinesAggregatsGiltJeMandant(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db, _ := geoTestDB(t, newTestStore(t), Region("eu-central"), Region("na"))
	a, b := neuerTenant(t, db, "A"), neuerTenant(t, db, "B")
	tk := ticketMitNotiz(t, db, inRegion(a, "eu-central"))
	m := db.reg.byName["Ticket"]
	// Zeile eines anderen Mandanten unter derselben ID, direkt in die Tabelle.
	fremd := func(aggSeq int64, geo string) {
		_, err := db.q().ExecContext(bg, `INSERT INTO ticket_events
			(aggregate_id, aggregate_seq, geo, event_id, occurred_at, type_id, data, tenant_id, seq)
			SELECT aggregate_id, ?, ?, ?, occurred_at, type_id, data, ?, ? FROM ticket_events
			WHERE aggregate_id = ? AND aggregate_seq = 1 AND tenant_id = ?`,
			aggSeq, geo, NewID().String(), b.String(), 100+aggSeq, tk.ID().String(), a.String())
		if err != nil {
			t.Fatal(err)
		}
	}
	fremd(0, "na")
	geo, err := db.aggregateGeo(bg, m, tk.ID().String(), a, "")
	if err != nil || geo != "eu-central" {
		t.Errorf("Heimat = %q (%v), erwartet eu-central", geo, err)
	}

	if !partitioniert(db) {
		return // ohne Partitionen gibt es je ID und Nummer nur eine Zeile
	}
	f := geoFilter{cond: `"tenant_id" = ?`, args: []any{a.String()}}
	if err := db.moveEvents(bg, db, m, f, "na"); err != nil {
		t.Fatal(err)
	}
	fremd(2, "eu-central")
	held, err := db.holdHome(bg, db.q(), m, tk.ID().String(), a, 2, "eu-central")
	if err != nil || held {
		t.Errorf("Zeile eines anderen Mandanten gilt als eigene Heimat: %v (%v)", held, err)
	}
}
