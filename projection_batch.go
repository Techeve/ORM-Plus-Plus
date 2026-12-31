package orm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
)

// Die Projektion faltet außerhalb der Schreibtransaktion und schreibt wenige
// Aggregate auf einmal: Appends warten so nie auf das Falten.

// projectRegion bringt das Read-Model einer Region auf den Stand des Logs. Läuft
// die Frist ab, ist der nächste Stapel halb so groß.
func (w *regionWorker) projectRegion(ctx context.Context, m *model, consumer, geo string) error {
	key := workKey{"batch", m.table, geo}
	progressed := false
	for {
		limit := w.work.batch(key)
		done, events, err := w.projectRegionBatch(ctx, m, consumer, geo, limit)
		switch {
		case errors.Is(err, errCheckpointMoved):
			continue
		case err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded):
			w.work.setBatch(key, max(events, 2)/2)
			if progressed {
				return nil
			}
			return err
		case err != nil:
			return err
		}
		w.work.setBatch(key, 2*limit)
		if done {
			return nil
		}
		progressed = true
	}
}

func (w *regionWorker) projectRegionBatch(ctx context.Context, m *model, consumer, geo string,
	limit int) (done bool, events int, err error) {
	cp, err := w.claimCheckpoint(ctx, m, consumer, geo)
	if err != nil {
		return false, limit, err
	}
	touched, err := w.readTouched(ctx, m, geo, cp.seq, limit)
	if err != nil || touched.events == 0 {
		return true, limit, err
	}
	w.projected[m] = true
	behind, err := w.behind(ctx, m, geo, touched.refs, touched.top)
	if err != nil {
		return false, touched.events, err
	}
	broken, err := w.projectRefs(ctx, m, geo, behind, nil)
	if err != nil {
		return false, touched.events, err
	}
	logBroken(m, broken)
	err = advanceCheckpoint(ctx, w.q(), m, consumer, geo, cp, touched.last)
	return touched.events < limit, touched.events, err
}

func logBroken(m *model, broken []error) {
	if len(broken) > 0 {
		slog.Error("orm: Aggregate nicht projiziert, sie werden nachgeholt",
			"model", m.name, "anzahl", len(broken), "fehler", errors.Join(broken[:min(len(broken), 3)]...))
	}
}

// touched sind die Aggregate eines Stapels von Events.
type touched struct {
	refs   []aggRef
	top    map[aggRef]int64 // höchste Aggregat-Sequenz im Stapel
	last   int64            // Geo-Sequenz des letzten Events
	events int
}

func (d *DB) readTouched(ctx context.Context, m *model, geo string, after int64, limit int) (touched, error) {
	t := touched{top: map[aggRef]int64{}}
	inGeo, args := d.geoIs(geo, nil)
	query := fmt.Sprintf(`SELECT %s, seq, aggregate_seq FROM %q WHERE %s AND seq > ? ORDER BY seq LIMIT %d`,
		aggColumns(m, ""), esEventsTable(m), inGeo, limit)
	rows, err := d.qr().QueryContext(ctx, query, append(args, after)...)
	if err != nil {
		return t, err
	}
	defer rows.Close()
	for rows.Next() {
		var aggSeq int64
		ref, err := scanAggRef(m, rows, &t.last, &aggSeq)
		if err != nil {
			return t, err
		}
		if _, seen := t.top[ref]; !seen {
			t.refs = append(t.refs, ref)
		}
		t.top[ref] = max(t.top[ref], aggSeq)
		t.events++
	}
	return t, rows.Err()
}

// behind sind die Aggregate, deren Read-Model-Zeile fehlt oder hinter top steht.
// Append schreibt die Zeile selbst, meist bleibt nichts zu tun.
func (d *DB) behind(ctx context.Context, m *model, geo string, refs []aggRef, top map[aggRef]int64) ([]aggRef, error) {
	cols := `"id"`
	if m.tenanted() {
		cols += `, "tenant_id"`
	}
	ids := make([]string, len(refs))
	for i, ref := range refs {
		ids[i] = ref.id
	}
	have := map[aggRef]int64{}
	for in, args := range inIDs(ids) {
		query := fmt.Sprintf(`SELECT %s, "aggregate_seq" FROM %q WHERE "id"%s%s`, cols, m.table, in, andRegion("geo", geo))
		if err := d.readVersions(ctx, m, query, args, have); err != nil {
			return nil, err
		}
	}
	return slices.DeleteFunc(slices.Clone(refs), func(ref aggRef) bool {
		version, ok := have[ref]
		return ok && version >= top[ref]
	}), nil
}

func (d *DB) readVersions(ctx context.Context, m *model, query string, args []any, into map[aggRef]int64) error {
	rows, err := d.qr().QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var version int64
		ref, err := scanAggRef(m, rows, &version)
		if err != nil {
			return err
		}
		into[ref] = version
	}
	return rows.Err()
}

// folded ist ein gefaltetes Aggregat vor dem Schreiben.
type folded struct {
	aggRef
	geo     string
	state   reflect.Value
	version int64
}

// projectRefs projiziert Aggregate, je foldChunk in einer kurzen Transaktion.
// Die nicht faltbaren sind vorgemerkt und kommen als Fehler zurück. written
// meldet, wie weit die Liste geschrieben ist.
func (d *DB) projectRefs(ctx context.Context, m *model, region string, refs []aggRef,
	written func(done int)) (broken []error, err error) {
	key := workKey{"project", m.table, region}
	done := 0
	for chunk := range slices.Chunk(refs, d.foldChunk) {
		var ready []folded
		for _, ref := range chunk {
			f, err := d.foldRef(ctx, m, ref, region)
			switch {
			case isAggregateError(err):
				d.work.postpone(key, ref, d.regionPause)
				broken = append(broken, err)
			case err != nil:
				return broken, err
			default:
				ready = append(ready, f)
			}
		}
		failed, err := d.writeFolded(ctx, m, key, ready)
		if err != nil {
			return broken, err
		}
		broken = append(broken, failed...)
		if done += len(chunk); written != nil {
			written(done)
		}
	}
	return broken, nil
}

func (d *DB) foldRef(ctx context.Context, m *model, ref aggRef, region string) (out folded, err error) {
	err = guarded(ref, func(ref aggRef) error {
		return d.ownDeadline(ctx, func(ctx context.Context) error {
			id, err := ParseID(ref.id)
			if err != nil {
				return aggregateFault(err)
			}
			geo, err := d.aggregateGeo(ctx, m, ref.id, ref.tenant, region)
			if err != nil {
				return err
			}
			inst := reflect.New(m.goType)
			agg := wireAggregate(m, inst.Interface(), d, id)
			err = d.foldStepwise(ctx, m, agg, ref.tenant, geo)
			out = folded{aggRef: ref, geo: geo, state: inst.Elem(), version: agg.version}
			return err
		})
	})
	return out, err
}

// writeFolded schreibt die Stände. Ein Aggregat, dessen Event inzwischen nicht
// mehr in der Region liegt, bleibt weg: Ein Umzug hat es verlegt.
func (d *DB) writeFolded(ctx context.Context, m *model, key workKey, ready []folded) (broken []error, err error) {
	if len(ready) == 0 {
		return nil, nil
	}
	lost := map[aggRef]bool{}
	err = d.Tx(ctx, func(tx Tx) (err error) {
		broken, err = eachAggregate(ctx, tx, ready, func(f folded) error {
			err := d.writeState(ctx, tx.q(), m, f)
			lost[f.aggRef] = err != nil
			return err
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	for _, f := range ready {
		if lost[f.aggRef] {
			d.work.postpone(key, f.aggRef, d.regionPause)
		} else {
			d.work.resolved(key, f.aggRef)
		}
	}
	return broken, nil
}

func (d *DB) writeState(ctx context.Context, q queryer, m *model, f folded) error {
	if f.version == 0 {
		return nil
	}
	held, err := d.holdHome(ctx, q, m, f.id, f.tenant, f.version, f.geo)
	if err != nil || !held {
		return err
	}
	return d.upsertReadModel(ctx, q, m, f.id, f.tenant, f.geo, f.state, f.version)
}

// retryDeferred holt vorgemerkte Aggregate nach, deren Pause um ist.
func (w *regionWorker) retryDeferred(ctx context.Context, m *model, due map[string][]aggRef) error {
	for region, refs := range due {
		broken, err := w.projectRefs(ctx, m, region, refs, nil)
		if err != nil {
			return err
		}
		logBroken(m, broken)
	}
	return nil
}

// foldStepwise faltet ein Aggregat der Region geo. Nach je foldStep Events
// sichert es einen Snapshot: So kommt auch ein sehr langes über mehrere
// Versuche an.
func (d *DB) foldStepwise(ctx context.Context, m *model, agg *Aggregate, tenant ID, geo string) error {
	if !m.snapshots() {
		return d.foldInto(ctx, d.qr(), m, agg, tenant, geo, 0, nil)
	}
	if len(d.regions) == 0 {
		geo = ""
	}
	if err := d.loadSnapshot(ctx, d.qr(), m, agg, tenant, geo, 0); err != nil && !errors.Is(err, errSnapshotIncomplete) {
		return err
	}
	for {
		upTo := agg.version + d.foldStep
		err := d.foldEvents(ctx, d.qr(), m, agg, tenant, geo, upTo, nil)
		if err == nil && agg.version == upTo {
			if err := d.keepSnapshot(ctx, m, agg, tenant, geo); err != nil {
				return err
			}
			continue
		}
		if err == nil { // Der Rest ohne Obergrenze: Nur so fällt eine Lücke dahinter auf.
			err = d.foldEvents(ctx, d.qr(), m, agg, tenant, geo, 0, nil)
		}
		if errors.Is(err, errGeoGap) {
			agg.reset()
			return d.foldStepwise(ctx, m, agg, tenant, "")
		}
		return err
	}
}

// keepSnapshot sichert den Stand bei seinem Aggregat: Das Geo kommt aus dem
// Event-Log (Hot, sonst Archiv), gepinnt seit dem ersten Event.
func (d *DB) keepSnapshot(ctx context.Context, m *model, agg *Aggregate, tenant ID, region string) error {
	geo, err := d.aggregateGeo(ctx, m, agg.id.String(), tenant, region)
	if err != nil {
		return err
	}
	return d.Tx(ctx, func(tx Tx) error {
		return d.saveSnapshot(ctx, tx.q(), m, agg, tenant, geo)
	})
}
