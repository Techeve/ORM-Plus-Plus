package orm

import (
	"context"
	"fmt"
	"iter"
	"reflect"
)

// --- Live-Hub (Watch) ---

type watcher struct {
	m      *model
	tenant ID     // TenantFree: leer
	home   string // "" = alle Regionen
	ch     chan CloudEvent
}

// wants filtert vor dem Puffer: Fremde Events sollen ihn nicht füllen.
func (w *watcher) wants(m *model, ce CloudEvent) bool {
	return w.m == m && (!m.tenanted() || ce.Tenant == w.tenant) && (w.home == "" || ce.Geo == w.home)
}

func (d *DB) subscribe(m *model, tenant ID, home string) *watcher {
	w := &watcher{m: m, tenant: tenant, home: home, ch: make(chan CloudEvent, 256)}
	d.watchMu.Lock()
	d.watchers[w] = struct{}{}
	d.watchMu.Unlock()
	return w
}

func (d *DB) unsubscribe(w *watcher) {
	d.watchMu.Lock()
	delete(d.watchers, w)
	d.watchMu.Unlock()
}

// hasWatchers meldet, ob jemand auf dieses Model hört (Append spart sich
// sonst den CloudEvent-Envelope-Bau).
func (d *DB) hasWatchers(m *model) bool {
	d.watchMu.Lock()
	defer d.watchMu.Unlock()
	for w := range d.watchers {
		if w.m == m {
			return true
		}
	}
	return false
}

// publish verteilt ein committetes Event an die Watcher, die es sehen dürfen.
// Flüchtig: volle Empfänger verlieren Events (Verlässlichkeit kommt aus OnEvent).
func (d *DB) publish(m *model, ce CloudEvent) {
	d.watchMu.Lock()
	defer d.watchMu.Unlock()
	for w := range d.watchers {
		if !w.wants(m, ce) {
			continue
		}
		select {
		case w.ch <- ce:
		default:
		}
	}
}

// replayEvents liefert Events chunkweise ab den Positionen in delivered
// (je Geo) und hält delivered aktuell. emit=false bricht ab.
func (d *DB) replayEvents(ctx context.Context, q queryer, m *model, tenant ID, delivered map[string]int64, emit func(CloudEvent) bool) error {
	// Unter einer Heimatregion liest der Strom nur diese — ohne die
	// Frage an alle Partitionen, welche Regionen Events führen.
	geos := []string{d.homeGeoOr(ctx, m)}
	if geos[0] == "" {
		var err error
		if geos, err = d.eventGeos(ctx, q, m); err != nil {
			return err
		}
	}
	for _, geo := range geos {
		for limit := eventPage; ; {
			// Streams lesen transparent Hot + Archiv (alte Positionen).
			inGeo, args := d.geoIs(geo, nil)
			query := fmt.Sprintf(`SELECT %s FROM %s WHERE %s AND seq > ?`, esEventSelect(m), esEventsFrom(m, true), inGeo)
			args = append(args, delivered[geo])
			if m.tenanted() {
				query += ` AND tenant_id = ?`
				args = append(args, tenant.String())
			}
			query += fmt.Sprintf(` ORDER BY seq LIMIT %d`, limit)
			batch, err := d.fetchEventRows(ctx, q, m, query, args)
			if err != nil {
				return err
			}
			if len(batch) == 0 {
				break
			}
			limit = d.nextPage(limit, batch)
			for _, r := range batch {
				ce, err := d.readEvent(ctx, q, m, r)
				if err != nil {
					return err
				}
				if !emit(ce) {
					return nil
				}
				delivered[geo] = r.seq
			}
		}
	}
	return nil
}

// Stream liefert den Event-Strom über alle Aggregate eines Models als
// CloudEvents. Ordnung: strikt pro Aggregat, monoton pro Geo — keine
// Totalordnung über Regionen. orm.From(pos) startet nach einer Position.
func Stream[T any](ctx context.Context, h Handle, opts ...StreamOption) iter.Seq2[CloudEvent, error] {
	return func(yield func(CloudEvent, error) bool) {
		d := h.db()
		m := d.reg.models[reflect.TypeFor[T]()]
		if m == nil || m.kind != kindEventSourced {
			yield(CloudEvent{}, fmt.Errorf("orm: Stream[%T]: kein registriertes EventSourced-Model", *new(T)))
			return
		}
		tenant, err := d.esTenant(ctx, m)
		if err != nil {
			yield(CloudEvent{}, err)
			return
		}
		var so streamOpts
		for _, o := range opts {
			o(&so)
		}
		delivered := map[string]int64{}
		for g, s := range so.from.seqs {
			delivered[g] = s
		}
		if err := d.replayEvents(ctx, readQ(h), m, tenant, delivered, func(ce CloudEvent) bool {
			return yield(ce, nil)
		}); err != nil {
			yield(CloudEvent{}, err)
		}
	}
}

// Watch liefert einen flüchtigen Live-Strom committeter Events — für
// verbundene Clients (SSE/WebSocket). Wer nicht zuhört, verpasst nichts
// Dauerhaftes; der verlässliche Pfad ist OnEvent. Der Kanal schließt,
// wenn ctx endet. Ohne Tenant im Context (bei tenant-gebundenen Modellen)
// bleibt der Kanal leer und schließt sofort (fail-closed).
func Watch[T any](ctx context.Context, h Handle, opts ...StreamOption) <-chan CloudEvent {
	out := make(chan CloudEvent, 64)
	d := h.db()
	m := d.reg.models[reflect.TypeFor[T]()]
	if m == nil || m.kind != kindEventSourced {
		close(out)
		return out
	}
	tenant, err := d.esTenant(ctx, m)
	if err != nil {
		close(out)
		return out
	}
	var so streamOpts
	for _, o := range opts {
		o(&so)
	}
	w := d.subscribe(m, tenant, d.homeGeoOr(ctx, m))
	go func() {
		defer close(out)
		defer d.unsubscribe(w)
		delivered := map[string]int64{}
		for g, s := range so.from.seqs {
			delivered[g] = s
		}
		// Nachzügler ab der Position aus dem Log, dann live weiter.
		if len(so.from.seqs) > 0 {
			_ = d.replayEvents(ctx, d.qr(), m, tenant, delivered, func(ce CloudEvent) bool {
				select {
				case out <- ce:
					return true
				case <-ctx.Done():
					return false
				}
			})
		}
		for {
			select {
			case <-ctx.Done():
				return
			case ce := <-w.ch:
				// Nur gegen die Wiedergabe abgleichen: gleichzeitige Appends
				// melden sich nicht unbedingt in der Reihenfolge ihrer Sequenz.
				if ce.Sequence <= delivered[ce.Geo] {
					continue
				}
				select {
				case out <- ce:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out
}
