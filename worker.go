package orm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// regionWorker erledigt die Hintergrundarbeit einer Region in eigener Goroutine:
// Hängt sie, laufen die Worker der übrigen Regionen weiter. Die Maps berührt nur
// diese Goroutine.
type regionWorker struct {
	*DB
	region      string // "" = alle Regionen nacheinander
	wake        chan struct{}
	pausedUntil map[string]time.Time // pausierte Aufgaben
	maintained  map[*model]time.Time // letzter Snapshot-/Archivlauf
	projected   map[*model]bool      // seitdem neue Events projiziert
	reconciled  map[*model]bool      // Nachprojektion erledigt
}

func (d *DB) newRegionWorker(region string) *regionWorker {
	return &regionWorker{
		DB:          d,
		region:      region,
		wake:        make(chan struct{}, 1),
		pausedUntil: map[string]time.Time{},
		maintained:  map[*model]time.Time{},
		projected:   map[*model]bool{},
		reconciled:  map[*model]bool{},
	}
}

// regionWorkers liefert einen Worker je deklarierter Region. Ohne Partitionen
// kann keine Region für sich ausfallen, dann genügt einer für alle.
func (d *DB) regionWorkers() []*regionWorker {
	if !d.geoPartitioned() {
		return []*regionWorker{d.newRegionWorker("")}
	}
	var out []*regionWorker
	for _, r := range d.regionPlacements() {
		out = append(out, d.newRegionWorker(r.name))
	}
	return out
}

// eachRegion führt work für jede Region des Workers aus, jede mit eigener
// Frist: eine Region, die scheitert oder hängt, hält die übrigen nicht
// auf. Die Fehler kommen gesammelt zurück. Vor jeder Region wird die Lease
// erneuert; hat sie eine andere Instanz übernommen, bleibt die Region liegen.
func (w *regionWorker) eachRegion(ctx context.Context, m *model, lease, task string, work func(ctx context.Context, geo string) error) error {
	geos, err := w.workGeos(ctx, m, w.region)
	if err != nil {
		return err
	}
	var errs []error
	for _, geo := range geos {
		err := w.bounded(ctx, task, geo, func(ctx context.Context) error {
			if !w.tryLease(ctx, lease) {
				return nil
			}
			if w.faultHook != nil {
				if err := w.faultHook(ctx, geo); err != nil {
					return err
				}
			}
			return work(ctx, geo)
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("orm: %s, Region %s: %w", task, geo, err))
		}
	}
	return errors.Join(errs...)
}

func taskKey(task, geo string) string {
	if geo == "" {
		return task
	}
	return task + "|" + geo
}

// paused meldet, ob eine Aufgabe nach einem Fehler pausiert.
func (w *regionWorker) paused(key string) bool { return time.Now().Before(w.pausedUntil[key]) }

// bounded führt eine Worker-Aufgabe mit eigener Frist aus. Scheitert sie,
// setzt sie für regionPause aus: der nächste Durchlauf zahlt die Frist einer
// toten Region nicht noch einmal.
func (w *regionWorker) bounded(ctx context.Context, task, geo string, work func(ctx context.Context) error) error {
	key := taskKey(task, geo)
	if w.paused(key) {
		return nil
	}
	select {
	case w.workSlots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-w.workSlots }()
	wctx, cancel := context.WithTimeout(ctx, w.regionTimeout)
	defer cancel()
	err := withoutPanic(func() error { return work(wctx) })
	if err != nil && ctx.Err() == nil {
		w.pausedUntil[key] = time.Now().Add(w.regionPause)
		slog.Warn("orm: Worker-Aufgabe gescheitert, pausiert", "aufgabe", key, "pause", w.regionPause, "fehler", err)
	}
	return err
}

func (d *DB) wakeWorker() {
	d.workMu.Lock()
	defer d.workMu.Unlock()
	for _, w := range d.workers {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

func (d *DB) startLoop(ctx context.Context, wake <-chan struct{}, once func(context.Context)) {
	d.workerWG.Add(1)
	go func() {
		defer d.workerWG.Done()
		workerLoop(ctx, wake, once)
	}()
}

func workerLoop(ctx context.Context, wake <-chan struct{}, once func(context.Context)) {
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		once(ctx)
		select {
		case <-ctx.Done():
			return
		case <-wake:
			// Burst-Koaleszierung: kurz sammeln, damit EINE Projektions-
			// Transaktion viele Events abdeckt — sonst schiebt sich auf
			// SQLite zwischen jedes Append ein Worker-Commit (fsync).
			// Kostet Read-your-writes höchstens diese Spanne.
			select {
			case <-ctx.Done():
				return
			case <-time.After(15 * time.Millisecond):
			}
		case <-tick.C:
		}
	}
}

// heartbeatLoop hält das Lebenszeichen der Instanz — eigene Schleife, damit
// eine hängende Aufgabe den Herzschlag nicht anhält (sonst gälte die Instanz
// nach instanceTTL als beendet und FinalizeMigration sähe sie nicht mehr).
func (d *DB) heartbeatLoop(ctx context.Context) {
	defer d.beatWG.Done()
	tick := time.NewTicker(d.beatEvery)
	defer tick.Stop()
	lastPrune := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			bctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = d.heartbeat(bctx)
			if time.Since(lastPrune) >= instancePruneEvery {
				_ = d.pruneInstances(bctx)
				lastPrune = time.Now()
			}
			cancel()
		}
	}
}

// workerLeaseTTL: Aufgaben-Leases der Worker; Failover nach Ablauf.
const workerLeaseTTL = 15 * time.Second

// leaseRetryEvery: Abstand der Versuche, solange eine andere Instanz die
// Lease hält; jeder Versuch ist ein Schreibzugriff.
const leaseRetryEvery = time.Second

// Snapshots und Archiv gehen den Log seitenweise durch: nach neuen Events
// höchstens jede Sekunde, sonst (SnapshotMaxAge) alle zehn.
const (
	maintainBusy = time.Second
	maintainIdle = 10 * time.Second
)

// maintainBatch begrenzt, wie viele Aggregate ein Snapshot- oder Archivlauf
// bearbeitet; der nächste Lauf setzt fort.
const maintainBatch = 200

// maintenanceDue meldet, ob Snapshots und Archiv eines Models wieder dran sind.
func (w *regionWorker) maintenanceDue(m *model) bool {
	wait := maintainIdle
	if w.projected[m] {
		wait = maintainBusy
	}
	if time.Since(w.maintained[m]) < wait {
		return false
	}
	w.maintained[m], w.projected[m] = time.Now(), false
	return true
}

// Frist einer Worker-Aufgabe je Region (Projektion, Reaktor, Snapshot,
// Archiv) und Pause nach einem Fehler.
const (
	workerTaskTimeout = 30 * time.Second
	workerTaskPause   = 10 * time.Second
)

// tryLease nimmt/erneuert eine Worker-Lease. Der Halter merkt sich die
// Gültigkeit im Speicher und erneuert erst nach TTL/2 — eine Lease-
// Erneuerung ist eine SCHREIB-Transaktion und darf nicht bei jedem
// Worker-Durchlauf mit den Appends um den Schreiber konkurrieren.
// Failover unverändert: stirbt der Halter, übernimmt eine andere Instanz
// nach TTL-Ablauf; Close gibt Leases sofort frei. Die Worker aller Regionen
// teilen sich die Lease einer Aufgabe.
func (d *DB) tryLease(ctx context.Context, name string) bool {
	d.workMu.Lock()
	held := time.Now().Before(d.leaseUntil[name])
	wait := time.Now().Before(d.leaseRetry[name])
	d.workMu.Unlock()
	if held || wait {
		return held
	}
	ok, err := d.acquireLease(ctx, name, workerLeaseTTL)
	d.workMu.Lock()
	defer d.workMu.Unlock()
	if err != nil && time.Now().Before(d.leaseUntil[name]) {
		return true // der Worker einer anderen Region hat sie inzwischen erneuert
	}
	if err != nil || !ok {
		delete(d.leaseUntil, name)
		d.leaseRetry[name] = time.Now().Add(leaseRetryEvery)
		return false
	}
	d.leaseUntil[name] = time.Now().Add(workerLeaseTTL / 2)
	return true
}

// processOnce fährt einen Verarbeitungsdurchlauf: Projektionen, Snapshots,
// Archivierung, Reaktoren. Jede Aufgabe ist lease-koordiniert — clusterweit
// arbeitet genau eine Instanz daran. Fehler werden geschluckt und im nächsten
// Durchlauf erneut versucht (Checkpoints bleiben stehen — at-least-once).
func (w *regionWorker) processOnce(ctx context.Context) {
	if !w.migrated {
		return
	}
	for _, m := range w.reg.ordered {
		if m.kind == kindEventSourced && w.tryLease(ctx, "worker:es:"+m.table) {
			w.processModel(ctx, m)
		}
	}
	w.reactorMu.Lock()
	reactors := append([]*reactor(nil), w.reactors...)
	w.reactorMu.Unlock()
	for _, r := range reactors {
		if w.tryLease(ctx, "worker:view:"+r.name) {
			_ = w.processReactor(ctx, r)
		}
	}
}

func (w *regionWorker) processModel(ctx context.Context, m *model) {
	if !w.reconciled[m] {
		// Erst wenn die Nachprojektion durch ist, gilt sie als erledigt —
		// ein Fehler (Netz, Sperre) wird im nächsten Durchlauf erneut versucht.
		task := "reconcile:" + m.table
		err := w.bounded(ctx, task, w.region, func(ctx context.Context) error {
			return tolerateBroken("reconcile", m, w.reconcileProjection(ctx, m, w.region))
		})
		w.reconciled[m] = err == nil && !w.paused(taskKey(task, w.region))
	}
	_ = w.processProjection(ctx, m)
	if due := w.work.due("project", m.table, w.region); len(due) > 0 {
		_ = w.bounded(ctx, "retry:"+m.table, w.region, func(ctx context.Context) error {
			return w.retryDeferred(ctx, m, due)
		})
	}
	if !w.maintenanceDue(m) {
		return
	}
	_ = w.bounded(ctx, "snapshot:"+m.table, w.region, func(ctx context.Context) error {
		return tolerateBroken("snapshot", m, w.maybeSnapshot(ctx, m, w.region))
	})
	_ = w.bounded(ctx, "archive:"+m.table, w.region, func(ctx context.Context) error {
		return tolerateBroken("archive", m, w.maybeArchive(ctx, m, w.region))
	})
}

// tolerateBroken: Einzelne Aggregate sind vorgemerkt und halten die Aufgabe
// nicht an.
func tolerateBroken(task string, m *model, err error) error {
	if !isAggregateError(err) {
		return err
	}
	slog.Error("orm: Aggregate übergangen, sie werden nachgeholt", "aufgabe", task, "model", m.name, "fehler", err)
	return nil
}

// processDualWrite zieht Schreibvorgänge von Alt-Instanzen nach. Die Queue kennt
// keine Region, deshalb läuft das neben den Workern der Regionen.
func (d *DB) processDualWrite(ctx context.Context) {
	// Ohne eigene Replace-Schritte gibt es nichts abzuarbeiten, also auch keine Lease.
	if !d.migrated || len(d.replaces()) == 0 {
		return
	}
	keep := func() bool { return d.mayDrain(ctx) }
	if keep() {
		_ = d.drainDualWrite(ctx, keep)
	}
}
