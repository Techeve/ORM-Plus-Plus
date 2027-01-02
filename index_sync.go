package orm

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Der Abgleich bringt die Indizes der Datenbank in die deklarierte Form. Er läuft
// nach Migrate und hält den Betrieb nicht auf; fremde Indizes bleiben unberührt.

const (
	indexLease   = "indexes"
	partColsMax  = 24 // Anteil der Spalten im Namen eines Teil-Index
	indexRetryIn = time.Minute
	// indexRetryMax: so viele Abstände liegen höchstens zwischen zwei Versuchen.
	indexRetryMax = 60
)

// indexState ist ein Index, wie ihn der Katalog kennt.
type indexState struct {
	table    string
	cols     []string // "" für einen Ausdruck
	unique   bool
	valid    bool // fertig gebaut
	attached bool // Teil eines Index der partitionierten Tabelle
	placed   bool // jeder Partitions-Index liegt im Tablespace seiner Partition
	special  bool // Teil-Index oder NULLS NOT DISTINCT: nie die deklarierte Form
}

func (st indexState) fits(s indexSpec) bool {
	return sameName(st.table, s.table) && st.unique == s.unique && st.valid && st.placed && !st.special &&
		slices.EqualFunc(st.cols, s.catalogCols(), sameName)
}

// enforces: die Regel von s gilt schon. Wo ein Teil-Index liegt, ändert daran nichts.
func (st indexState) enforces(s indexSpec) bool {
	st.placed = true
	return st.fits(s)
}

// newNamesFirst stellt Indizes mit freiem Namen vor die, die einen vorhandenen
// ersetzen: übernimmt eine neue Regel einen Namen, steht die alte dann schon.
func newNamesFirst(specs []indexSpec, have map[string]indexState) []indexSpec {
	slices.SortStableFunc(specs, func(a, b indexSpec) int {
		_, oldA := have[a.name]
		_, oldB := have[b.name]
		switch {
		case oldA == oldB:
			return 0
		case oldA:
			return 1
		}
		return -1
	})
	return specs
}

// scanIndexes liest eine Zeile je Index-Spalte, in Spaltenreihenfolge.
func scanIndexes(q queryer, query string) (map[string]indexState, error) {
	type indexColumn struct {
		index, column string
		state         indexState
	}
	found, err := readCatalog(bgCtx(), q, func(rows *sql.Rows) (c indexColumn, err error) {
		st := &c.state
		err = rows.Scan(&c.index, &st.table, &st.unique, &st.valid, &st.attached, &st.placed, &st.special, &c.column)
		return c, err
	}, query)
	if err != nil {
		return nil, err
	}
	out := map[string]indexState{}
	for _, c := range found {
		c.state.cols = append(out[c.index].cols, c.column)
		out[c.index] = c.state
	}
	return out, nil
}

// indexHash kennzeichnet alles, was beim Tausch eines Index entsteht.
func indexHash(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:8])
}

// swapName ist der Zwischenname, unter dem der Ersatz für name entsteht.
func swapName(name string) string { return "ixn_" + indexHash(name) }

// partIndexName benennt den Teil-Index einer Partition: Partition, Spalten, Hash
// des Index. Ein früherer Tausch hat den Namen vielleicht schon vergeben.
func partIndexName(partition string, s indexSpec, have map[string]indexState) string {
	cols := "_" + clipName(strings.Join(s.columns(), "_"), partColsMax)
	for n := 1; ; n++ {
		suffix := cols
		if n > 1 {
			suffix += "_" + strconv.Itoa(n)
		}
		suffix += "_" + indexHash(s.name)
		head := partition
		if len(head)+len(suffix) > pgMaxName {
			head = hashedName(partition, pgMaxName-len(suffix))
		}
		if _, taken := have[head+suffix]; !taken {
			return head + suffix
		}
	}
}

// indexSync ist der Zustand des Abgleichs einer Instanz.
type indexSync struct {
	mu   sync.Mutex // schützt want, err und hopeless
	want []indexSpec
	err  string
	// hopeless: Indizes, die an vorhandenen Werten scheitern, je mit Grund.
	hopeless map[string]string

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (x *indexSync) declare(want []indexSpec) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.want, x.err, x.hopeless = want, "", map[string]string{}
}

// giveUp merkt sich einen Index, den kein neuer Versuch anlegt.
func (x *indexSync) giveUp(name string, cause error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.hopeless[name] = cause.Error()
	slog.Warn("orm: Index kann nicht entstehen", "fehler", cause)
}

// open sind die Indizes aus todo, bei denen sich ein Versuch lohnt.
func (x *indexSync) open(todo []indexSpec) []indexSpec {
	x.mu.Lock()
	defer x.mu.Unlock()
	return slices.DeleteFunc(todo, func(s indexSpec) bool { return x.hopeless[s.name] != "" })
}

func (x *indexSync) setWant(want []indexSpec) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.want = want
}

func (x *indexSync) note(err error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.err = ""
	if err != nil {
		x.err = err.Error()
		slog.Warn("orm: Abgleich der Indizes gescheitert", "fehler", err)
	}
}

func (x *indexSync) state() ([]indexSpec, string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	msgs := slices.Sorted(maps.Values(x.hopeless))
	if x.err != "" {
		msgs = append(msgs, x.err)
	}
	return x.want, strings.Join(msgs, "\n")
}

// wantedIndexes sind die Indizes aller Models samt Event-Log und Archiv.
func (d *DB) wantedIndexes() ([]indexSpec, error) { return d.indexesOf(d.reg.ordered) }

// indexesOf leitet die Indizes aus der tatsächlichen Ablage der Tabellen ab.
func (d *DB) indexesOf(models []*model) ([]indexSpec, error) {
	var want []indexSpec
	for _, m := range models {
		part, err := d.physicallyPartitioned(m)
		if err != nil {
			return nil, err
		}
		want = append(want, modelIndexes(m, part)...)
		if m.kind == kindEventSourced {
			want = append(want, eventIndexes(m)...)
		}
	}
	return want, nil
}

// pendingIndexes nennt die Indizes, die nicht in der deklarierten Form stehen
// oder von deren Tausch noch ein Zwischenindex liegt.
func (d *DB) pendingIndexes(q queryer, want []indexSpec) ([]indexSpec, error) {
	have, err := d.dial.indexes(q)
	if err != nil {
		return nil, fmt.Errorf("orm: Indizes lesen: %w", err)
	}
	var todo []indexSpec
	for _, s := range want {
		s = s.besides(have)
		if rest, ok := have[swapName(s.name)]; ok && sameName(rest.table, s.table) || !have[s.name].fits(s) {
			todo = append(todo, s)
		}
	}
	return newNamesFirst(todo, have), nil
}

// syncIndexes tauscht, was abweicht. Scheitert ein Aufbau, bleiben auf seiner
// Tabelle die vorhandenen Indizes stehen: Der Ersatz nähme vielleicht den weg,
// der eine noch fehlende Regel hält. Neue entstehen weiter. Migriert eine neuere Ausgabe, gehören die Indizes ihr.
func (d *DB) syncIndexes(ctx context.Context, want []indexSpec) error {
	st, err := d.readSchemaState(ctx)
	if err != nil || max(st.current, st.target) > d.schemaVersion {
		return err
	}
	todo, err := d.pendingIndexes(d.q(), want)
	if err != nil {
		return err
	}
	have, err := d.dial.indexes(d.q())
	if err != nil {
		return err
	}
	var errs []error
	failed := map[string]bool{}
	for _, s := range d.indexes.open(todo) {
		if _, replaces := have[s.name]; replaces && failed[s.table] {
			continue
		}
		built, err := d.syncIndex(ctx, s)
		failed[s.table] = failed[s.table] || !built
		if err != nil {
			errs = append(errs, err)
		}
		if ctx.Err() != nil {
			break
		}
	}
	return errors.Join(errs...)
}

// syncIndex baut einen Index. Passen vorhandene Werte nicht hinein, gibt der
// Abgleich ihn auf, statt die ganze Tabelle immer wieder zu lesen.
func (d *DB) syncIndex(ctx context.Context, s indexSpec) (built bool, err error) {
	switch err := d.dial.swapIndex(ctx, d, s); {
	case err == nil:
		return true, nil
	case entryTooLarge(err):
		d.indexes.giveUp(s.name, d.tooLongValues(ctx, s, err))
		return false, nil
	default:
		return false, fmt.Errorf("orm: Index %s auf %s: %w", s.name, s.table, constraintErr(err, ErrInvalidReference))
	}
}

// syncStep versucht einen Abgleich; nur eine Instanz baut zur selben Zeit, und
// keine, solange eine ältere Ausgabe lebt: YugabyteDB bräche deren Abfragen ab.
// fertig: nichts ist mehr zu tun.
func (d *DB) syncStep(ctx context.Context, want []indexSpec) (fertig bool, err error) {
	todo, err := d.pendingIndexes(d.q(), want)
	if todo = d.indexes.open(todo); err != nil || len(todo) == 0 {
		return err == nil, err
	}
	if old, _, err := d.livingInstance(ctx, "format", formatRepeatsRead); err != nil || old != "" {
		return false, err
	}
	ok, err := d.acquireLease(ctx, indexLease, migrationLeaseTTL)
	if err != nil || !ok {
		return false, err
	}
	held, release := d.holdLease(ctx, indexLease, migrationLeaseTTL)
	defer release()
	err = d.syncIndexes(held, todo)
	return err == nil, err
}

// syncUntilDone wartet nach jedem Fehlschlag länger: ein Aufbau, der an Dubletten
// scheitert, liest jedes Mal die ganze Tabelle.
func (d *DB) syncUntilDone(ctx context.Context, models []*model) {
	pause := d.indexRetry
	for {
		done, err := d.syncDeclared(ctx, models)
		if ctx.Err() != nil {
			return
		}
		d.indexes.note(err)
		if done {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
		if err != nil {
			pause = min(2*pause, indexRetryMax*d.indexRetry)
		} else {
			pause = d.indexRetry
		}
	}
}

// syncDeclared leitet das Soll je Versuch neu ab und vergleicht es nach dem
// Aufbau noch einmal: Ein Umbau kann die Tabellen vorher oder währenddessen
// anders abgelegt haben.
func (d *DB) syncDeclared(ctx context.Context, models []*model) (bool, error) {
	want, err := d.indexesOf(models)
	if err != nil {
		return false, err
	}
	d.indexes.setWant(want)
	if done, err := d.syncStep(ctx, want); err != nil || !done {
		return false, err
	}
	now, err := d.indexesOf(models)
	return err == nil && reflect.DeepEqual(now, want), err
}

// startIndexSync steht am Ende von Migrate. SQLite gleicht sofort ab, die
// Server-Backends im Hintergrund.
func (d *DB) startIndexSync(ctx context.Context) error {
	want, err := d.wantedIndexes()
	if err != nil {
		return err
	}
	d.indexes.declare(want)
	if d.dial.name() == "sqlite" {
		d.indexes.note(d.syncIndexes(ctx, want))
		return nil
	}
	// Eigener Context: der von Migrate endet mit dem Aufruf.
	bg, cancel := context.WithCancel(context.Background())
	d.indexes.cancel = cancel
	models := slices.Clone(d.reg.ordered) // eine Kopie: Register darf weiterlaufen
	d.indexes.wg.Go(func() { d.syncUntilDone(bg, models) })
	return nil
}

func (d *DB) stopIndexSync() {
	if d.indexes.cancel == nil {
		return
	}
	d.indexes.cancel()
	d.indexes.wg.Wait()
	d.indexes.cancel = nil
}

func (d *DB) indexHealth() (IndexHealth, error) {
	want, last := d.indexes.state()
	h := IndexHealth{Declared: len(want), Err: last}
	todo, err := d.pendingIndexes(d.qr(), want)
	for _, s := range todo {
		h.Pending = append(h.Pending, s.name)
	}
	return h, err
}
