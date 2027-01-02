package orm

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Schrittweiten der Hintergrundarbeit. Kleine Schritte halten Transaktionen kurz
// und machen auch unter einer Frist Fortschritt.
const (
	aggregateTaskTimeout = workerTaskTimeout / 3
	foldStepEvents       = 1000
	foldChunkAggregates  = 32
	archiveSliceEvents   = 1000
	deferralMax          = time.Hour
)

// workKey benennt eine Aufgabe eines Models in einer Region.
type workKey struct{ task, table, region string }

// workState sind Merkpositionen, Stapelgrößen und zurückgestellte Aggregate.
// Sie gelten je Instanz und beginnen mit jedem Start neu.
type workState struct {
	mu       sync.Mutex
	cursors  map[workKey]string
	batches  map[workKey]int
	maxBatch int // Events je Projektionsschritt, höchstens
	deferred map[workKey]map[aggRef]deferral
}

type deferral struct {
	attempts int
	next     time.Time
}

func (s *workState) cursor(key workKey) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cursors[key]
}

func (s *workState) setCursor(key workKey, after string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cursors == nil {
		s.cursors = map[workKey]string{}
	}
	s.cursors[key] = after
}

// batch ist die Zahl der Events, die ein Projektionsschritt liest.
func (s *workState) batch(key workKey) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n := s.batches[key]; n > 0 {
		return n
	}
	return s.maxBatch
}

func (s *workState) setBatch(key workKey, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.batches == nil {
		s.batches = map[workKey]int{}
	}
	s.batches[key] = min(max(n, 1), s.maxBatch)
}

// postpone merkt ein gescheitertes Aggregat vor, mit wachsenden Abständen.
func (s *workState) postpone(key workKey, ref aggRef, pause time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deferred == nil {
		s.deferred = map[workKey]map[aggRef]deferral{}
	}
	if s.deferred[key] == nil {
		s.deferred[key] = map[aggRef]deferral{}
	}
	d := s.deferred[key][ref]
	d.next = time.Now().Add(min(pause<<min(d.attempts, 10), deferralMax))
	d.attempts++
	s.deferred[key][ref] = d
}

func (s *workState) resolved(key workKey, ref aggRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.deferred[key], ref)
}

// waiting meldet, ob die Pause eines vorgemerkten Aggregats noch läuft.
func (s *workState) waiting(key workKey, ref aggRef) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return time.Now().Before(s.deferred[key][ref].next)
}

// due sind die vorgemerkten Aggregate je Region, deren Pause um ist.
func (s *workState) due(task, table, region string) map[string][]aggRef {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string][]aggRef{}
	for key, refs := range s.deferred {
		if key.task != task || key.table != table || region != "" && key.region != region {
			continue
		}
		for ref, d := range refs {
			if !time.Now().Before(d.next) {
				out[key.region] = append(out[key.region], ref)
			}
		}
	}
	return out
}

// ownDeadline gibt fn die Frist eines Aggregats. Läuft nur sie ab, ist das der
// Fehler dieses Aggregats: Der Lauf geht mit den übrigen weiter.
func (d *DB) ownDeadline(ctx context.Context, fn func(ctx context.Context) error) error {
	one, cancel := context.WithTimeout(ctx, d.aggregateTimeout)
	defer cancel()
	err := fn(one)
	if err != nil && ctx.Err() == nil && errors.Is(one.Err(), context.DeadlineExceeded) {
		return aggregateError{fmt.Errorf("orm: Aggregat braucht länger als %s: %v", d.aggregateTimeout, err)}
	}
	return err
}

// maintained ist ein Auftrag eines Snapshot- oder Archivlaufs.
type maintained interface {
	named
	ref() aggRef
}

func (r aggRef) ref() aggRef { return r }

// maintenancePages begrenzt, wie weit ein Lauf ohne Arbeit liest.
const maintenancePages = 10

// maintain geht die Aggregate ab der Merkposition seitenweise durch und nimmt
// höchstens maintainBatch in Angriff; jeder Versuch zählt. page liefert die
// Aufträge nach after und die letzte gelesene ID, "" am Ende.
func maintain[T maintained](ctx context.Context, d *DB, key workKey,
	page func(after string) ([]T, string, error), run func(context.Context, T) error) error {
	var broken []error
	after, attempts := d.work.cursor(key), 0
	defer func() { d.work.setCursor(key, after) }()
	for range maintenancePages {
		jobs, last, err := page(after)
		if err != nil {
			return err
		}
		if last == "" {
			after = ""
			break
		}
		for _, job := range jobs {
			if d.work.waiting(key, job.ref()) {
				continue
			}
			err := guarded(job, func(job T) error {
				return d.ownDeadline(ctx, func(ctx context.Context) error { return run(ctx, job) })
			})
			switch {
			case isAggregateError(err):
				d.work.postpone(key, job.ref(), d.regionPause)
				broken = append(broken, err)
			case err != nil:
				return err
			default:
				d.work.resolved(key, job.ref())
			}
			after = job.aggregateID()
			if attempts++; attempts == d.maintainBatch {
				return errors.Join(broken...)
			}
		}
		after = last
	}
	return errors.Join(broken...)
}
