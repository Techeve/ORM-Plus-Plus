package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Gleichzeitige Appends einer Instanz auf dieselbe Region gehen gemeinsam in
// eine Transaktion. Die Geo-Sequenz ist lückenlos und folgt der Reihenfolge der
// Commits, deshalb schreibt je Region immer nur eine Transaktion. Einzeln
// begrenzte deren Dauer den Durchsatz des ganzen Clusters.

const (
	appendsPerTx = 64
	eventsPerTx  = 1000 // ein einzelner Append darf mehr haben
)

// appendJob ist ein geprüfter und angewendeter Append vor dem Schreiben.
type appendJob struct {
	aggregate string
	events    [][]any   // Zeilen des Event-Logs in der Reihenfolge von logColumns
	state     []any     // Zeile des Read-Models
	refs      []refLock // Ziele, die beim Schreiben noch bestehen müssen
	top       int64     // Log-Spitze, die noch in der Region liegen muss; 0 = neu
	topEvent  string    // ID des Events an der Spitze
	lastSeq   int64     // Ergebnis: Geo-Sequenz des letzten Events
	err       error
	done      chan struct{} // geschlossen, wenn lastSeq oder err feststeht
}

// appendQueue sammelt Appends, während eine Transaktion läuft. Der erste geht
// ohne Verzögerung allein hinaus.
type appendQueue struct {
	write   func([]*appendJob)
	mu      sync.Mutex
	waiting []*appendJob
	running bool
}

type appendKey struct {
	table, geo string
}

func (d *DB) appendQueue(m *model, geo string) *appendQueue {
	d.appendMu.Lock()
	defer d.appendMu.Unlock()
	key := appendKey{m.table, geo}
	q := d.appends[key]
	if q == nil {
		q = &appendQueue{write: func(jobs []*appendJob) { d.writeAppends(m, geo, jobs) }}
		d.appends[key] = q
	}
	return q
}

// submit wartet, bis der Append geschrieben ist. Endet ctx vorher, kann er noch
// im Log landen, wie bei einem Verbindungsabbruch während des Commits.
func (q *appendQueue) submit(ctx context.Context, job *appendJob) error {
	q.mu.Lock()
	q.waiting = append(q.waiting, job)
	if !q.running {
		q.running = true
		go q.run()
	}
	q.mu.Unlock()
	select {
	case <-job.done:
		return job.err
	case <-ctx.Done():
	}
	select {
	case <-job.done: // im selben Moment fertig geworden
		return job.err
	default:
		q.drop(job)
		return ctx.Err()
	}
}

func (q *appendQueue) drop(job *appendJob) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, j := range q.waiting {
		if j == job {
			q.waiting = append(q.waiting[:i:i], q.waiting[i+1:]...)
			return
		}
	}
}

func (q *appendQueue) run() {
	for {
		jobs := q.next()
		if len(jobs) == 0 {
			return
		}
		q.write(jobs)
		for _, j := range jobs {
			close(j.done)
		}
	}
}

// next nimmt die ältesten Appends, je Aggregat nur einen: Zwei mit derselben
// Version schließen sich aus und ließen die Transaktion für alle scheitern.
func (q *appendQueue) next() []*appendJob {
	q.mu.Lock()
	defer q.mu.Unlock()
	var jobs, rest []*appendJob
	events, seen := 0, map[string]bool{}
	for _, j := range q.waiting {
		fits := len(jobs) == 0 || len(jobs) < appendsPerTx && events+len(j.events) <= eventsPerTx
		if !fits || seen[j.aggregate] {
			rest = append(rest, j)
			continue
		}
		jobs, events, seen[j.aggregate] = append(jobs, j), events+len(j.events), true
	}
	q.waiting = rest
	q.running = len(jobs) > 0
	return jobs
}

// writeAppends schreibt gemeinsam. Weist die Datenbank etwas daran ab, ist ein
// Aggregat umgezogen oder ein Verweisziel dauerhaft umkämpft, wird halbiert, bis
// nur der Verursacher scheitert.
func (d *DB) writeAppends(m *model, geo string, jobs []*appendJob) {
	err := d.appendTogether(m, geo, jobs)
	split := errors.Is(err, errHomeMoved) || rejectsData(err) && !isSeqCollision(err, esEventsTable(m)) ||
		isRetryable(err) && slices.ContainsFunc(jobs, func(j *appendJob) bool { return len(j.refs) > 0 })
	if len(jobs) > 1 && split {
		half := len(jobs) / 2
		d.writeAppends(m, geo, jobs[:half])
		d.writeAppends(m, geo, jobs[half:])
		return
	}
	for _, j := range jobs {
		if j.err == nil { // ein fehlendes Ziel steht schon drin
			j.err = err
		}
	}
}

// rejectsData: Der Fehler hängt an den Werten, nicht am Zustand der Datenbank:
// ungültig (SQLSTATE-Klasse 22), Constraint (23) oder zu groß (54).
func rejectsData(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && slices.Contains([]string{"22", "23", "54"}, pg.Code[:2])
}

func (d *DB) appendTogether(m *model, geo string, jobs []*appendJob) error {
	// Ohne Frist: Hält eine fremde Transaktion die Region oder ein Ziel, entscheidet
	// jeder Aufrufer mit seinem Kontext, wie lange er wartet.
	ctx := context.Background()
	log := esEventsTable(m)
	var written []*appendJob
	var top int64
	for attempt := 1; ; attempt++ {
		err := d.txOnce(ctx, func(tx Tx) (err error) {
			// Erst die Ziele, dann die Region: Wer auf ein Ziel wartet, sperrt so keinen Schreiber aus.
			if written, err = d.holdRefs(ctx, tx.q(), m, jobs); err != nil || len(written) == 0 {
				return err
			}
			top, err = d.insertAppends(ctx, tx.q(), m, geo, written)
			return err
		})
		if err == nil {
			break
		}
		if attempt > appendRetries || !isSeqCollision(err, log) && !isRetryable(err) {
			return err
		}
		time.Sleep(time.Duration(attempt) * 10 * time.Millisecond)
	}
	for _, j := range written {
		top += int64(len(j.events))
		j.lastSeq = top
	}
	return nil
}

// insertAppends sperrt die Region, schreibt und liefert die Geo-Sequenz davor.
func (d *DB) insertAppends(ctx context.Context, q queryer, m *model, geo string, jobs []*appendJob) (top int64, err error) {
	var events, states [][]any
	var pinned, topEvents []string // Aggregate, die es schon gibt, und ihre Log-Spitzen
	var tops []int64
	for _, j := range jobs {
		events, states = append(events, j.events...), append(states, j.state)
		if j.top > 0 {
			pinned, tops, topEvents = append(pinned, j.aggregate), append(tops, j.top), append(topEvents, j.topEvent)
		}
	}
	inGeo, args := d.geoIs(geo, nil)
	query := d.appendSQL(m, inGeo, len(pinned) > 0)
	if len(pinned) > 0 {
		_, args = d.geoIs(geo, args)
		args = append(args, pinned, tops, tops, pinned, topEvents, pinned, len(pinned))
	}
	args = append(append(args, columnArrays(events)...), columnArrays(states)...)

	if err := d.dial.lockGeoSeq(ctx, q, esEventsTable(m), geo); err != nil {
		return 0, err
	}
	err = q.QueryRowContext(ctx, query, args...).Scan(&top)
	if errors.Is(err, sql.ErrNoRows) {
		err = errHomeMoved
	}
	return top, err
}

// appendSQL schreibt Events und Read-Model-Zeilen in einer Anweisung: Je weniger
// Wege unter der Sperre liegen, desto früher ist die nächste Instanz dran. Mit
// pinned schreibt sie nur, wenn jede Log-Spitze noch unverändert in der Region
// liegt; nach einem Umzug oder ersetzten Log bleibt pos leer und damit alles
// andere auch.
func (d *DB) appendSQL(m *model, inGeo string, pinned bool) string {
	logCols, logKinds := logColumns(m)
	stateCols, stateKinds := readModelColumns(m)
	atHome := ""
	if pinned {
		hold := "" // die Sperre der Region hält auch den Umzug auf
		if !d.dial.serializesAppends() && d.partModel(m) {
			hold = " FOR SHARE"
		}
		// Als Listen statt über unnest: Dessen Join bereitet YugabyteDB für
		// 1024 Zeilen vor, das verdoppelte die Dauer eines Appends.
		atHome = fmt.Sprintf(` WHERE (SELECT COUNT(*) FROM (SELECT 1 FROM %q WHERE %s
	AND aggregate_id = ANY(?::text[]) AND aggregate_seq = ANY(?::bigint[])
	AND aggregate_seq = (?::bigint[])[array_position(?::text[], aggregate_id)]
	AND event_id = (?::text[])[array_position(?::text[], aggregate_id)]%s) AS held) = ?`,
			esEventsTable(m), inGeo, hold)
	}
	return fmt.Sprintf(`WITH pos AS (SELECT (SELECT COALESCE(MAX(seq), 0) FROM %[1]q WHERE %[8]s) AS top%[9]s),
log AS (INSERT INTO %[1]q (%[2]s, seq)
	SELECT %[2]s, pos.top + n FROM pos, %[3]s WITH ORDINALITY AS e(%[2]s, n)),
state AS (INSERT INTO %[4]q (%[5]s) SELECT s.* FROM pos, %[6]s AS s%[7]s)
SELECT top FROM pos`,
		esEventsTable(m), strings.Join(logCols, ", "), d.dial.unnest(logKinds),
		m.table, quoteAll(stateCols...), d.dial.unnest(stateKinds), d.readModelConflict(m, stateCols), inGeo, atHome)
}

// logColumns sind die Spalten eines Events ohne die Geo-Sequenz.
func logColumns(m *model) ([]string, []colKind) {
	cols := []string{"aggregate_id", "aggregate_seq", "geo", "event_id", "occurred_at", "type_id", "data"}
	kinds := []colKind{kText, kInt, kText, kText, kText, kInt, kText}
	if m.tenanted() {
		cols, kinds = append(cols, "tenant_id"), append(kinds, kText)
	}
	return cols, kinds
}
