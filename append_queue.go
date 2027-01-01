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

	appendLockWait      = time.Second
	minAppendLockWait   = 100 * time.Millisecond
	statementWaitFactor = 5 // Frist je Anweisung als Vielfaches der Sperrfrist
)

// errRunAlone: Der Append wartet auf eine Sperre und hielte den Stapel auf.
var errRunAlone = errors.New("orm: Append wird allein geschrieben")

// appendJob ist ein geprüfter und angewendeter Append vor dem Schreiben.
type appendJob struct {
	aggregate string
	tenant    ID
	size      int       // Bytes der Events und der Read-Model-Zeile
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
	events, size, seen := 0, 0, map[string]bool{}
	for _, j := range q.waiting {
		fits := len(jobs) == 0 ||
			len(jobs) < appendsPerTx && events+len(j.events) <= eventsPerTx && size+j.size <= batchBytes
		if !fits || seen[j.aggregate] {
			rest = append(rest, j)
			continue
		}
		jobs, events, size, seen[j.aggregate] = append(jobs, j), events+len(j.events), size+j.size, true
	}
	q.waiting = rest
	q.running = len(jobs) > 0
	return jobs
}

// writeAppends schreibt gemeinsam. Weist die Datenbank etwas daran ab, ist ein
// Aggregat umgezogen, ein Verweisziel dauerhaft umkämpft oder dauert es zu
// lange, wird halbiert, bis nur der Verursacher scheitert oder allein wartet.
func (d *DB) writeAppends(m *model, geo string, jobs []*appendJob) {
	d.splitAppends(m, geo, jobs, d.appendWait)
}

func (d *DB) splitAppends(m *model, geo string, jobs []*appendJob, wait time.Duration) {
	// Ohne Frist für die Region: Hält eine fremde Transaktion sie, warten alle.
	err := d.appendTogether(context.Background(), m, geo, jobs, wait)
	stuck := waitsTooLong(err)
	split := stuck || errors.Is(err, errHomeMoved) || rejectsData(err) && !isSeqCollision(err, esEventsTable(m)) ||
		isRetryable(err) && slices.ContainsFunc(jobs, func(j *appendJob) bool { return len(j.refs) > 0 })
	if len(jobs) > 1 && split {
		if stuck { // die nächsten Versuche dauern zusammen nicht länger
			wait = max(wait/2, min(wait, minAppendLockWait))
		}
		half := len(jobs) / 2
		d.splitAppends(m, geo, jobs[:half], wait)
		d.splitAppends(m, geo, jobs[half:], wait)
		return
	}
	if stuck {
		err = errRunAlone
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

// waitsTooLong: Sperre nicht bekommen (55P03), Anweisung abgebrochen (57014)
// oder Ressourcen erschöpft (Klasse 53). Das kann an einem einzigen Append liegen.
func waitsTooLong(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && (pg.Code == "55P03" || pg.Code == "57014" || strings.HasPrefix(pg.Code, "53"))
}

// appendTogether schreibt einen Stapel. Mit wait wartet er auf keine Zeile
// länger. Ohne wait ist es ein einzelner Append, der so lange wartet, wie ctx es
// erlaubt, und seine Zeile vor der Region sperrt.
func (d *DB) appendTogether(ctx context.Context, m *model, geo string, jobs []*appendJob, wait time.Duration) error {
	log := esEventsTable(m)
	var written []*appendJob
	var top int64
	for attempt := 1; ; attempt++ {
		err := d.txOnce(ctx, func(tx Tx) (err error) {
			// Erst die Ziele, dann die Region: Wer auf ein Ziel wartet, sperrt so keinen Schreiber aus.
			if written, err = d.lockBeforeRegion(ctx, tx.q(), m, geo, jobs, wait); err != nil || len(written) == 0 {
				return err
			}
			top, err = d.insertAppends(ctx, tx.q(), m, geo, written, wait)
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

// lockBeforeRegion sperrt, worauf der Stapel vor der Region warten darf.
func (d *DB) lockBeforeRegion(ctx context.Context, q queryer, m *model, geo string, jobs []*appendJob,
	wait time.Duration) ([]*appendJob, error) {
	if wait > 0 && slices.ContainsFunc(jobs, func(j *appendJob) bool { return len(j.refs) > 0 }) {
		if err := d.limitLockWait(ctx, q, wait); err != nil {
			return nil, err
		}
	}
	written, err := d.holdRefs(ctx, q, m, jobs)
	if err != nil || wait > 0 || len(written) == 0 || written[0].top == 0 {
		return written, err
	}
	row, args := d.stateRowLock(m, geo, written[0].tenant, written[0].aggregate)
	_, err = q.ExecContext(ctx, row, args...)
	return written, err
}

// stateRowLock sperrt die Read-Model-Zeile eines Aggregats.
func (d *DB) stateRowLock(m *model, geo string, tenant ID, aggregate string) (string, []any) {
	owned, args := ownedBy(m, tenant, []any{aggregate})
	inGeo, args := d.geoIs(geo, args)
	return fmt.Sprintf(`SELECT 1 FROM %q WHERE %q = ?%s AND %s FOR NO KEY UPDATE`,
		m.table, m.pkColumn(), owned, inGeo), args
}

func lockWaitValue(wait time.Duration) string { return fmt.Sprintf("%dms", wait.Milliseconds()) }

// statementLimit begrenzt je Anweisung, was lock_timeout nicht begrenzt; nil
// lässt die Vorgabe stehen.
func (d *DB) statementLimit(wait time.Duration) any {
	if !d.dial.yugabyte() {
		return nil
	}
	return lockWaitValue(statementWaitFactor * wait)
}

func (d *DB) limitLockWait(ctx context.Context, q queryer, wait time.Duration) error {
	_, err := q.ExecContext(ctx,
		`SELECT pg_catalog.set_config('lock_timeout', ?, true), pg_catalog.set_config('statement_timeout', ?, true)`,
		lockWaitValue(wait), d.statementLimit(wait))
	return err
}

// lockRegionBriefly sperrt die Region ohne Frist und begrenzt danach jedes
// Warten auf eine Zeile: Unter der Sperre stehen alle anderen an.
func (d *DB) lockRegionBriefly(ctx context.Context, q queryer, m *model, geo string, wait time.Duration) error {
	if !d.dial.serializesAppends() {
		return d.limitLockWait(ctx, q, wait)
	}
	_, err := q.ExecContext(ctx, `SELECT pg_catalog.set_config('lock_timeout', NULL, true), pg_catalog.pg_advisory_xact_lock(?),
		pg_catalog.set_config('lock_timeout', ?, true), pg_catalog.set_config('statement_timeout', ?, true)`,
		advisoryKey(esEventsTable(m), geo), lockWaitValue(wait), d.statementLimit(wait))
	return err
}

// insertAppends sperrt die Region, schreibt und liefert die Geo-Sequenz davor.
func (d *DB) insertAppends(ctx context.Context, q queryer, m *model, geo string, jobs []*appendJob,
	wait time.Duration) (top int64, err error) {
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
		if d.pinsByRow() {
			args = append(args, pinned, tops, topEvents, len(pinned))
		} else {
			args = append(args, pinned, tops, tops, pinned, topEvents, pinned, len(pinned))
		}
	}
	args = append(append(args, columnArrays(events)...), columnArrays(states)...)

	lock := func() error { return d.dial.lockGeoSeq(ctx, q, esEventsTable(m), geo) }
	if wait > 0 {
		lock = func() error { return d.lockRegionBriefly(ctx, q, m, geo, wait) }
	}
	if err := lock(); err != nil {
		return 0, err
	}
	err = q.QueryRowContext(ctx, query, args...).Scan(&top)
	if errors.Is(err, sql.ErrNoRows) {
		err = errHomeMoved
	}
	return top, err
}

// pinsByRow: Ein Zugriff je Aggregat über den Primärschlüssel ist am
// schnellsten. YugabyteDB machte daraus einen Netzweg je Zeile.
func (d *DB) pinsByRow() bool { return d.dial.serializesAppends() && !d.dial.yugabyte() }

// pinnedSQL ist die Bedingung, dass jede Log-Spitze noch in der Region liegt.
func (d *DB) pinnedSQL(m *model, inGeo string) string {
	inTop := inGeo
	if !d.partModel(m) { // sonst sucht der Planer ohne Statistik über (geo, seq) das ganze Log ab
		inTop = strings.Replace(inGeo, `"geo"`, `("geo" || '')`, 1)
	}
	if d.pinsByRow() {
		return fmt.Sprintf(` WHERE (SELECT COUNT((SELECT 1 FROM %q AS held WHERE %s
	AND held.aggregate_id = w.id AND held.aggregate_seq = w.seq AND held.event_id = w.event))
	FROM unnest(?::text[], ?::bigint[], ?::text[]) AS w(id, seq, event)) = ?`, esEventsTable(m), inTop)
	}
	hold := "" // die Sperre der Region hält auch den Umzug auf
	if !d.dial.serializesAppends() && d.partModel(m) {
		hold = " FOR SHARE"
	}
	// Als Listen statt über unnest: Dessen Join bereitet YugabyteDB für 1024
	// Zeilen vor, das verdoppelte die Dauer eines Appends.
	return fmt.Sprintf(` WHERE (SELECT COUNT(*) FROM (SELECT 1 FROM %q WHERE %s
	AND aggregate_id = ANY(?::text[]) AND aggregate_seq = ANY(?::bigint[])
	AND aggregate_seq = (?::bigint[])[pg_catalog.array_position(?::text[], aggregate_id)]
	AND event_id = (?::text[])[pg_catalog.array_position(?::text[], aggregate_id)]%s) AS held) = ?`,
		esEventsTable(m), inTop, hold)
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
		atHome = d.pinnedSQL(m, inGeo)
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
