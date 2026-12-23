package orm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// Gleichzeitige Appends: Die Geo-Sequenz bleibt lückenlos, jede Position zeigt
// auf das eigene letzte Event, und jedes Read-Model steht auf seinem Stand.
func TestAppendGleichzeitigLueckenlos(t *testing.T) {
	t.Parallel()
	db, ctx := esTestDB(t)
	const clients, each = 24, 4
	type written struct {
		id      ID
		version int64
		seq     int64
	}
	got := make(chan written, clients*each)
	gleichzeitig(t, clients, func() error {
		tk := New[Ticket](db)
		for i := range each {
			payloads := []any{any(NoteAdded{Note: "a"}), NoteAdded{Note: "b"}}[:1+i%2]
			if i == 0 {
				payloads = []any{TicketOpened{Title: "x"}}
			}
			pos, err := tk.Append(ctx, payloads...)
			if err != nil {
				return err
			}
			got <- written{tk.ID(), tk.Version(), pos.seqs["local"]}
		}
		return nil
	})
	close(got)

	const perClient = 1 + 2 + 1 + 2
	var rows, distinct, top int64
	mussOk(t, db.q().QueryRowContext(ctx, `SELECT COUNT(*), COUNT(DISTINCT seq), MAX(seq) FROM ticket_events`).Scan(&rows, &distinct, &top))
	if want := int64(clients * perClient); rows != want || distinct != want || top != want {
		t.Fatalf("%d Events, %d Sequenzen, höchste %d; erwartet je %d", rows, distinct, top, want)
	}
	for w := range got {
		var id string
		var version int64
		mussOk(t, db.q().QueryRowContext(ctx, `SELECT aggregate_id, aggregate_seq FROM ticket_events WHERE seq = ?`, w.seq).Scan(&id, &version))
		if id != w.id.String() || version != w.version {
			t.Fatalf("Position %d gehört %s/%d, gemeldet für %s/%d", w.seq, id, version, w.id, w.version)
		}
	}
	list, err := Query[Ticket](db, ctx).All()
	mussOk(t, err)
	for _, tk := range list {
		if tk.Version() != perClient || len(tk.Notes) != perClient-1 {
			t.Fatalf("Read-Model %s: Version %d, %d Notizen", tk.ID(), tk.Version(), len(tk.Notes))
		}
	}
	if len(list) != clients {
		t.Fatalf("%d Read-Models statt %d", len(list), clients)
	}
}

// bulkDB liefert eine Datenbank, deren Appends über die Warteschlange gehen.
func bulkDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db, ctx := esTestDB(t)
	if !db.writesInBulk() {
		t.Skip("SQLite schreibt jeden Append einzeln")
	}
	return db, ctx
}

// stagedJob bereitet einen Append vor, ohne ihn zu schreiben.
func stagedJob(t *testing.T, tk *Ticket, payload any) *appendJob {
	t.Helper()
	p := &pendingAppend{tenant: SingleTenant, geo: "local", now: nowUTC()}
	var err error
	p.events, err = tk.stage([]any{payload})
	mussOk(t, err)
	row, err := tk.logRow(p, 0)
	mussOk(t, err)
	mussOk(t, tk.applyStaged(p))
	state, err := tk.stateRow(p)
	mussOk(t, err)
	return &appendJob{aggregate: tk.ID().String(), events: [][]any{row}, state: state, done: make(chan struct{})}
}

// Scheitert ein Append am Primärschlüssel, gehen die übrigen derselben
// Transaktion trotzdem durch.
func TestAppendKonfliktTrifftNurEinen(t *testing.T) {
	t.Parallel()
	db, ctx := bulkDB(t)
	vorhanden := New[Ticket](db)
	_, err := vorhanden.Append(ctx, TicketOpened{Title: "da"})
	mussOk(t, err)
	doppelt, err := Load[Ticket](ctx, db, vorhanden.ID())
	mussOk(t, err)
	_, err = vorhanden.Append(ctx, NoteAdded{Note: "schneller"})
	mussOk(t, err)

	jobs := []*appendJob{stagedJob(t, doppelt, NoteAdded{Note: "zu spät"})}
	for i := range 6 {
		jobs = slices.Insert(jobs, i%2, stagedJob(t, New[Ticket](db), TicketOpened{Title: fmt.Sprint(i)}))
	}
	db.writeAppends(modelVon[Ticket](db), "local", jobs)
	for _, j := range jobs {
		err := classifyAppendErr(j.err, "ticket_events")
		if j.aggregate == vorhanden.ID().String() {
			if !errors.Is(err, ErrVersionConflict) {
				t.Errorf("zu später Append: %v, erwartet ErrVersionConflict", err)
			}
		} else if err != nil {
			t.Errorf("unbeteiligter Append: %v", err)
		}
	}
	var rows, top int64
	mussOk(t, db.q().QueryRowContext(ctx, `SELECT COUNT(*), MAX(seq) FROM ticket_events`).Scan(&rows, &top))
	if rows != 8 || top != 8 {
		t.Fatalf("%d Events, höchste Sequenz %d; erwartet je 8", rows, top)
	}
}

// Wer nicht länger warten will, steht nicht im Log, und das Objekt bleibt
// benutzbar.
func TestAppendWartenAbgebrochen(t *testing.T) {
	t.Parallel()
	db, ctx := bulkDB(t)
	if !db.dial.serializesAppends() {
		t.Skip("Backend ohne Advisory-Sperren")
	}
	erster, zweiter := New[Ticket](db), New[Ticket](db)
	fertig := make(chan error, 1)
	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		if err := db.dial.lockGeoSeq(ctx, tx.q(), "ticket_events", "local"); err != nil {
			return err
		}
		go func() {
			_, err := erster.Append(ctx, TicketOpened{Title: "wartet auf die Sperre"})
			fertig <- err
		}()
		for db.appendQueue(modelVon[Ticket](db), "local").idle() {
			time.Sleep(5 * time.Millisecond)
		}
		kurz, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		if _, err := zweiter.Append(kurz, TicketOpened{Title: "gibt auf"}); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Append mit abgelaufenem Kontext: %v", err)
		}
		return nil
	}))
	mussOk(t, <-fertig)
	_, err := Load[Ticket](ctx, db, zweiter.ID())
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("aufgegebener Append steht im Log: %v", err)
	}
}

func (q *appendQueue) idle() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return !q.running
}

func TestAppendWarteschlangeTeiltAuf(t *testing.T) {
	t.Parallel()
	job := func(aggregate string, events int) *appendJob {
		return &appendJob{aggregate: aggregate, events: make([][]any, events)}
	}
	q := &appendQueue{running: true}
	q.waiting = []*appendJob{job("a", 1), job("b", 1), job("a", 2), job("riesig", 5*eventsPerTx)}
	for i := range appendsPerTx {
		q.waiting = append(q.waiting, job(fmt.Sprint(i), 1))
	}
	var sizes []int
	first := map[string]int{}
	for round := 1; q.running; round++ {
		jobs := q.next()
		seen := map[string]bool{}
		for _, j := range jobs {
			if seen[j.aggregate] {
				t.Fatalf("Runde %d: %s doppelt", round, j.aggregate)
			}
			seen[j.aggregate] = true
			if first[j.aggregate] == 0 {
				first[j.aggregate] = round
			}
		}
		sizes = append(sizes, len(jobs))
	}
	// Runde 1 füllt sich ohne den großen, dann kommt der zweite von a mit dem
	// Rest, der große für sich.
	if !slices.Equal(sizes, []int{appendsPerTx, 3, 1, 0}) || first["riesig"] != 3 {
		t.Fatalf("Runden %v, der große in Runde %d", sizes, first["riesig"])
	}
}
