package orm

// Ein Treiber, der Anweisungen nur aufzeichnet. Antworten auf Abfragen gibt der
// Fall vor; ohne Vorgabe ist das Ergebnis leer.

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
)

type goldenReply struct {
	match    string // Teil der Anweisung
	rows     [][]driver.Value
	affected int64
	err      error
	once     bool
	used     bool
}

type goldenSQL struct {
	mu      sync.Mutex
	out     bytes.Buffer
	replies []*goldenReply
	hidden  []string // Anweisungen mit diesen Teilen stehen nicht in der Vorlage
}

// on gibt die Antwort für jede Anweisung vor, die match enthält. Die zuerst
// genannte passende Vorgabe gilt.
func (s *goldenSQL) on(match string, rows ...[]driver.Value) *goldenReply {
	r := &goldenReply{match: match, rows: rows, affected: 1}
	s.replies = append(s.replies, r)
	return r
}

func (s *goldenSQL) reply(query string) goldenReply {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.replies {
		if strings.Contains(query, r.match) && !(r.once && r.used) {
			r.used = true
			return *r
		}
	}
	return goldenReply{affected: 1}
}

func (s *goldenSQL) add(query string, args []any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if slices.ContainsFunc(s.hidden, func(part string) bool { return strings.Contains(query, part) }) {
		return
	}
	s.out.WriteString(strings.TrimRight(strings.TrimSpace(query), ";") + ";\n")
	if len(args) > 0 {
		s.out.WriteString("-- args: " + goldenValues(args) + "\n")
	}
	s.out.WriteString("\n")
}

func (s *goldenSQL) line(text string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.out.WriteString(text + "\n")
}

// reset verwirft, was ein Fall nur zur Vorbereitung ausgeführt hat.
func (s *goldenSQL) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.out.Reset()
}

// sortRuns ordnet aufeinanderfolgende Blöcke mit diesem Anfang. Die Bibliothek
// geht sie über eine Map durch, ihre Reihenfolge ist zufällig.
func (s *goldenSQL) sortRuns(prefix string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	blocks := strings.Split(s.out.String(), "\n\n")
	for from := 0; from < len(blocks); {
		to := from
		for to < len(blocks) && strings.HasPrefix(blocks[to], prefix) {
			to++
		}
		slices.SortFunc(blocks[from:to], func(a, b string) int { return strings.Compare(steady(a), steady(b)) })
		from = max(to, from+1)
	}
	s.out.Reset()
	s.out.WriteString(strings.Join(blocks, "\n\n"))
}

func (s *goldenSQL) render() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return []byte(strings.TrimRight(steady(s.out.String()), "\n") + "\n")
}

// --- database/sql ---

type goldenDriver struct {
	dial dialect
	rec  *goldenSQL
}

func (g goldenDriver) connect() (*sql.DB, dialect, error) {
	return sql.OpenDB(goldenConnector{g.rec}), g.dial, nil
}

type goldenConnector struct{ rec *goldenSQL }

func (c goldenConnector) Connect(context.Context) (driver.Conn, error) { return goldenConn(c), nil }
func (c goldenConnector) Driver() driver.Driver                        { return nil }

type goldenConn struct{ rec *goldenSQL }

func (c goldenConn) Close() error { return nil }
func (c goldenConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}
func (c goldenConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (c goldenConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.rec.add("BEGIN", nil)
	return goldenTx(c), nil
}

func (c goldenConn) Prepare(query string) (driver.Stmt, error) { return goldenStmt{c, query}, nil }

func (c goldenConn) run(query string, args []driver.NamedValue) (goldenReply, error) {
	values := make([]any, len(args))
	for i, a := range args {
		values[i] = a.Value
	}
	c.rec.add(query, values)
	r := c.rec.reply(query)
	return r, r.err
}

func (c goldenConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	r, err := c.run(query, args)
	return driver.RowsAffected(r.affected), err
}

func (c goldenConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	r, err := c.run(query, args)
	if err != nil {
		return nil, err
	}
	return &goldenRows{rows: r.rows}, nil
}

type goldenTx struct{ rec *goldenSQL }

func (t goldenTx) Commit() error   { t.rec.add("COMMIT", nil); return nil }
func (t goldenTx) Rollback() error { t.rec.add("ROLLBACK", nil); return nil }

type goldenStmt struct {
	conn  goldenConn
	query string
}

func (s goldenStmt) Close() error  { return nil }
func (s goldenStmt) NumInput() int { return -1 }

var errGoldenUnused = errors.New("golden: nur die Varianten mit Context")

func (s goldenStmt) Exec([]driver.Value) (driver.Result, error) { return nil, errGoldenUnused }
func (s goldenStmt) Query([]driver.Value) (driver.Rows, error)  { return nil, errGoldenUnused }

func (s goldenStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s goldenStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

type goldenRows struct {
	rows [][]driver.Value
	next int
}

func (r *goldenRows) Columns() []string {
	if len(r.rows) == 0 {
		return []string{""}
	}
	return make([]string, len(r.rows[0]))
}

func (r *goldenRows) Close() error { return nil }

func (r *goldenRows) Next(dest []driver.Value) error {
	if r.next >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.next])
	r.next++
	return nil
}
