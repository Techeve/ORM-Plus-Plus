package orm

import (
	"context"
	"fmt"
	"math/bits"
	"slices"
	"strings"
)

const (
	// insertBatch ist die größte Zahl Zeilen je INSERT. Jede Anweisung ist ein
	// Weg zur Datenbank, auf YugabyteDB dazu eine eigene Abstimmung im Cluster.
	insertBatch = 64
	// maxParams ist die Obergrenze von PostgreSQL je Anweisung.
	maxParams = 65535
)

// insertRows schreibt in einer Transaktion gleich aufgebaute Zeilen; insert ist
// die Anweisung für eine Zeile.
func insertRows(ctx context.Context, h Handle, insert string, rows [][]any) error {
	if !h.db().dial.batchesInserts() {
		return insertEach(ctx, h, insert, rows)
	}
	_, tuple, _ := strings.Cut(insert, " VALUES ")
	for len(rows) > 0 {
		// Nur Zweierpotenzen: pgx bereitet jede verschiedene Anweisung je
		// Verbindung einmal vor.
		n := min(len(rows), insertBatch, max(1, maxParams/len(rows[0])))
		n = 1 << (bits.Len(uint(n)) - 1)
		query := insert + strings.Repeat(", "+tuple, n-1)
		if _, err := h.q().ExecContext(ctx, query, slices.Concat(rows[:n]...)...); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// insertEach schreibt Zeile für Zeile mit einer vorbereiteten Anweisung.
func insertEach(ctx context.Context, h Handle, insert string, rows [][]any) error {
	stmt, err := h.(*txHandle).tx.PrepareContext(ctx, h.db().dial.rebind(insert))
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for _, vals := range rows {
		if _, err := stmt.ExecContext(ctx, vals...); err != nil {
			return err
		}
	}
	return nil
}

// refBatch sammelt die Verweise mehrerer Zeilen, damit jedes Ziel nur einmal
// und alle Ziele eines Feldes zusammen nachgeschlagen werden.
type refBatch struct {
	open    map[*field][]string // noch nicht geprüfte Ziele
	known   map[*field]map[string]bool
	pending map[string]bool // Zeilen desselben Stapels, noch nicht geschrieben
}

func newRefBatch() *refBatch {
	return &refBatch{open: map[*field][]string{}, known: map[*field]map[string]bool{}, pending: map[string]bool{}}
}

func (b *refBatch) add(m *model, f *field, target string) {
	if b.known[f][target] || f.ref == m && b.pending[target] {
		return
	}
	if b.known[f] == nil {
		b.known[f] = map[string]bool{}
	}
	b.known[f][target] = true
	b.open[f] = append(b.open[f], target)
}

// checkOpenRefs schlägt die gesammelten Verweise nach.
func (r *repo[T]) checkOpenRefs(ctx context.Context, tenant ID) error {
	d := r.h.db()
	for _, f := range r.m.fields {
		targets := r.refs.open[f]
		delete(r.refs.open, f)
		for in, args := range inIDs(targets) {
			query := fmt.Sprintf("SELECT %q FROM %q WHERE %q", f.ref.pkColumn(), f.ref.table, f.ref.pkColumn()) + in
			if f.ref.tenanted() {
				query += ` AND tenant_id = ?`
				args = append(args, tenant.String())
			}
			query, args = d.scopeToHome(ctx, f.ref, query, args)
			found, err := queryStrings(ctx, readQ(r.h), query, args)
			if err != nil {
				return err
			}
			for _, target := range targets {
				if !slices.Contains(found, target) {
					return refError(r.m, f, target)
				}
			}
		}
	}
	return nil
}

func refError(m *model, f *field, target string) error {
	return fmt.Errorf("%w: %s.%s → %s(%s)", ErrInvalidReference, m.name, f.name, f.refModel, target)
}

func (r *repo[T]) InsertMany(ctx context.Context, entities []*T, opts ...BatchOption) error {
	bo := batchOptions{}
	for _, o := range opts {
		o(&bo)
	}
	if bo.chunk <= 0 {
		bo.chunk = max(1, len(entities))
	}
	tenant, geo, err := r.scope(ctx)
	if err != nil {
		return err
	}
	done := 0
	for chunk := range slices.Chunk(entities, bo.chunk) {
		err := inTransaction(ctx, r.h, func(h Handle) error {
			many := &repo[T]{h: h, m: r.m, refs: newRefBatch()}
			for batch := range slices.Chunk(chunk, insertBatch) {
				if err := many.insertBatch(ctx, batch, tenant, geo); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("orm: InsertMany nach %d Zeilen: %w", done, err)
		}
		done += len(chunk)
	}
	return nil
}

func (r *repo[T]) insertBatch(ctx context.Context, entities []*T, tenant ID, geo string) error {
	rows := make([][]any, len(entities))
	clear(r.refs.pending)
	for i, e := range entities {
		vals, err := r.prepareWrite(ctx, e, tenant, geo)
		if err != nil {
			return err
		}
		if err := r.checkUniques(ctx, e, tenant); err != nil {
			return err
		}
		rows[i] = vals
		pk, _ := rawString(vals[r.m.pkPos])
		r.refs.pending[pk] = true
	}
	if err := r.checkOpenRefs(ctx, tenant); err != nil {
		return err
	}
	return constraintErr(insertRows(ctx, r.h, r.m.sqlc.insert, rows), ErrInvalidReference)
}
