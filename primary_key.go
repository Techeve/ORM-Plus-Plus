package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
)

// Außerhalb des Heimat-Kontexts gilt der Primärschlüssel über alle Regionen und
// Mandanten. Die Datenbank prüft ihn auf partitionierten Tabellen nur je Region.

// checksKey ist vor prepareWrite zu fragen: Selbst erzeugte IDs sind neu.
func (r *repo[T]) checksKey(ctx context.Context, rv reflect.Value) bool {
	d := r.h.db()
	if len(d.regions) < 2 || !d.geoEngine(r.m) || rv.FieldByIndex(r.m.pk.index).Interface().(ID).IsZero() {
		return false
	}
	_, home := d.homeGeo(ctx, r.m)
	return !home
}

func (r *repo[T]) keyOf(rv reflect.Value) string {
	return rv.FieldByIndex(r.m.pk.index).Interface().(ID).String()
}

func (r *repo[T]) keyConflict() error {
	return fmt.Errorf("%w: %s(%s)", ErrUniqueConflict, r.m.name, r.m.pk.name)
}

// keysFree meldet ErrUniqueConflict, wenn eine der IDs schon vergeben ist.
func (r *repo[T]) keysFree(ctx context.Context, ids ...string) error {
	pk := r.m.pk.column
	for in, args := range inIDs(ids) {
		query := fmt.Sprintf("SELECT %q FROM %q WHERE %q%s LIMIT 1", pk, r.m.table, pk, in)
		found, err := queryStrings(ctx, readQ(r.h), query, args)
		if err != nil {
			return err
		}
		if len(found) > 0 {
			return r.keyConflict()
		}
	}
	return nil
}

// upsertFixed ist der Upsert eines Geo-Models ohne änderbare Felder: Die eigene
// Zeile bleibt, wie sie ist, sonst entsteht sie. ON CONFLICT über den
// Primärschlüssel allein gibt es auf partitionierten Tabellen nicht.
func (r *repo[T]) upsertFixed(ctx context.Context, rv reflect.Value, tenant ID, vals []any, check bool) error {
	return inTransaction(ctx, r.h, func(h Handle) error {
		bound := repo[T]{h: h, m: r.m}
		if found, err := bound.keepExisting(ctx, rv, tenant); found || err != nil {
			return err
		}
		if check {
			if err := bound.keysFree(ctx, bound.keyOf(rv)); err != nil {
				return err
			}
		}
		if done, err := bound.insertNew(ctx, h, rv, vals); done || err != nil {
			return err
		}
		// Die Zeile ist inzwischen entstanden.
		if found, err := bound.keepExisting(ctx, rv, tenant); found || err != nil {
			return err
		}
		return r.keyConflict()
	})
}

// keepExisting übernimmt die Werte der eigenen Zeile, falls sie schon vorliegt.
func (r *repo[T]) keepExisting(ctx context.Context, rv reflect.Value, tenant ID) (bool, error) {
	cols := []string{r.m.pk.column}
	for _, f := range r.m.sqlc.returned {
		cols = append(cols, f.column)
	}
	query := fmt.Sprintf("SELECT %s FROM %q WHERE %q = ?", quoteAll(cols...), r.m.table, r.m.pk.column)
	args := []any{r.keyOf(rv)}
	if r.m.tenanted() {
		query, args = query+" AND tenant_id = ?", append(args, tenant.String())
	}
	query, args = r.h.db().scopeToHome(ctx, r.m, query, args)
	raws := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range raws {
		ptrs[i] = &raws[i]
	}
	switch err := r.h.q().QueryRowContext(ctx, query, args...).Scan(ptrs...); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	}
	return true, r.adopt(r.h, rv, raws[1:])
}

// insertIfFree ist insertNew mit Prüfung der ID. Ist sie vergeben, legt es
// nichts an: Der Aufrufer liest die Zeile dann unter Sperre.
func (r *repo[T]) insertIfFree(ctx context.Context, h Handle, rv reflect.Value, vals []any, check bool) (bool, error) {
	if check {
		bound := repo[T]{h: h, m: r.m}
		err := bound.keysFree(ctx, r.keyOf(rv))
		if errors.Is(err, ErrUniqueConflict) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
	return r.insertNew(ctx, h, rv, vals)
}
