package orm

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// Was der Aufbau eines Index über die Daten und frühere Ausgaben wissen muss.

func (s indexSpec) key() string { return s.table + "|" + s.rule() }

// uniqueKeys sind die eindeutigen Regeln dieser Ausgabe.
func (d *DB) uniqueKeys() []string {
	var keys []string
	for _, m := range d.reg.ordered {
		specs := modelIndexes(m, false)
		if m.kind == kindEventSourced {
			specs = append(specs, eventIndexes(m)...)
		}
		for _, s := range specs {
			if s.unique {
				keys = append(keys, s.key())
			}
		}
	}
	slices.Sort(keys)
	return keys
}

// recordRules merkt im Schema-Stand, welche eindeutigen Regeln deklariert waren.
func (d *DB) recordRules(ctx context.Context) error {
	b, err := json.Marshal(d.uniqueKeys())
	if err != nil {
		return err
	}
	_, err = d.q().ExecContext(ctx, `UPDATE ormpp_schema_state SET unique_rules = ? WHERE id = 1 AND unique_rules <> ?`,
		string(b), string(b))
	return err
}

// declaredEarlier: Eine frühere Ausgabe hat die Regel schon deklariert. Ohne
// Aufzeichnung (ältere Anlage) gilt das für jede.
func (d *DB) declaredEarlier(ctx context.Context) (func(indexSpec) bool, error) {
	var stored string
	err := d.q().QueryRowContext(ctx, `SELECT unique_rules FROM ormpp_schema_state WHERE id = 1`).Scan(&stored)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	var keys []string
	if stored != "" {
		if err := json.Unmarshal([]byte(stored), &keys); err != nil {
			return nil, fmt.Errorf("orm: aufgezeichnete Regeln lesen: %w", err)
		}
	}
	return func(s indexSpec) bool { return stored == "" || slices.Contains(keys, s.key()) }, nil
}

// entryTooLarge: PostgreSQL fasst einen Wert in keinen Indexeintrag (54000).
func entryTooLarge(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "54000"
}

// tooLongValues nennt Tabelle und Schlüssel der Zeilen, an denen der Aufbau von
// s scheitert.
func (d *DB) tooLongValues(ctx context.Context, s indexSpec, cause error) error {
	ids, err := d.longRows(ctx, s)
	if err != nil || len(ids) == 0 {
		return fmt.Errorf("%w: Index %s auf %s: %w", ErrInvalidValue, s.name, s.table, cause)
	}
	return fmt.Errorf("%w: Index %s auf %s: Text über %d Byte in den Zeilen %s", ErrInvalidValue, s.name, s.table,
		maxIndexedBytes, strings.Join(ids, ", "))
}

func (d *DB) longRows(ctx context.Context, s indexSpec) ([]string, error) {
	i := slices.IndexFunc(d.reg.ordered, func(m *model) bool { return sameName(m.table, s.table) })
	if i < 0 {
		return nil, nil
	}
	m := d.reg.ordered[i]
	var fields []*field
	for _, key := range m.textKeys {
		for _, f := range key {
			if (f.column == s.prefix || slices.Contains(s.cols, f.column)) && !slices.Contains(fields, f) {
				fields = append(fields, f)
			}
		}
	}
	if len(fields) == 0 {
		return nil, nil
	}
	query := fmt.Sprintf("SELECT %q FROM %q WHERE %s > ? ORDER BY 1 LIMIT 10", m.pkColumn(), m.table, lengthSQL(fields))
	return queryStrings(ctx, d.q(), query, []any{maxIndexedBytes})
}
