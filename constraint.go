package orm

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"
	"modernc.org/sqlite"
)

// constraintErr übersetzt Constraint-Verletzungen des Treibers in die
// Sentinels der API, damit alle Backends denselben Fehler melden. fk ist der
// Sentinel für Fremdschlüssel: beim Schreiben ErrInvalidReference, beim
// Löschen ErrReferenceInUse. Der Treiberfehler bleibt in der Kette.
func constraintErr(err, fk error) error {
	unique, foreign := false, false
	var pgErr *pgconn.PgError
	var liteErr *sqlite.Error
	switch {
	case errors.As(err, &pgErr):
		// YugabyteDB meldet Dubletten beim Aufbau eines Index ohne eigenen Code.
		unique = pgErr.Code == "23505" ||
			pgErr.Code == "XX000" && strings.Contains(pgErr.Message, "duplicate key value violates unique constraint")
		foreign = pgErr.Code == "23503" || pgErr.Code == "23001"
	case errors.As(err, &liteErr):
		code := liteErr.Code()
		unique = code == 2067 || code == 1555 // CONSTRAINT_UNIQUE, _PRIMARYKEY
		foreign = code == 787 || code == 1811 // CONSTRAINT_FOREIGNKEY, _TRIGGER (restrict)
	}
	switch {
	case unique:
		return fmt.Errorf("%w: %w", ErrUniqueConflict, err)
	case foreign:
		return fmt.Errorf("%w: %w", fk, err)
	}
	return err
}

var (
	uniqueName  = regexp.MustCompile(`unique constraint "([^"]+)"`)
	primaryName = regexp.MustCompile(`_pkey\d*$`)
)

// violatedIndex liest den Namen des verletzten Unique-Index, YugabyteDB nennt
// ihn nur im Text.
func violatedIndex(pg *pgconn.PgError) string {
	if pg.ConstraintName != "" {
		return pg.ConstraintName
	}
	if found := uniqueName.FindStringSubmatch(pg.Message); found != nil {
		return found[1]
	}
	return ""
}

// violatesTable: Der Fehler ist eine Dublette in table oder einer ihrer
// Partitionen; primary heißt, sie betrifft den Primärschlüssel.
func violatesTable(err error, table string) (onTable, primary bool) {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != "23505" || !strings.HasPrefix(pg.TableName, clipName(table, pgMaxName)) {
		return false, false
	}
	return true, primaryName.MatchString(violatedIndex(pg))
}

// nameTable trägt nach, zu welcher Tabelle der verletzte Index gehört:
// YugabyteDB nennt nur ihn, und gekürzt verrät sein Name die Tabelle nicht.
func nameTable(ctx context.Context, q queryer, err error) error {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != "23505" || pg.TableName != "" {
		return err
	}
	index := violatedIndex(pg)
	if len(index) <= pgMaxName-utf8.UTFMax {
		return err
	}
	// Ohne Antwort bleibt der Fehler, wie er ist.
	_ = q.QueryRowContext(ctx, `SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid
		WHERE i.indexrelid = pg_catalog.to_regclass(pg_catalog.quote_ident(?))::pg_catalog.oid`, index).Scan(&pg.TableName)
	return err
}
