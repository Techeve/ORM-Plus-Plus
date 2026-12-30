package orm

import (
	"errors"
	"fmt"
	"strings"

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
