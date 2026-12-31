package orm

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"
)

const (
	ddlLockPause    = time.Second
	ddlLockWarn     = time.Minute
	ddlLockPatience = 5 * time.Minute
)

// boundedDDL wartet auf seine Sperre nur kurz: Hinter einer wartenden Anweisung
// stehen alle folgenden der Anwendung an. YugabyteDB kennt keine solche Warteschlange.
func (d *DB) boundedDDL(stmt string) string {
	if d.dial.name() != "postgres" {
		return stmt
	}
	return "SET LOCAL lock_timeout = '3s'; " + stmt
}

// retryLocked wiederholt op mit Pausen, solange es an einer Sperre scheitert.
func (d *DB) retryLocked(ctx context.Context, object string, op func() error) error {
	patience := cmp.Or(d.lockPatience, ddlLockPatience)
	var start time.Time // erste vergebliche Sperre: die Arbeit davor zählt nicht
	warned := false
	for {
		err := op()
		if !isLockWait(err) {
			return err
		}
		if start.IsZero() {
			start = time.Now()
		}
		waited := time.Since(start)
		if waited >= patience {
			return fmt.Errorf("orm: %s: Sperre nach %s nicht bekommen: %w", object, waited.Round(time.Second), err)
		}
		if !warned && waited >= ddlLockWarn {
			slog.Warn("orm: Schemaänderung wartet auf eine Sperre", "tabelle", object, "seit", waited.Round(time.Second))
			warned = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(ddlLockPause):
		}
	}
}

// isLockWait: lock_timeout oder Verklemmung, beides löst sich durch Abwarten.
func isLockWait(err error) bool {
	return err != nil && (strings.Contains(err.Error(), "55P03") || strings.Contains(err.Error(), "40P01"))
}

var ddlTargetStmt = regexp.MustCompile(`\b(?:TABLE|ON)\s+(?:IF (?:NOT )?EXISTS\s+)?(?:ONLY\s+)?"?([^"\s(;]+)`)

// ddlObject nennt die Tabelle einer Anweisung, ohne solche die Anweisung selbst.
func ddlObject(stmt string) string {
	body := ddlBody(stmt)
	if m := ddlTargetStmt.FindStringSubmatch(body); m != nil {
		return m[1]
	}
	return body
}
