package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
)

// eventPrefix ist das CloudEvents-Präfix der Typen eines ES-Models.
func (d *DB) eventPrefix(m *model) string {
	if d.opts.eventTypePrefix != "" {
		return d.opts.eventTypePrefix
	}
	return strings.ReplaceAll(m.goType.PkgPath(), "/", ".")
}

// checkEventPrefix: Ereignisse unter fremdem Präfix läse niemand mehr. Die Logs
// werden nur befragt, wenn das Wörterbuch Typen kennt, die kein Model deklariert.
func (d *DB) checkEventPrefix(ctx context.Context) error {
	dict, err := loadEventTypes(ctx, d.q())
	if err != nil {
		return err
	}
	models := d.eventModels()
	orphans, used := unclaimedTypes(models, dict)
	for _, m := range models {
		var foreign []any
		for _, full := range orphans {
			// Nie benutztes Präfix: Auch ein kürzeres neues Präfix passt dann nur scheinbar.
			_, _, ours := m.es.parseType(full)
			if !ours || !used[m] && m.es.oldPrefix(full) != "" {
				foreign = append(foreign, dict.byName[full])
			}
		}
		if err := d.refuseForeignEvents(ctx, m, dict, foreign); err != nil {
			return err
		}
	}
	warnUnknownEvents(models, orphans)
	return nil
}

// unclaimedTypes: die Typen, die kein Model deklariert, und die Modelle, deren Präfix schon benutzt ist.
func unclaimedTypes(models []*model, dict *typeDict) (orphans []string, used map[*model]bool) {
	used = map[*model]bool{}
	for full := range dict.byName {
		claimed := false
		for _, m := range models {
			if m.es.declares(full) {
				used[m], claimed = true, true
			}
		}
		if !claimed {
			orphans = append(orphans, full)
		}
	}
	slices.Sort(orphans)
	return orphans, used
}

// eventModels sind die ES-Modelle, mit gesetztem Präfix.
func (d *DB) eventModels() []*model {
	var out []*model
	for _, m := range d.reg.ordered {
		if m.kind == kindEventSourced {
			m.es.prefix = d.eventPrefix(m)
			out = append(out, m)
		}
	}
	return out
}

func (es *esInfo) declares(full string) bool {
	name, _, ok := es.parseType(full)
	return ok && es.byName[name] != nil
}

// oldPrefix ist das Präfix, unter dem full ein deklariertes Ereignis wäre ("" = keines).
func (es *esInfo) oldPrefix(full string) string {
	base := full[:max(strings.LastIndex(full, ".v"), 0)]
	for _, decl := range es.decls {
		if prefix, ok := strings.CutSuffix(base, "."+decl.name); ok && prefix != es.prefix {
			return prefix
		}
	}
	return ""
}

func (d *DB) refuseForeignEvents(ctx context.Context, m *model, dict *typeDict, typeIDs []any) error {
	if len(typeIDs) == 0 {
		return nil
	}
	for _, table := range []string{esEventsTable(m), esArchiveTable(m)} {
		cols, err := d.dial.tableColumns(d.q(), table)
		if err != nil || len(cols) == 0 {
			if err != nil {
				return fmt.Errorf("orm: Schema von %s lesen: %w", table, err)
			}
			continue
		}
		cond, args := d.dial.inList("type_id", kInt, typeIDs)
		var id int64
		err = d.q().QueryRowContext(ctx, fmt.Sprintf(`SELECT "type_id" FROM %q WHERE %s LIMIT 1`, table, cond), args...).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return fmt.Errorf("orm: Ereignistypen in %s lesen: %w", table, err)
		}
		return foreignEventError(m, table, dict.byID[id])
	}
	return nil
}

func foreignEventError(m *model, table, full string) error {
	hint := "das bisherige Präfix bei Open mit orm.EventTypePrefix setzen"
	if old := m.es.oldPrefix(full); old != "" {
		hint = fmt.Sprintf("bei Open orm.EventTypePrefix(%q) setzen", old)
	}
	return fmt.Errorf("%w: %s: %s enthält %q, deklariert ist das Präfix %q — %s",
		ErrUnknownEventType, m.name, table, full, m.es.prefix, hint)
}

// warnUnknownEvents meldet unbekannte Namen unter bekanntem Präfix: Eine neuere Instanz schreibt sie.
func warnUnknownEvents(models []*model, orphans []string) {
	unknown := slices.DeleteFunc(slices.Clone(orphans), func(full string) bool {
		return !slices.ContainsFunc(models, func(m *model) bool {
			_, _, ok := m.es.parseType(full)
			return ok
		})
	})
	if len(unknown) > 0 {
		slog.Warn("orm: Ereignistypen ohne Deklaration, von einer neueren Instanz oder entfernt", "typen", unknown)
	}
}
