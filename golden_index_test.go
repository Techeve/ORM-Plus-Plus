package orm

// Indizes: Namen sind langlebig, ein anderer Name hieße bei jedem Bestand neu
// aufbauen.

import (
	"reflect"
	"testing"
)

// GoldenRole und GoldenRoleName ergeben denselben Indexnamen.
type GoldenRole struct {
	ID       ID     `orm:"pk"`
	NameKind string `orm:"index"`
}

type GoldenRoleName struct {
	ID   ID     `orm:"pk"`
	Kind string `orm:"index"`
}

// GoldenLongNames hat Namen, die länger sind, als der Katalog sie behält.
type GoldenLongNames struct {
	ID                                                  ID     `orm:"pk"`
	ResponsibleDepartmentIdentifierForEscalationPrimary string `orm:"index,prefix"`
	ResponsibleDepartmentIdentifierForEscalationSpare   string `orm:"index"`
	ResponsibleDepartmentIdentifierForEscalationBackup  string `orm:"unique"`
}

func goldenModelIndexes(part bool) func(g *goldenRun) {
	return func(g *goldenRun) {
		for _, m := range g.d.reg.ordered {
			g.note(m.table)
			g.emit(createIndexSQL(g.d.dial, modelIndexes(m, part))...)
			if m.kind == kindEventSourced {
				g.emit(createIndexSQL(g.d.dial, eventIndexes(m))...)
			}
		}
	}
}

// goldenIndexNames prüft Kürzen und Ausweichen an einem eigenen Schema.
func goldenIndexNames(g *goldenRun) {
	reg := newRegistry()
	for _, model := range []any{GoldenRole{}, GoldenRoleName{}, GoldenLongNames{}} {
		register(reg, reflect.TypeOf(model), CRUD())
	}
	if len(reg.errs) > 0 {
		g.t.Fatal(joinErrs(reg.errs))
	}
	reg.markIndexClashes()
	for _, m := range reg.ordered {
		g.note(m.table)
		g.emit(createIndexSQL(g.d.dial, modelIndexes(m, false))...)
	}
}

func TestGoldenIndex(t *testing.T) {
	runGolden(t, []goldenCase{
		{name: "indexes", run: goldenModelIndexes(false)},
		{name: "indexes_partitioned", regions: true, run: goldenModelIndexes(true)},
		{name: "index_names", run: goldenIndexNames},
	})
}
