package orm

import (
	"testing"
)

func goldenCreate(v any) func(g *goldenRun) {
	return func(g *goldenRun) { g.emit(createTableSQL(g.d, g.model(v))...) }
}

func goldenESTables(g *goldenRun) {
	m := g.model(GoldenOrder{})
	g.emit(esReadModelSQL(g.d, m)...)
	g.emit(esEventsSQL(g.d.dial, m, g.d.regionPlacements())...)
	g.emit(esArchiveSQL(g.d, m)...)
	g.emit(esSnapshotsSQL(g.d, m)...)
}

func TestGoldenSchema(t *testing.T) {
	runGolden(t, []goldenCase{
		{name: "create_user", run: goldenCreate(GoldenUser{})},
		{name: "create_project", run: goldenCreate(GoldenProject{})},
		{name: "create_encrypted", run: goldenCreate(GoldenSecret{})},
		{name: "create_verified", run: goldenCreate(GoldenLedger{})},
		{name: "create_tenantfree", run: goldenCreate(GoldenSetting{})},
		{name: "create_flexible", run: goldenCreate(GoldenPlace{})},
		{name: "create_events", run: goldenESTables},
		{name: "create_user_regions", regions: true, run: goldenCreate(GoldenUser{})},
		{name: "create_tenantfree_regions", regions: true, run: goldenCreate(GoldenSetting{})},
		{name: "create_flexible_regions", regions: true, run: goldenCreate(GoldenPlace{})},
		{name: "create_events_regions", regions: true, run: goldenESTables},
	})
}
