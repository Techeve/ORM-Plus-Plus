package orm

import (
	"testing"
)

// goldenSelect führt eine Abfrage aus und nimmt ihre Anweisung auf.
func goldenSelect[T any](conds ...Cond) func(g *goldenRun) {
	return func(g *goldenRun) {
		q := Query[T](g.d, g.ctx)
		for _, c := range conds {
			q.Where(c)
		}
		_, err := q.All()
		g.must(err)
	}
}

func goldenComparisons(g *goldenRun) {
	goldenSelect[GoldenProject](Eq("Title", "a"), Ne("Status", "draft"), Gt("Count", 1), Gte("Score", 1.5),
		Lt("Version", 9), Lte("CreatedAt", goldenWhen))(g)
	goldenSelect[GoldenProject](Eq("ID", goldenID(1)), Eq("Owner", goldenID(2)), Eq("Active", true))(g)
}

func goldenNulls(g *goldenRun) {
	goldenSelect[GoldenProject](IsNull("Reviewer"), NotNull("Note"))(g)
	goldenSelect[GoldenProject](Eq("Reviewer", nil), Ne("Note", nil))(g)
}

func goldenLogic(g *goldenRun) {
	goldenSelect[GoldenProject](Or(Eq("Title", "a"), And(Eq("Active", false), Not(IsNull("Note")))))(g)
	goldenSelect[GoldenProject](Or())(g)
	goldenSelect[GoldenProject](And())(g)
}

func goldenInLists(g *goldenRun) {
	goldenSelect[GoldenProject](In("Status", "draft", "published"))(g)
	goldenSelect[GoldenProject](In("ID", goldenID(1), goldenID(2)))(g)
	goldenSelect[GoldenProject](In("Count", 1, 2, 3), Not(In("Score", 1.5)))(g)
	goldenSelect[GoldenProject](In("Active", true), In("CreatedAt", goldenWhen))(g)
	goldenSelect[GoldenProject](In("Reviewer", goldenID(1), nil))(g)
	goldenSelect[GoldenProject](In("Reviewer", nil))(g)
	goldenSelect[GoldenProject](In("Status"))(g)
}

func goldenPatterns(g *goldenRun) {
	goldenSelect[GoldenProject](Like("Title", "An%_"))(g)
	goldenSelect[GoldenUser](Prefix("Name", "Ab_%"))(g)
	goldenSelect[GoldenUser](Prefix("Name", ""))(g)
}

func goldenJSON(g *goldenRun) {
	goldenSelect[GoldenProject](Eq("Labels", `["a"]`))(g)
}

func goldenPages(g *goldenRun) {
	q := Query[GoldenProject](g.d, g.ctx).OrderBy("Title", Asc).OrderBy("Reviewer", Desc).OrderBy("Note", Asc)
	_, err := q.Limit(10).Offset(20).All()
	g.must(err)
	_, err = Query[GoldenProject](g.d, g.ctx).Offset(5).All()
	g.must(err)
	_, err = Query[GoldenUser](g.d, g.ctx).OrderBy("Name", Desc).Limit(1).All()
	g.must(err)
}

func goldenAggregates(g *goldenRun) {
	g.rec.on("SELECT COUNT(*)", row(int64(3)))
	g.rec.on("SELECT EXISTS", row(int64(1)))
	where := func() QueryBuilder[GoldenProject] {
		return Query[GoldenProject](g.d, g.ctx).Where(Eq("Status", "draft"))
	}
	_, err := where().Count()
	g.must(err)
	_, err = where().Exists()
	g.must(err)
	_, err = where().OrderBy("Title", Asc).First()
	g.mustBe(err, ErrNotFound)
}

func goldenBulkWrites(g *goldenRun) {
	_, err := Query[GoldenProject](g.d, g.ctx).Where(Eq("Status", "draft")).
		UpdateSet(Set("Status", "published"), Set("Note", nil), Set("Labels", []string{"x"}))
	g.must(err)
	_, err = Query[GoldenProject](g.d, g.ctx).Where(Lt("Count", 1)).Delete()
	g.must(err)
}

func goldenUnscoped(g *goldenRun) {
	goldenSelect[GoldenSetting](Eq("Name", "a"))(g)
	_, err := Query[GoldenSetting](g.d, g.ctx).All()
	g.must(err)
}

func goldenReadModel(g *goldenRun) {
	_, err := Query[GoldenOrder](g.d, g.ctx).Where(Eq("Customer", goldenID(1))).
		OrderBy("Total", Desc).Limit(5).All()
	g.must(err)
}

// goldenHomeQuery: mit Heimatregion bleibt die Abfrage in ihrer Partition.
func goldenHomeQuery(g *goldenRun) {
	g.ctx = WithGeo(g.ctx, "eu")
	goldenSelect[GoldenProject](Eq("Status", "draft"))(g)
	goldenReadModel(g)
}

// goldenLookup sucht über den Blindindex, wie er nach der Migration steht.
func goldenLookup(g *goldenRun) {
	m := g.model(GoldenSecret{})
	g.d.lookup.key.Store(&goldenKey)
	g.d.lookup.settled.Store(m, true)
	goldenSelect[GoldenSecret](Eq("Token", "abc"))(g)
	goldenSelect[GoldenSecret](In("Token", "abc", "def"))(g)
	goldenSelect[GoldenSecret](Ne("Token", "abc"))(g)
	goldenSelect[GoldenSecret](IsNull("Token"))(g)
}

func TestGoldenQuery(t *testing.T) {
	runGolden(t, []goldenCase{
		{name: "query_compare", run: goldenComparisons},
		{name: "query_null", run: goldenNulls},
		{name: "query_logic", run: goldenLogic},
		{name: "query_in", run: goldenInLists},
		{name: "query_like", run: goldenPatterns},
		{name: "query_json", run: goldenJSON},
		{name: "query_page", run: goldenPages},
		{name: "query_count", run: goldenAggregates},
		{name: "query_update_delete", run: goldenBulkWrites},
		{name: "query_tenantfree", run: goldenUnscoped},
		{name: "query_readmodel", run: goldenReadModel},
		{name: "query_home_region", regions: true, run: goldenHomeQuery},
		{name: "query_lookup", run: goldenLookup},
	})
}
