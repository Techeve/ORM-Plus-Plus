package orm

// Die Modelle der Golden-Tests. Jede Änderung hier ändert auch die Vorlagen.

import (
	"bytes"
	"context"
	"testing"
	"time"
)

type GoldenUser struct {
	ID    ID     `orm:"pk"`
	Email string `orm:"unique,required"`
	Name  string `orm:"index,prefix"`
}

type GoldenProject struct {
	ID        ID       `orm:"pk"`
	Title     string   `orm:"required"`
	Status    string   `orm:"enum=draft|published,default=draft"`
	Owner     ID       `orm:"ref=GoldenUser,immutable,required,ondelete=cascade"`
	Reviewer  *ID      `orm:"ref=GoldenUser,ondelete=setnull"`
	Labels    []string `orm:"json"`
	Note      *string
	Count     int64 `orm:"default=1"`
	Score     float64
	Active    bool
	Payload   []byte
	Version   int64     `orm:"version"`
	CreatedAt time.Time `orm:"autocreate"`
	UpdatedAt time.Time `orm:"autoupdate"`
}

type GoldenSecret struct {
	ID    ID     `orm:"pk"`
	Token string `orm:"encrypted,lookup"`
	Memo  string `orm:"encrypted"`
}

type GoldenLedger struct {
	ID     ID     `orm:"pk"`
	Label  string `orm:"unique"`
	Amount int64
	Rate   float64
	Open   bool
	Booked time.Time
	Raw    []byte
	Tags   []string `orm:"json"`
	Parent *ID      `orm:"ref=GoldenLedger"`
}

type GoldenSetting struct {
	ID    ID     `orm:"pk"`
	Name  string `orm:"unique"`
	Value string
}

type GoldenPlace struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"index"`
}

type GoldenOrder struct {
	Aggregate
	Customer ID `orm:"index"`
	Total    int64
	State    string
	Secret   string `json:"-"`
}

type GoldenPlaced struct {
	Customer ID
	Total    int64
}

type GoldenShipped struct{ Carrier string }

func (o *GoldenOrder) Apply(e Event) error {
	switch p := e.Payload.(type) {
	case GoldenPlaced:
		o.Customer, o.Total, o.State = p.Customer, p.Total, "placed"
	case GoldenShipped:
		o.State = "shipped by " + p.Carrier
	}
	return nil
}

// Feste Werte statt NewID() und der Uhr.
func goldenID(n byte) ID { return ID{6: 0x70, 8: 0x80, 15: n} }

var (
	goldenTenant = goldenID(0xa1)
	goldenWhen   = time.Date(2001, 2, 3, 4, 5, 6, 700000000, time.UTC)
	goldenKey    = bytes.Repeat([]byte{0x11}, 32)
)

var goldenRegions = []RegionDecl{
	Region("eu", Placement("eu_space")),
	Region("us", Placement("us_space")),
}

// newGoldenRun öffnet die Anlage so weit, wie Migrate es ohne Datenbank täte:
// Modelle aufgelöst, Ereignistypen nummeriert, Tenant bekannt.
func newGoldenRun(t *testing.T, dial dialect, regions bool) *goldenRun {
	t.Helper()
	g := &goldenRun{t: t, rec: &goldenSQL{}, ctx: WithTenant(context.Background(), goldenTenant)}
	g.d = openGolden(t, dial, g.rec, regions, registerGoldenModels)
	return g
}

func openGolden(t *testing.T, dial dialect, rec *goldenSQL, regions bool, register func(*DB)) *DB {
	t.Helper()
	d, err := Open(goldenDriver{dial: dial, rec: rec}, Encryption(StaticKey(goldenKey)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.sql.Close() })
	d.instanceID = goldenID(0x1d)
	register(d)
	if regions {
		Topology(d, goldenRegions...)
	}
	if err := d.reg.resolve(); err != nil {
		t.Fatal(err)
	}
	prepareGoldenEvents(d)
	d.tenants.cache, d.tenants.loadedAt = map[ID]string{goldenTenant: "active"}, time.Now()
	return d
}

func registerGoldenModels(d *DB) {
	registerGoldenCRUD(d)
	Register[GoldenOrder](d, EventSourced(), Events(
		E[GoldenPlaced]("order.placed"),
		E[GoldenShipped]("order.shipped", V(2)),
	))
}

func registerGoldenCRUD(d *DB) {
	Register[GoldenUser](d, CRUD())
	Register[GoldenProject](d, CRUD(), Unique("Owner", "Title"), Index("Status", "CreatedAt"))
	Register[GoldenSecret](d, CRUD())
	Register[GoldenLedger](d, CRUD(), Verified())
	Register[GoldenSetting](d, CRUD(), TenantFree(), GeoGlobal())
	Register[GoldenPlace](d, CRUD(), GeoFlexible())
}

func prepareGoldenEvents(d *DB) {
	dict := &typeDict{byID: map[int64]string{}, byName: map[string]int64{}}
	for _, m := range d.eventModels() {
		m.es.prefix = "golden." + m.table
		for i, decl := range m.es.decls {
			full := m.es.fullType(decl.name, decl.version)
			dict.byID[int64(i+1)], dict.byName[full] = full, int64(i+1)
		}
	}
	d.esTypes = dict
}
