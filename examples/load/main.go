// Lasttest mit vielen gleichzeitigen Clients: Benutzer mehrerer Tenants,
// verteilt auf App-Instanzen mit je eigenem Verbindungspool, lesen und
// schreiben gemischt. examples/bench misst dagegen einen einzelnen Client.
//
//	go run ./examples/load -postgres "postgres://…" -fill
//	go run ./examples/load -postgres "postgres://…" -clients 16,64,256,1000
//	go run ./examples/load -yugabyte "postgres://a:5433,b:5433/db" -instances 10
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	orm "gitlab.techeve.de/techeve/orm-plus-plus"
)

type Ticket struct {
	ID       orm.ID `orm:"pk"`
	Title    string
	Body     string
	Customer string `orm:"index"`
	Priority int
	Amount   float64
	Open     bool
	Due      time.Time
	Created  time.Time `orm:"autocreate"`
	Changed  time.Time `orm:"autoupdate"`
}

// SealedTicket ist dasselbe Model mit Verifizierungshash.
type SealedTicket Ticket

func (t *Ticket) ticket() *Ticket       { return t }
func (t *SealedTicket) ticket() *Ticket { return (*Ticket)(t) }

type ticketRow[T any] interface {
	*T
	ticket() *Ticket
}

const (
	rowsPerCustomer = 20
	tenantPrefix    = "last-"
)

type options struct {
	driver    func() orm.Driver
	fill      bool
	sealed    bool
	instances int
	tenants   int
	rows      int
	clients   []int
	mix       []share
	duration  time.Duration
	warmup    time.Duration
	think     time.Duration
}

// share ist der Anteil einer Operation an der Last.
type share struct {
	op     string
	weight int
}

func main() {
	o := parseFlags()
	run := runLoad[Ticket, *Ticket]
	if o.sealed {
		run = runLoad[SealedTicket, *SealedTicket]
	}
	if err := run(context.Background(), o); err != nil {
		log.Fatal(err)
	}
}

func parseFlags() options {
	var o options
	var clients, mix string
	pg := flag.String("postgres", "", "DSN einer PostgreSQL-Datenbank")
	yb := flag.String("yugabyte", "", "DSN eines YugabyteDB-Clusters")
	flag.BoolVar(&o.fill, "fill", false, "Tabellen anlegen und füllen, keine Last")
	flag.BoolVar(&o.sealed, "sealed", false, "Model mit orm.Verified")
	flag.IntVar(&o.instances, "instances", 1, "App-Instanzen mit eigenem Verbindungspool")
	flag.IntVar(&o.tenants, "tenants", 50, "Tenants")
	flag.IntVar(&o.rows, "rows", 1000, "Zeilen je Tenant (-fill)")
	flag.StringVar(&clients, "clients", "16,64,256,1000", "Stufen gleichzeitiger Clients")
	flag.StringVar(&mix, "mix", "get=70,list=10,insert=10,update=10", "Anteile der Operationen")
	flag.DurationVar(&o.duration, "duration", 10*time.Second, "Messdauer je Stufe")
	flag.DurationVar(&o.warmup, "warmup", 3*time.Second, "Anlauf je Stufe, ungemessen")
	flag.DurationVar(&o.think, "think", 0, "mittlere Pause eines Clients zwischen zwei Aufrufen")
	flag.Parse()

	switch {
	case *pg != "":
		o.driver = func() orm.Driver { return orm.Postgres(*pg) }
	case *yb != "":
		o.driver = func() orm.Driver { return orm.Yugabyte(*yb) }
	default:
		log.Fatal("-postgres oder -yugabyte angeben")
	}
	for _, s := range strings.Split(clients, ",") {
		n, err := strconv.Atoi(s)
		if err != nil {
			log.Fatalf("-clients: %v", err)
		}
		o.clients = append(o.clients, n)
	}
	for _, s := range strings.Split(mix, ",") {
		op, weight, _ := strings.Cut(s, "=")
		n, err := strconv.Atoi(weight)
		if err != nil {
			log.Fatalf("-mix: %v", err)
		}
		o.mix = append(o.mix, share{op, n})
	}
	return o
}

// load hält die Instanzen und die Zeilen, auf die die Clients zugreifen.
type load[T any, P ticketRow[T]] struct {
	o       options
	dbs     []*orm.DB
	tenants []context.Context
	ids     [][]orm.ID // je Tenant
}

func runLoad[T any, P ticketRow[T]](ctx context.Context, o options) error {
	l := &load[T, P]{o: o}
	for range o.instances {
		db, err := l.open(ctx)
		if err != nil {
			return err
		}
		defer db.Close()
		l.dbs = append(l.dbs, db)
	}
	if o.fill {
		return l.fill(ctx)
	}
	if err := l.readIDs(ctx); err != nil {
		return err
	}
	out := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	_, _ = fmt.Fprintln(out, "Clients\tVorgang\tje Sekunde\tp50 ms\tp95 ms\tp99 ms\tmax ms\tFehler\tCPU Last\t")
	for _, n := range o.clients {
		l.stage(ctx, n).print(out, n)
		if err := out.Flush(); err != nil {
			return err
		}
	}
	return nil
}

func (l *load[T, P]) open(ctx context.Context) (*orm.DB, error) {
	db, err := orm.Open(l.o.driver(), orm.Encryption(orm.StaticKey(make([]byte, 32))))
	if err != nil {
		return nil, err
	}
	var opts []orm.ModelOption
	if l.o.sealed {
		opts = append(opts, orm.Verified())
	}
	orm.Register[T](db, orm.CRUD(), opts...)
	return db, db.Migrate(ctx)
}

func newTicket(tenant, n int) *Ticket {
	return &Ticket{
		Title:    "Anfrage " + strconv.Itoa(n),
		Body:     "Der Drucker im zweiten Stock meldet Papierstau, obwohl keiner zu sehen ist.",
		Customer: customer(tenant, n/rowsPerCustomer),
		Priority: n % 5, Amount: 12.5, Open: n%3 > 0, Due: time.Now().Add(72 * time.Hour),
	}
}

// row überträgt ein Ticket in das getestete Model.
func (l *load[T, P]) row(t *Ticket) *T {
	p := P(new(T))
	*p.ticket() = *t
	return p
}

func customer(tenant, n int) string { return fmt.Sprintf("kunde-%d-%d", tenant, n) }

func (l *load[T, P]) fill(ctx context.Context) error {
	db := l.dbs[0]
	start := time.Now()
	errs := make(chan error, l.o.tenants)
	slots := make(chan struct{}, 16)
	for t := range l.o.tenants {
		go func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			info, err := db.Tenants().Create(ctx, orm.TenantInfo{Name: tenantPrefix + strconv.Itoa(t)})
			if err != nil {
				errs <- err
				return
			}
			rows := make([]*T, l.o.rows)
			for n := range rows {
				rows[n] = l.row(newTicket(t, n))
			}
			errs <- orm.Repo[T](db).InsertMany(orm.WithTenant(ctx, info.ID), rows, orm.Chunked(500))
		}()
	}
	for range l.o.tenants {
		if err := <-errs; err != nil {
			return err
		}
	}
	total := l.o.tenants * l.o.rows
	fmt.Printf("%d Zeilen für %d Tenants in %.1f s (%.0f je Sekunde)\n", total, l.o.tenants,
		time.Since(start).Seconds(), float64(total)/time.Since(start).Seconds())
	return nil
}

func (l *load[T, P]) readIDs(ctx context.Context) error {
	infos, err := l.dbs[0].Tenants().List(ctx)
	if err != nil {
		return err
	}
	for _, info := range infos {
		if !strings.HasPrefix(info.Name, tenantPrefix) || len(l.tenants) == l.o.tenants {
			continue
		}
		tctx := orm.WithTenant(ctx, info.ID)
		rows, err := orm.Repo[T](l.dbs[0]).Query(tctx).Limit(1000).All()
		if err != nil {
			return err
		}
		ids := make([]orm.ID, len(rows))
		for i, r := range rows {
			ids[i] = P(r).ticket().ID
		}
		if len(ids) == 0 {
			continue
		}
		l.tenants, l.ids = append(l.tenants, tctx), append(l.ids, ids)
	}
	if len(l.tenants) == 0 {
		return errors.New("keine Daten, zuerst mit -fill starten")
	}
	return nil
}

// stage lässt n Clients gleichzeitig arbeiten.
func (l *load[T, P]) stage(ctx context.Context, n int) *result {
	begin := time.Now().Add(l.o.warmup)
	ctx, cancel := context.WithDeadline(ctx, begin.Add(l.o.duration))
	defer cancel()
	res := &result{samples: map[string][]time.Duration{}, errors: map[string]int{}, duration: l.o.duration}
	time.AfterFunc(time.Until(begin), func() { res.cpu = cpuTime() })
	var wg sync.WaitGroup
	for c := range n {
		wg.Go(func() {
			own := l.client(ctx, c, begin)
			res.merge(own)
		})
	}
	wg.Wait()
	res.cpu = cpuTime() - res.cpu
	return res
}

func (l *load[T, P]) client(ctx context.Context, c int, begin time.Time) *result {
	own := &result{samples: map[string][]time.Duration{}, errors: map[string]int{}}
	repo := orm.Repo[T](l.dbs[c%len(l.dbs)])
	t := c % len(l.tenants)
	tctx, cancel := context.WithCancel(l.tenants[t])
	defer cancel()
	for ctx.Err() == nil {
		op := pick(l.o.mix)
		start := time.Now()
		err := l.call(tctx, repo, op, t)
		if start.After(begin) {
			own.samples[op] = append(own.samples[op], time.Since(start))
			if err != nil {
				own.errors[err.Error()]++
			}
		}
		if l.o.think > 0 {
			time.Sleep(time.Duration(rand.ExpFloat64() * float64(l.o.think)))
		}
	}
	return own
}

func pick(mix []share) string {
	total := 0
	for _, s := range mix {
		total += s.weight
	}
	n := rand.IntN(total)
	for _, s := range mix {
		if n -= s.weight; n < 0 {
			return s.op
		}
	}
	return ""
}

func (l *load[T, P]) call(ctx context.Context, repo orm.Repository[T], op string, t int) error {
	switch op {
	case "get":
		_, err := repo.Get(ctx, l.ids[t][rand.IntN(len(l.ids[t]))])
		return err
	case "list":
		n := rand.IntN(len(l.ids[t]) / rowsPerCustomer)
		_, err := repo.Query(ctx).Where(orm.Eq("Customer", customer(t, n))).Limit(rowsPerCustomer).All()
		return err
	case "insert":
		return repo.Insert(ctx, l.row(newTicket(t, 1_000_000+rand.IntN(1_000_000))))
	case "update":
		n := rand.IntN(len(l.ids[t]))
		changed := newTicket(t, n)
		changed.ID, changed.Created = l.ids[t][n], time.Now()
		return repo.Update(ctx, l.row(changed))
	case "insertmany":
		rows := make([]*T, 100)
		for i := range rows {
			rows[i] = l.row(newTicket(t, 2_000_000+rand.IntN(1_000_000)))
		}
		return repo.InsertMany(ctx, rows)
	}
	return fmt.Errorf("unbekannter Vorgang %q", op)
}

// result sammelt die gemessenen Zeiten je Vorgang.
type result struct {
	mu       sync.Mutex
	samples  map[string][]time.Duration
	errors   map[string]int
	duration time.Duration
	cpu      time.Duration
}

func (r *result) merge(other *result) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for op, d := range other.samples {
		r.samples[op] = append(r.samples[op], d...)
	}
	for text, n := range other.errors {
		r.errors[text] += n
	}
}

func (r *result) print(out *tabwriter.Writer, clients int) {
	var all []time.Duration
	failed := 0
	for _, n := range r.errors {
		failed += n
	}
	for _, d := range r.samples {
		all = append(all, d...)
	}
	r.samples["alle"] = all
	ops := make([]string, 0, len(r.samples))
	for op := range r.samples {
		ops = append(ops, op)
	}
	slices.Sort(ops)
	for _, op := range ops {
		d := r.samples[op]
		slices.Sort(d)
		at := func(q float64) float64 { return float64(d[int(q*float64(len(d)-1))].Microseconds()) / 1000 }
		tail := "\t\t"
		if op == "alle" {
			tail = fmt.Sprintf("%d\t%.0f %%\t", failed, 100*r.cpu.Seconds()/r.duration.Seconds())
		}
		_, _ = fmt.Fprintf(out, "%d\t%s\t%.0f\t%.2f\t%.2f\t%.2f\t%.0f\t%s\n", clients, op,
			float64(len(d))/r.duration.Seconds(), at(0.5), at(0.95), at(0.99), at(1), tail)
	}
	for text, n := range r.errors {
		log.Printf("%d× %s", n, text)
	}
}

func cpuTime() time.Duration {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		return 0
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}
