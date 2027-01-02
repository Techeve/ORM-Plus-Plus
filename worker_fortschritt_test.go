package orm

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Die Hintergrundarbeit schreitet in kleinen Schritten fort: Ein großes oder
// langsames Aggregat hält weder die übrigen noch gleichzeitige Appends auf.

type Kurve struct {
	Aggregate
	Name  string
	Werte int64
}

// KurveWert: Dauer ist die Zeit in Millisekunden, die Apply beim Nachfalten braucht.
type KurveWert struct {
	Name  string
	Dauer int
}

var (
	kurveGefaltet sync.Map // Name → Aufrufe von Apply
	kurveHaken    sync.Map // Name → func(), läuft einmal beim nächsten Apply
	kurveAngelegt sync.Map // ID → erst nach dem Anlegen kostet Apply Zeit
)

func (k *Kurve) Apply(e Event) error {
	ev := e.Payload.(KurveWert)
	if _, ok := kurveAngelegt.Load(k.ID()); ok {
		time.Sleep(time.Duration(ev.Dauer) * time.Millisecond)
	}
	n, _ := kurveGefaltet.LoadOrStore(ev.Name, new(int))
	kurveMu.Lock()
	*n.(*int)++
	kurveMu.Unlock()
	if haken, ok := kurveHaken.LoadAndDelete(ev.Name); ok {
		haken.(func())()
	}
	k.Name, k.Werte = ev.Name, k.Werte+1
	return nil
}

var kurveMu sync.Mutex

// knapp reicht jedem schnellen Aggregat auch auf einem ausgelasteten Rechner,
// dem langsamen mit zusammen traege Millisekunden nicht.
const (
	knapp  = 700 * time.Millisecond
	traege = 750
)

func gefaltet(name string) int {
	kurveMu.Lock()
	defer kurveMu.Unlock()
	if n, ok := kurveGefaltet.Load(name); ok {
		return *n.(*int)
	}
	return 0
}

type kurven struct {
	t   *testing.T
	db  *DB
	m   *model
	ctx context.Context
}

func kurvenDB(t *testing.T) kurven {
	t.Helper()
	db, err := Open(newTestStore(t)())
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Kurve](db, EventSourced(), SnapshotEvery(1_000_000), Events(E[KurveWert]("kurve.wert")))
	mussOk(t, db.Migrate(context.Background()))
	db.regionPause = 0
	return kurven{t, db, modelVon[Kurve](db), WithTenant(context.Background(), SingleTenant)}
}

// lege legt eine Kurve mit n Werten an, die beim Nachfalten je dauer Millisekunden brauchen.
func (k kurven) lege(name string, n, dauer int) *Kurve {
	k.t.Helper()
	kurve := New[Kurve](k.db)
	events := make([]any, n)
	for i := range events {
		events[i] = KurveWert{Name: name, Dauer: dauer}
	}
	_, err := kurve.Append(k.ctx, events...)
	mussOk(k.t, err)
	kurveAngelegt.Store(kurve.ID(), true)
	return kurve
}

func (k kurven) leere() {
	k.t.Helper()
	_, err := k.db.q().ExecContext(context.Background(), `DELETE FROM kurve`)
	mussOk(k.t, err)
}

func (k kurven) zeilen() []string {
	k.t.Helper()
	got, err := queryStrings(context.Background(), k.db.q(), `SELECT name FROM kurve`, nil)
	mussOk(k.t, err)
	slices.Sort(got)
	return got
}

func (k kurven) amEnde() bool {
	k.t.Helper()
	var top int64
	mussOk(k.t, k.db.q().QueryRowContext(context.Background(), `SELECT MAX(seq) FROM kurve_events`).Scan(&top))
	return checkpointVon(k.t, k.db, "projection:kurve", "local") == top
}

// bisFertig lässt den Worker laufen, bis fertig meldet, höchstens 60-mal.
func (k kurven) bisFertig(w *regionWorker, fertig func() bool) {
	k.t.Helper()
	for range 60 {
		w.processModel(context.Background(), k.m)
		if fertig() {
			return
		}
	}
	k.t.Fatalf("kein Fortschritt: Read-Model %q", k.zeilen())
}

func TestProjektionFaltetAktuelleZeilenNicht(t *testing.T) {
	t.Parallel()
	k := kurvenDB(t)
	k.lege("aktuell", 3, 0)
	vorher := gefaltet("aktuell")
	w := k.db.newRegionWorker("")
	w.reconciled[k.m] = true
	mussOk(t, w.processProjection(context.Background(), k.m))
	if n := gefaltet("aktuell") - vorher; n != 0 || !k.amEnde() {
		t.Fatalf("%d Apply für eine aktuelle Zeile, Checkpoint am Ende: %v", n, k.amEnde())
	}
}

// Während der Worker faltet, hält er keine Zeile: Appends gehen durch.
func TestWorkerFaltetAusserhalbDerSchreibTransaktion(t *testing.T) {
	t.Parallel()
	for name, lauf := range map[string]func(k kurven) error{
		"Projektion": func(k kurven) error {
			return k.db.newRegionWorker("").processProjection(context.Background(), k.m)
		},
		"Rebuild": func(k kurven) error { return RebuildProjection[Kurve](context.Background(), k.db) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			k := kurvenDB(t)
			if k.db.dial.name() == "sqlite" {
				t.Skip("SQLite hat nur eine Verbindung")
			}
			erste := k.lege("erste-"+name, 1, 0)
			k.lege("zweite-"+name, 1, 0)
			if name == "Projektion" {
				k.leere()
			}
			haelt, weiter := make(chan struct{}), make(chan struct{})
			kurveHaken.Store("zweite-"+name, func() { close(haelt); <-weiter })
			fertig := spaeter(func() error { return lauf(k) })
			<-haelt
			defer func() {
				close(weiter)
				gehtDurch(t, "der Worker", fertig)
			}()
			gehtDurch(t, "der Append während des Faltens", spaeter(func() error {
				_, err := erste.Append(k.ctx, KurveWert{Name: "erste-" + name})
				return err
			}))
		})
	}
}

func TestProjektionUebergehtEinLangsamesAggregat(t *testing.T) {
	t.Parallel()
	k := kurvenDB(t)
	k.lege("a1", 1, 0)
	k.lege("a2-langsam", 3, traege/3)
	k.lege("a3", 1, 0)
	k.leere()
	k.db.aggregateTimeout = knapp
	w := k.db.newRegionWorker("")
	w.reconciled[k.m] = true
	mussOk(t, w.processProjection(context.Background(), k.m))
	if got := k.zeilen(); !slices.Equal(got, []string{"a1", "a3"}) || !k.amEnde() {
		t.Fatalf("Read-Model %q, Checkpoint am Ende: %v", got, k.amEnde())
	}
	// Mit genug Zeit wird es nachgeholt.
	k.db.aggregateTimeout = time.Minute
	k.bisFertig(w, func() bool { return len(k.zeilen()) == 3 })
}

func TestLangesAggregatSchreitetUeberSnapshotsFort(t *testing.T) {
	t.Parallel()
	k := kurvenDB(t)
	const frist = 500 * time.Millisecond // die Hälfte dessen, was das Aggregat braucht
	k.lege("lang", 14, 75)
	k.leere()
	k.db.regionTimeout, k.db.aggregateTimeout, k.db.foldStep = frist+time.Second, frist, 2
	w := k.db.newRegionWorker("")
	k.bisFertig(w, func() bool { return len(k.zeilen()) == 1 })
}

func TestNachprojektionKommtUeberMehrereLaeufe(t *testing.T) {
	t.Parallel()
	k := kurvenDB(t)
	for i := range 12 {
		k.lege("viele-"+string(rune('a'+i)), 1, 75)
	}
	k.leere()
	k.db.regionTimeout, k.db.foldChunk = 500*time.Millisecond, 2 // alle zusammen brauchen 900 ms
	w := k.db.newRegionWorker("")
	k.bisFertig(w, func() bool { return len(k.zeilen()) == 12 && k.amEnde() })
}

func TestSnapshotLaufUebergehtEinLangsamesAggregat(t *testing.T) {
	t.Parallel()
	k := kurvenDB(t)
	k.m.opts.snapshotEvery = 1
	k.lege("s1", 1, 0)
	langsam := k.lege("s2-langsam", 3, traege/3)
	k.lege("s3", 1, 0)
	k.db.aggregateTimeout = knapp
	err := k.db.maybeSnapshot(context.Background(), k.m, "")
	if err == nil || !strings.Contains(err.Error(), langsam.ID().String()) {
		t.Fatalf("Fehler nennt das langsame Aggregat nicht: %v", err)
	}
	var n int
	mussOk(t, k.db.q().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM kurve_snapshots
		WHERE aggregate_id <> ?`, langsam.ID().String()).Scan(&n))
	if n != 2 {
		t.Fatalf("%d Snapshots der übrigen", n)
	}
}

func TestArchivVerschiebtInScheiben(t *testing.T) {
	t.Parallel()
	k := kurvenDB(t)
	if k.db.dial.name() != "sqlite" {
		t.Skip("der Trigger ist SQLite-Syntax")
	}
	ctx := context.Background()
	k.m.opts.snapshotEvery = 1
	kurve := k.lege("archiv", 8, 0)
	mussOk(t, k.db.maybeSnapshot(ctx, k.m, ""))
	_, err := kurve.Append(k.ctx, KurveWert{Name: "archiv"})
	mussOk(t, err)
	mussOk(t, k.db.maybeSnapshot(ctx, k.m, ""))
	projiziere(t, k.db, "Kurve")
	k.db.archiveSlice = 2
	_, err = k.db.q().ExecContext(ctx, `CREATE TRIGGER nein BEFORE INSERT ON kurve_events_archive
		WHEN NEW.aggregate_seq = 5 BEGIN SELECT RAISE(ABORT, 'nein'); END`)
	mussOk(t, err)
	archiviert := func(want int) {
		t.Helper()
		var n int
		mussOk(t, k.db.q().QueryRowContext(ctx, `SELECT COUNT(*) FROM kurve_events_archive`).Scan(&n))
		if n != want {
			t.Fatalf("%d Events im Archiv, erwartet %d", n, want)
		}
	}
	if err := k.db.maybeArchive(ctx, k.m, ""); err == nil {
		t.Fatal("Archivlauf ohne Fehler")
	}
	archiviert(4)
	_, err = k.db.q().ExecContext(ctx, `DROP TRIGGER nein`)
	mussOk(t, err)
	mussOk(t, k.db.maybeArchive(ctx, k.m, ""))
	archiviert(8)
}
