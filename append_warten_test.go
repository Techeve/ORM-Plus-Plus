package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// Wartet ein Append auf eine Zeilensperre, wartet er allein: Appends anderer
// Aggregate und Mandanten gehen derweil durch.

// sperreZeile hält die Zeile in einer offenen Transaktion, bis frei aufgerufen wird.
func sperreZeile(t *testing.T, db *DB, ctx context.Context, sql string, args ...any) (frei func()) {
	t.Helper()
	gesperrt, los, fertig := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		fertig <- db.Tx(ctx, func(tx Tx) error {
			var eins int
			if err := tx.q().QueryRowContext(ctx, sql, args...).Scan(&eins); err != nil {
				return err
			}
			close(gesperrt)
			<-los
			return nil
		})
	}()
	select {
	case <-gesperrt:
	case err := <-fertig:
		t.Fatalf("Sperre: %v", err)
	}
	var erledigt bool
	frei = func() {
		if !erledigt {
			erledigt = true
			close(los)
			mussOk(t, <-fertig)
		}
	}
	t.Cleanup(frei)
	return frei
}

// anlage mit zwei Mandanten, je einem Halter, und kurzer Frist im Schreiber.
func warteAnlage(t *testing.T) (db *DB, a, b context.Context, haltA, haltB ID) {
	t.Helper()
	db, a, haltA, haltB = vorgangDB(t)
	if !db.writesInBulk() || !db.dial.serializesAppends() {
		t.Skip("braucht gebündeltes Schreiben und Advisory-Sperren")
	}
	db.appendWait = 200 * time.Millisecond
	var fremd string
	mussOk(t, db.q().QueryRowContext(context.Background(),
		`SELECT tenant_id FROM halter WHERE id = ?`, haltB.String()).Scan(&fremd))
	tenant, err := ParseID(fremd)
	mussOk(t, err)
	return db, a, WithTenant(context.Background(), tenant), haltA, haltB
}

// gehtDurch: Der Append endet, obwohl die Sperre noch steht.
func gehtDurch(t *testing.T, was string, ergebnis <-chan error) {
	t.Helper()
	select {
	case err := <-ergebnis:
		mussOk(t, err)
	case <-time.After(30 * time.Second):
		t.Fatalf("%s wartet auf eine fremde Sperre", was)
	}
}

func spaeter(run func() error) <-chan error {
	out := make(chan error, 1)
	go func() { out <- run() }()
	return out
}

func anhaengen(ctx context.Context, db *DB, payload any) func() error {
	return func() error {
		_, err := New[Vorgang](db).Append(ctx, payload)
		return err
	}
}

func TestAppendWartetAufSeinZielAllein(t *testing.T) {
	t.Parallel()
	db, a, b, haltA, haltB := warteAnlage(t)
	m := modelVon[Vorgang](db)
	q := db.appendQueue(m, "local")
	var erster, wartet, anderer <-chan error
	var frei func()
	mussOk(t, db.Tx(a, func(tx Tx) error {
		if err := db.dial.lockGeoSeq(a, tx.q(), esEventsTable(m), "local"); err != nil {
			return err
		}
		erster = spaeter(anhaengen(a, db, VorgangNotiert{}))
		warteAufSchlange(t, q, 0)
		wartet = spaeter(anhaengen(a, db, VorgangZugeordnet{Halter: haltA}))
		warteAufSchlange(t, q, 1)
		anderer = spaeter(anhaengen(b, db, VorgangZugeordnet{Halter: haltB}))
		warteAufSchlange(t, q, 2)
		frei = sperreZeile(t, db, a, `SELECT 1 FROM halter WHERE id = ? FOR UPDATE`, haltA.String())
		return nil
	}))
	gehtDurch(t, "der Append davor", erster)
	gehtDurch(t, "der Append des anderen Mandanten", anderer)
	select {
	case err := <-wartet:
		t.Fatalf("der Append auf das gesperrte Ziel endete: %v", err)
	default:
	}
	frei()
	gehtDurch(t, "der Append auf das freie Ziel", wartet)
}

func TestAppendWartetAufSeineZeileAllein(t *testing.T) {
	t.Parallel()
	db, a, b, _, _ := warteAnlage(t)
	v := New[Vorgang](db)
	_, err := v.Append(a, VorgangNotiert{})
	mussOk(t, err)
	frei := sperreZeile(t, db, a, `SELECT 1 FROM vorgang WHERE id = ? FOR UPDATE`, v.ID().String())

	wartet := spaeter(func() error {
		_, err := v.Append(a, VorgangNotiert{})
		return err
	})
	wartetAufSperre(db, nil)
	gehtDurch(t, "der Append des anderen Mandanten", spaeter(anhaengen(b, db, VorgangNotiert{})))
	frei()
	gehtDurch(t, "der Append auf die freie Zeile", wartet)
}

// Der Aufrufer begrenzt mit seinem Kontext, wie lange sein Append wartet.
func TestAppendAlleinEndetMitDemKontext(t *testing.T) {
	t.Parallel()
	db, a, _, _, _ := warteAnlage(t)
	v := New[Vorgang](db)
	_, err := v.Append(a, VorgangNotiert{})
	mussOk(t, err)
	sperreZeile(t, db, a, `SELECT 1 FROM vorgang WHERE id = ? FOR UPDATE`, v.ID().String())
	kurz, cancel := context.WithTimeout(a, time.Second)
	defer cancel()
	if _, err := v.Append(kurz, VorgangNotiert{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Append: %v", err)
	}
}

func TestAppendInTxSperrtDieRegionNichtBeimWarten(t *testing.T) {
	t.Parallel()
	for name, fall := range map[string]struct {
		tabelle string
		payload func(halter ID) any
	}{
		"Ziel":  {"halter", func(h ID) any { return VorgangZugeordnet{Halter: h} }},
		"Zeile": {"vorgang", func(ID) any { return VorgangNotiert{} }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, a, b, halter, _ := warteAnlage(t)
			v := New[Vorgang](db)
			_, err := v.Append(a, VorgangNotiert{})
			mussOk(t, err)
			id := halter
			if fall.tabelle == "vorgang" {
				id = v.ID()
			}
			frei := sperreZeile(t, db, a, `SELECT 1 FROM `+fall.tabelle+` WHERE id = ? FOR UPDATE`, id.String())
			wartet := spaeter(func() error {
				return db.Tx(a, func(tx Tx) error {
					in, err := Load[Vorgang](a, tx, v.ID())
					if err != nil {
						return err
					}
					_, err = in.Append(a, fall.payload(halter))
					return err
				})
			})
			wartetAufSperre(db, nil)
			gehtDurch(t, "der Append des anderen Mandanten", spaeter(anhaengen(b, db, VorgangNotiert{})))
			frei()
			gehtDurch(t, "der Append in der Transaktion", wartet)
		})
	}
}

// Ein Stapel ist auch nach Bytes begrenzt, ein einzelner Append geht immer.
func TestAppendStapelNachBytes(t *testing.T) {
	t.Parallel()
	q := &appendQueue{}
	for _, name := range []string{"a", "b", "c"} {
		q.waiting = append(q.waiting, &appendJob{aggregate: name, size: batchBytes/2 + 1})
	}
	q.waiting = append(q.waiting, &appendJob{aggregate: "d", size: 2 * batchBytes}, &appendJob{aggregate: "e", size: 1})
	var got []string
	for jobs := q.next(); len(jobs) > 0; jobs = q.next() {
		var namen []string
		for _, j := range jobs {
			namen = append(namen, j.aggregate)
		}
		got = append(got, strings.Join(namen, ""))
	}
	if want := "a e|b|c|d"; strings.Join(got, "|") != strings.ReplaceAll(want, " ", "") {
		t.Fatalf("Stapel %q", got)
	}
}
